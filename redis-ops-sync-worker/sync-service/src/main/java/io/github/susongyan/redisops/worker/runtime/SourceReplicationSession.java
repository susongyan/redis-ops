package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.*;

import java.io.*;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.function.LongConsumer;

public final class SourceReplicationSession implements AutoCloseable {
    /**
     * Links a continuation opens at the most: the PSYNC at the channel's offset, then one at
     * {@code offset + 1} for every FULLRESYNC the source answers past it.
     */
    private static final int CONTINUATION_LINKS = 3;
    /**
     * How long the read of the first command behind a diskless RDB waits before it acknowledges
     * the source again and goes on waiting: the default period of the source's cron loop, the
     * ticks at which Redis 5 reaps the transfer's child and starts taking acknowledgements. Redis
     * 6.0 and later also reaps it as an acknowledgement arrives, so there one poll is enough.
     */
    private static final int DISKLESS_ACK_POLL_MILLIS = 100;

    private final WorkerRedisConnectionProfile profile;
    private final RedisEndpoint endpoint;
    private final Duration connectTimeout;
    private Socket socket;
    private PushbackInputStream input;
    private OutputStream output;
    private ReplicationHandshake handshake;
    private ReplicationCommandReader commands;
    /** The read timeout the caller asked for, which a read behind a diskless RDB polls within. */
    private volatile int readTimeoutMillis;
    /** Whether the next command read is the first behind a diskless RDB on this link. */
    private boolean behindDisklessRdb;

    public SourceReplicationSession(WorkerRedisConnectionProfile profile, Duration connectTimeout) throws IOException {
        this(profile, RedisEndpoint.parse(profile.seedEndpoints().get(0)), connectTimeout);
    }

    public SourceReplicationSession(WorkerRedisConnectionProfile profile, RedisEndpoint endpoint,
            Duration connectTimeout) throws IOException {
        this.profile = profile;
        this.endpoint = endpoint;
        this.connectTimeout = connectTimeout;
        open();
    }

    /** A fresh link to the endpoint; the command stream of a previous one, if any, is dropped. */
    private void open() throws IOException {
        socket = new Socket();
        socket.setKeepAlive(true);
        socket.setTcpNoDelay(true);
        socket.connect(new InetSocketAddress(endpoint.host(), endpoint.port()),
                Math.toIntExact(connectTimeout.toMillis()));
        // Push back room for what an RDB read carries behind the diskless EOF marker.
        input = new PushbackInputStream(new BufferedInputStream(socket.getInputStream(), 64 * 1024),
                RdbTransferReader.READ_BYTES);
        output = new BufferedOutputStream(socket.getOutputStream(), 64 * 1024);
        handshake = new ReplicationHandshake(new RespCodec(input, output));
        commands = null;
        readTimeoutMillis = 0; // as on a new socket: the handshake is read without a timeout
        behindDisklessRdb = false;
    }

    public ReplicationReply start(WorkerRedisConnectionProfile profile, String replicationId, long offset)
            throws IOException {
        return handshake.start(profile.username(), profile.password(), replicationId, offset);
    }

    /**
     * PSYNCs for a channel that stops at {@code offset}; a FULLRESYNC the source answers past that
     * offset, under the channel's replication id, is retried for the byte behind it. Redis only
     * answers a partial resync from the first byte of its backlog, and the backlog starts one byte
     * past the offset a full resync was asked at; a write the channel has not seen, or on a diskless
     * source the master's periodic PING, moves the source's offset into that byte, and the full
     * resync's reply then carries the moved offset. Nothing is missing as long as the id is the
     * channel's: the backlog still starts right behind the channel's offset, so a PSYNC for that
     * byte resumes inside it. At most {@link #CONTINUATION_LINKS} links are opened; a source that
     * keeps answering FULLRESYNC past the offset, or with another id, has the last answer returned
     * and the caller blocks on it as before.
     */
    public ReplicationReply startContinuation(String replicationId, long offset) throws IOException {
        ReplicationReply reply = start(profile, replicationId, offset);
        for (int links = 1; links < CONTINUATION_LINKS && isFullResyncPast(reply, replicationId, offset); links++) {
            close();
            open();
            reply = start(profile, replicationId, offset + 1);
        }
        return reply;
    }

    private static boolean isFullResyncPast(ReplicationReply reply, String replicationId, long offset) {
        return reply instanceof ReplicationReply.FullResync full && full.replicationId().equals(replicationId)
                && full.offset() > offset;
    }

    public long spoolRdb(ReplicationReply.FullResync reply, EncryptedSpool spool) throws IOException {
        return spoolRdb(reply, spool, ignored -> {
        });
    }

    public long spoolRdb(ReplicationReply.FullResync reply, EncryptedSpool spool, LongConsumer progress)
            throws IOException {
        long bytes = spool.writeRdb(input, reply.transfer().length(), reply.transfer().eofMarker(), progress);
        CountingInputStream counting = new CountingInputStream(input);
        commands = new ReplicationCommandReader(new RespCodec(counting, output), counting, reply.offset());
        behindDisklessRdb = reply.transfer().diskless();
        return bytes;
    }

    public void continueCommands(long initialOffset) {
        CountingInputStream counting = new CountingInputStream(input);
        commands = new ReplicationCommandReader(new RespCodec(counting, output), counting, initialOffset);
    }

    /**
     * Whether a FULLRESYNC answer needs no full sync: it names the replication id the channel
     * stopped at and starts exactly at the offset the channel stopped at, so nothing was written
     * on the source since and the RDB it offers is what the target already holds. Redis refuses a
     * partial resync whenever the requested offset is before the first byte of its backlog, and a
     * backlog is created one byte past the offset a full resync was requested at. A channel that
     * consumed nothing after its full sync - a shard without writes, a worker that stopped right
     * behind the RDB - is therefore always answered this way when it PSYNCs again, while the
     * backlog exists; the caller then {@link #drainRdb(ReplicationReply.FullResync) drains} it.
     *
     * <p>
     * The id is what makes this safe. It changes whenever the backlog is created or released,
     * and no write is counted while there is none, so the same id means every write since the
     * channel's full sync is in the offset it stopped at. A different id at the same offset says
     * nothing about the data and stays a full resync. The same id at a greater offset is handled
     * by {@link #startContinuation(String, long)}, which asks for the byte behind the channel's
     * offset instead; what that returns is decided here.
     */
    public static boolean startsAtOurOffset(ReplicationReply.FullResync full, String replicationId,
            long offset) {
        return offset == full.offset() && full.replicationId().equals(replicationId);
    }

    /**
     * Discards the RDB of a full resync that {@link #startsAtOurOffset(ReplicationReply.FullResync,
     * String, long) starts where the channel stopped}. The command stream then continues at
     * {@code reply.offset()} exactly as it does behind a spooled RDB.
     */
    public long drainRdb(ReplicationReply.FullResync reply) throws IOException {
        ReplicationReply.RdbTransfer transfer = reply.transfer();
        LongConsumer none = ignored -> {
        };
        long bytes = transfer.diskless()
                ? RdbTransferReader.readUntilMarker(input, transfer.eofMarker(), none, RdbTransferReader.DISCARD)
                : RdbTransferReader.readFixed(input, transfer.length(), none, RdbTransferReader.DISCARD);
        behindDisklessRdb = transfer.diskless();
        return bytes;
    }

    public ReplicationCommand readCommand() throws IOException {
        return readCommand(false);
    }

    public ReplicationCommand readCommand(boolean bounded) throws IOException {
        if (commands == null)
            throw new IllegalStateException("replication command stream has not started");
        return behindDisklessRdb ? pollBehindDisklessRdb(bounded) : readOnce(bounded);
    }

    private ReplicationCommand readOnce(boolean bounded) throws IOException {
        try {
            return bounded ? commands.readBounded() : commands.read();
        } catch (SocketTimeoutException idle) {
            // An idle link still has to be acknowledged: the master drops replicas whose last
            // REPLCONF ACK is older than repl-timeout, and without replication traffic this
            // timeout is the only place that runs. The timeout is rethrown unchanged so the
            // runner keeps its idle handling (offset watermark, master refresh); a failed write escapes
            // as an IOException so the runner reconnects as on any read failure.
            handshake.acknowledge(commands.offset());
            throw idle;
        }
    }

    /**
     * The first command behind a diskless RDB. A source streams such an RDB from a child and takes
     * a REPLCONF ACK only once it has reaped that child. Redis 5 reaps it at its next cron tick,
     * so the acknowledgement sent right behind the RDB reaches it before then and is dropped; 6.0
     * and later also reap it as an acknowledgement arrives, and the one right behind the RDB is
     * dropped when it beats the child's exit. Either way the writes buffered during the transfer
     * stay off the link until a later acknowledgement. A disk-backed replica is online as soon as
     * the RDB is written and never waits. Until the first command comes the link is read with a
     * short timeout, each expiry acknowledging as an idle read does. What the caller sees is
     * unchanged: the read gives up only when its own timeout runs out, with the idle handling on
     * expiry as before; the buffered writes follow the reap within a poll instead of after the
     * read timeout. A short timeout landing inside a frame is still half a frame: the read fails
     * and the runner reconnects, as it does on any broken frame.
     */
    private ReplicationCommand pollBehindDisklessRdb(boolean bounded) throws IOException {
        long deadline = readTimeoutMillis == 0
                ? Long.MAX_VALUE
                : System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(readTimeoutMillis);
        try {
            while (true) {
                socket.setSoTimeout(pollTimeout(deadline));
                try {
                    ReplicationCommand command = readOnce(bounded);
                    behindDisklessRdb = false;
                    return command;
                } catch (SocketTimeoutException idle) {
                    if (deadline - System.nanoTime() <= 0)
                        throw idle;
                }
            }
        } finally {
            restoreReadTimeout();
        }
    }

    /** One poll, or what is left of the caller's timeout if that is shorter. */
    private int pollTimeout(long deadline) {
        long remaining = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
        return (int) Math.max(1, Math.min(DISKLESS_ACK_POLL_MILLIS, remaining));
    }

    /** Back to the caller's timeout; a link closed meanwhile has no read left to protect. */
    private void restoreReadTimeout() {
        try {
            socket.setSoTimeout(readTimeoutMillis);
        } catch (SocketException closed) {
            // Nothing more is read on it.
        }
    }

    public void acknowledge(long offset) throws IOException {
        handshake.acknowledge(offset);
    }

    public void readTimeout(Duration timeout) throws IOException {
        readTimeoutMillis = Math.toIntExact(timeout.toMillis());
        socket.setSoTimeout(readTimeoutMillis);
    }

    @Override
    public void close() {
        try {
            socket.close();
        } catch (IOException ignored) {
            // Best effort during shutdown.
        }
    }
}
