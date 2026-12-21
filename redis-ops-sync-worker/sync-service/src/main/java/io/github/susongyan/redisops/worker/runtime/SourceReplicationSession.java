package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.*;

import java.io.*;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.util.function.LongConsumer;

public final class SourceReplicationSession implements AutoCloseable {
    private final Socket socket;
    private final PushbackInputStream input;
    private final OutputStream output;
    private final ReplicationHandshake handshake;
    private ReplicationCommandReader commands;

    public SourceReplicationSession(WorkerRedisConnectionProfile profile, Duration connectTimeout) throws IOException {
        this(profile, RedisEndpoint.parse(profile.seedEndpoints().get(0)), connectTimeout);
    }

    public SourceReplicationSession(WorkerRedisConnectionProfile profile, RedisEndpoint endpoint,
            Duration connectTimeout) throws IOException {
        socket = new Socket();
        socket.setKeepAlive(true);
        socket.setTcpNoDelay(true);
        socket.connect(new InetSocketAddress(endpoint.host(), endpoint.port()),
                Math.toIntExact(connectTimeout.toMillis()));
        input = new PushbackInputStream(new BufferedInputStream(socket.getInputStream(), 64 * 1024), 64 * 1024);
        output = new BufferedOutputStream(socket.getOutputStream(), 64 * 1024);
        handshake = new ReplicationHandshake(new RespCodec(input, output));
    }

    public ReplicationReply start(WorkerRedisConnectionProfile profile, String replicationId, long offset)
            throws IOException {
        return handshake.start(profile.username(), profile.password(), replicationId, offset);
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
     * nothing about the data and stays a full resync.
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
        return transfer.diskless()
                ? RdbTransferReader.readUntilMarker(input, transfer.eofMarker(), none, RdbTransferReader.DISCARD)
                : RdbTransferReader.readFixed(input, transfer.length(), none, RdbTransferReader.DISCARD);
    }

    public ReplicationCommand readCommand() throws IOException {
        return readCommand(false);
    }
    public ReplicationCommand readCommand(boolean bounded) throws IOException {
        if (commands == null)
            throw new IllegalStateException("replication command stream has not started");
        try {
            return bounded ? commands.readBounded() : commands.read();
        } catch (SocketTimeoutException idle) {
            // An idle link still has to be acknowledged: the master drops replicas whose last
            // REPLCONF ACK is older than repl-timeout, and without replication traffic this
            // timeout is the only place that runs. The timeout is rethrown unchanged so the
            // runner keeps its idle handling (heartbeat, master refresh); a failed write escapes
            // as an IOException so the runner reconnects as on any read failure.
            handshake.acknowledge(commands.offset());
            throw idle;
        }
    }

    public void acknowledge(long offset) throws IOException {
        handshake.acknowledge(offset);
    }

    public void readTimeout(Duration timeout) throws IOException {
        socket.setSoTimeout(Math.toIntExact(timeout.toMillis()));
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
