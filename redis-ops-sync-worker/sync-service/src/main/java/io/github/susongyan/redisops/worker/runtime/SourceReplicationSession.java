package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;

public final class SourceReplicationSession implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(SourceReplicationSession.class);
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
    /** How long an unchanged acknowledgement is left unsent before it is sent again as a heartbeat. */
    private static final long ACK_HEARTBEAT_MILLIS = 1000;

    private final WorkerRedisConnectionProfile profile;
    private final RedisEndpoint endpoint;
    private final Duration connectTimeout;
    private Socket socket;
    private PushbackInputStream input;
    private OutputStream output;
    private ReplicationHandshake handshake;
    private ReplicationCommandReader commands;
    /** The end offset of the last spool record on disk, or -1 while none is known (ADR-048 §2). */
    private volatile LongSupplier durableEnd = () -> -1L;
    /** The offset the target has applied, or -1 while none is known. */
    private volatile LongSupplier appliedEnd = () -> -1L;
    /** Whether {@link #acknowledgeUpTo} bound this session to a spool and a target. */
    private volatile boolean acknowledgementBounded;
    private volatile LeaseGuard acknowledgementLease;
    private EncryptedSpool ackSpool;
    /** Last proven baseline. An in-process reconnect can start reading ahead of this position. */
    private volatile long streamBaseOffset = -1;
    /** The end acknowledged on this link, and when: the same one is not repeated per command. */
    private volatile Thread ackSender;
    private volatile long publishedEnd = -1;
    private final AtomicBoolean pollAck = new AtomicBoolean();
    private SyncFlowMetrics metrics;
    private volatile long lastAcknowledged = Long.MIN_VALUE;
    private volatile long lastAcknowledgedNanos = Long.MIN_VALUE;
    /** Monotonic clock for handshake stages and acknowledgement heartbeats. */
    LongSupplier nanoTime = System::nanoTime;
    /** The read timeout the caller asked for, which a read behind a diskless RDB polls within. */
    private volatile int readTimeoutMillis;
    /** Whether the next command read is the first behind a diskless RDB on this link. */
    private boolean behindDisklessRdb;
    /** Bounded frame limits applied uniformly across every command policy (ADR-051). */
    private volatile int maxFrameBytes = ReplicationCommandReader.DEFAULT_MAX_FRAME_BYTES;
    private volatile int maxArguments = ReplicationCommandReader.DEFAULT_MAX_ARGUMENTS;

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
        publishedEnd = -1;
        lastAcknowledged = Long.MIN_VALUE;
        pollAck.set(false);
        readTimeoutMillis = 0; // as on a new socket: the handshake is read without a timeout
        behindDisklessRdb = false;
    }

    public ReplicationReply start(WorkerRedisConnectionProfile profile, String replicationId, long offset)
            throws IOException {
        return handshake.start(profile.username(), profile.password(), replicationId, offset);
    }

    /** Time a fresh full sync only. A master can send keepalives on either side of FULLRESYNC. */
    ReplicationReply startFull(long taskId, String channel) throws IOException {
        class Stages {
            String stage = "PSYNC_SETUP";
            long started = nanoTime.getAsLong();

            void next(String waitingFor) {
                finish("OK");
                stage = waitingFor;
                started = nanoTime.getAsLong();
            }

            void finish(String outcome) {
                log.info("SYNC_FULL_STAGE taskId={} channel={} stage={} elapsedMs={} outcome={}",
                        taskId, channel, stage, TimeUnit.NANOSECONDS.toMillis(nanoTime.getAsLong() - started),
                        outcome);
            }
        }
        var stages = new Stages();
        try {
            var reply = handshake.start(profile.username(), profile.password(), null, -1,
                    () -> stages.next("PSYNC_REPLY"), () -> stages.next("RDB_HEADER"));
            stages.finish(reply instanceof ReplicationReply.FullResync ? "OK" : "CONTINUE");
            return reply;
        } catch (IOException | RuntimeException failure) {
            stages.finish("FAILED");
            throw failure;
        }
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

    RdbTransferInput streamRdb(ReplicationReply.FullResync full, LongConsumer progress) {
        behindDisklessRdb = full.transfer().diskless();
        return new RdbTransferInput(input, full.transfer(), progress);
    }

    int availableBytes() throws IOException {
        return input.available();
    }

    public long spoolRdb(ReplicationReply.FullResync reply, EncryptedSpool spool) throws IOException {
        return spoolRdb(reply, spool, ignored -> {
        });
    }

    public long spoolRdb(ReplicationReply.FullResync reply, EncryptedSpool spool, LongConsumer progress)
            throws IOException {
        long bytes = spool.writeRdb(input, reply.transfer().length(), reply.transfer().eofMarker(), progress);
        startCommands(reply.offset(), reply.offset());
        behindDisklessRdb = reply.transfer().diskless();
        return bytes;
    }

    /** Configures the per-frame RESP limits enforced once the command stream starts (ADR-051). */
    public void configureFrameLimits(int maxFrameBytes, int maxArguments) {
        if (maxFrameBytes < 1 || maxFrameBytes > ReplicationCommandReader.HARD_MAX_FRAME_BYTES
                || maxArguments < 1 || maxArguments > ReplicationCommandReader.HARD_MAX_ARGUMENTS)
            throw new IllegalArgumentException("INVALID_REPLICATION_READ_LIMIT");
        this.maxFrameBytes = maxFrameBytes;
        this.maxArguments = maxArguments;
    }

    /** Start at an already durable or applied position. */
    public void continueCommands(long initialOffset) {
        startCommands(initialOffset, initialOffset);
    }

    /** Resume at received, even if the previous link left an unflushed or memory-only tail. */
    void startCommands(long initialOffset, long confirmedBase) {
        CountingInputStream counting = new CountingInputStream(input);
        commands = new ReplicationCommandReader(new RespCodec(counting, output), counting, initialOffset,
                maxFrameBytes, maxArguments);
        streamBaseOffset = Math.min(initialOffset, confirmedBase);
        publishedEnd = initialOffset;
    }

    /**
     * Binds the session to where its commands are made safe: the spool they are appended to and the
     * target's progress. From here an acknowledgement to the source passes no record that is neither
     * on disk nor applied on the target (ADR-048 §2); a spool or a progress that is null counts for
     * nothing.
     */
    public void acknowledgeUpTo(EncryptedSpool spool, LongSupplier appliedEnd) {
        ackSpool = spool;
        durableEnd = spool == null ? () -> -1L : spool::durableEndOffset;
        this.appliedEnd = appliedEnd == null ? () -> -1L : appliedEnd;
        acknowledgementBounded = true;
    }

    /** Bind the runner's lease before reading, including acknowledgements sent inside a timed-out read. */
    public void acknowledgeUpTo(EncryptedSpool spool, LongSupplier appliedEnd, LeaseGuard leaseGuard) {
        acknowledgementLease = java.util.Objects.requireNonNull(leaseGuard);
        acknowledgeUpTo(spool, appliedEnd);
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
        if (ackSpool != null)
            ackSpool.checkFlush();
        try {
            return commands.read();
        } catch (SocketTimeoutException idle) {
            // Unmanaged clients still acknowledge on idle. Runner sessions own a separate heartbeat.
            if (ackSender == null) {
                acknowledgeNow(safeEnd(commands.offset()));
            } else if (behindDisklessRdb) {
                // Redis may discard the initial ACK before it reaps the RDB child.
                pollAck.set(true);
                LockSupport.unpark(ackSender);
            }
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

    /**
     * Acknowledges {@code offset}, or less: never past the last record on disk or applied on the
     * target, whichever is further (ADR-048 §2). The source takes an acknowledgement for what is
     * received - WAIT returns on it, and the backlog may move on - so one past a record that is
     * neither would be a promise a power loss breaks.
     *
     * <p>
     * The same end goes out once, not once per command: at the reader's pace that is a socket write
     * per record for nothing. It is repeated after {@link #ACK_HEARTBEAT_MILLIS} all the same, so a
     * source that waits on a stalled disk still sees the link alive.
     */
    public void acknowledge(long offset) throws IOException {
        if (ackSender != null) {
            published(offset);
            return;
        }
        long safe = safeEnd(offset);
        if (safe <= lastAcknowledged
                && nanoTime.getAsLong() - lastAcknowledgedNanos < TimeUnit.MILLISECONDS.toNanos(ACK_HEARTBEAT_MILLIS))
            return;
        acknowledgeNow(safe);
    }

    /** Start only after the PSYNC exchange and any initial full-sync ACK. */
    synchronized void startAckSender(SyncFlowMetrics metrics) throws IOException {
        if (socket.isClosed() || commands == null || ackSender != null)
            throw new IOException("source replication link is not ready for ACKs");
        this.metrics = metrics;
        Thread sender = Thread.ofVirtual().name("sync-source-ack").unstarted(this::sendAcks);
        ackSender = sender;
        sender.start();
    }

    /** Only the reader raises the ceiling. A flush may complete before publish returns. */
    void published(long offset) {
        publishedEnd = offset;
        progressChanged();
    }

    void progressChanged() {
        Thread sender = ackSender;
        if (sender != null && safeEnd(publishedEnd) > lastAcknowledged)
            LockSupport.unpark(sender);
    }

    long pendingAckBytes() {
        long sent = lastAcknowledged;
        return sent < 0 ? 0 : Math.max(0, safeEnd(publishedEnd) - sent);
    }

    private void sendAcks() {
        Thread self = Thread.currentThread();
        long heartbeat = TimeUnit.MILLISECONDS.toNanos(ACK_HEARTBEAT_MILLIS);
        try {
            while (ackSender == self) {
                boolean poll = pollAck.getAndSet(false);
                long safe = safeEnd(publishedEnd);
                long remaining = heartbeat - (nanoTime.getAsLong() - lastAcknowledgedNanos);
                if (!poll && lastAcknowledged >= 0 && safe <= lastAcknowledged && remaining > 0) {
                    LockSupport.parkNanos(remaining);
                    continue;
                }
                if (ackSender != self)
                    return;
                long start = System.nanoTime();
                acknowledgeNow(safe);
                metrics.ackSend.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
            }
        } catch (IOException | RuntimeException failure) {
            // Unblock a reader in readCommand. Its normal failure path owns reconnect and lease loss.
            if (ackSender == self) {
                metrics.ackFailures.increment();
                close();
            }
        }
    }

    long lastAckOffset() {
        return lastAcknowledged;
    }

    private void acknowledgeNow(long offset) throws IOException {
        if (ackSpool != null)
            ackSpool.checkFlush();
        LeaseGuard lease = acknowledgementLease;
        if (lease != null)
            lease.assertValid();
        handshake.acknowledge(offset);
        lastAcknowledged = offset;
        lastAcknowledgedNanos = nanoTime.getAsLong();
    }

    /** The furthest offset that may be acknowledged now: no further than {@code limit} either. */
    private long safeEnd(long limit) {
        // Not bound to a spool or a target: nothing holds an acknowledgement back.
        if (!acknowledgementBounded)
            return limit;
        // Nothing on disk or applied yet behind the stream's base, as behind a fresh full sync until
        // its first flush: the base stands for all of it - the RDB or the cursor behind it.
        long safe = Math.max(Math.max(durableEnd.getAsLong(), appliedEnd.getAsLong()), streamBaseOffset);
        return Math.min(limit, safe);
    }

    public void readTimeout(Duration timeout) throws IOException {
        readTimeoutMillis = Math.toIntExact(timeout.toMillis());
        socket.setSoTimeout(readTimeoutMillis);
    }

    @Override
    public synchronized void close() {
        Thread sender = ackSender;
        ackSender = null;
        LockSupport.unpark(sender);
        try {
            socket.close();
        } catch (IOException ignored) {
            // Best effort during shutdown.
        }
    }
}
