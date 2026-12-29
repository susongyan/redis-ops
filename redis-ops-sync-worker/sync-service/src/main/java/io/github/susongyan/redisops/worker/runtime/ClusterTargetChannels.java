package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.CommandPlan;
import io.github.susongyan.redisops.worker.protocol.RespProtocolException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.IntSupplier;

/**
 * One task's business sockets (ADR-075). Each source owns its checkpoints and retry
 * policy. A socket writes ordered groups and attributes each reply to its group.
 */
final class ClusterTargetChannels implements ClusterWriteWindow.Sender, AutoCloseable {
    /** Only groups whose first write was never attempted can carry this marker. */
    static final class NotSentException extends IOException {
        NotSentException(IOException cause) {
            super("Cluster connection failed before writing the group", cause);
        }
    }

    private final WorkerRedisConnectionProfile profile;
    private final long taskId;
    private final Duration connectTimeout;
    private final Duration socketTimeout;
    private final LeaseGuard lease;
    private final IntSupplier pipelineSize;
    private final Map<RedisEndpoint, Channel> channels = new HashMap<>();
    private boolean closed;
    // Preserve a master's pacing across reconnects. A new socket gets fresh pipeline credit.
    private final Map<RedisEndpoint, ApplyPacer> pacers = new HashMap<>();
    private final Timer pacingWait;
    private long opsLimit;
    private long byteLimit;

    private final DistributionSummary flushCommands;
    private final DistributionSummary flushBytes;
    private final Timer groupTime;
    private final Timer queueTime;
    private final Timer sendTime;
    private final Timer replyTime;
    private final Counter rejectedGroups;
    private final Counter ioFailures;
    private final Timer windowWait;
    private final DistributionSummary outstanding;
    private final DistributionSummary reservedCommands;

    ClusterTargetChannels(WorkerRedisConnectionProfile profile, long taskId, Duration connectTimeout,
            Duration socketTimeout, LeaseGuard lease, IntSupplier pipelineSize, MeterRegistry meters) {
        this.pacingWait = meters.timer("sync_apply_pacer_wait");
        this.profile = profile;
        this.taskId = taskId;
        this.connectTimeout = connectTimeout;
        this.socketTimeout = socketTimeout;
        this.lease = lease;
        this.pipelineSize = pipelineSize;
        this.flushCommands = meters.summary("sync_cluster_target_flush_commands");
        this.flushBytes = meters.summary("sync_cluster_target_flush_bytes");
        this.groupTime = meters.timer("sync_cluster_target_group_time");
        this.queueTime = meters.timer("sync_cluster_target_queue_time");
        this.sendTime = meters.timer("sync_cluster_target_send_time");
        this.replyTime = meters.timer("sync_cluster_target_reply_time");
        this.rejectedGroups = meters.counter("sync_cluster_target_rejected_groups");
        this.ioFailures = meters.counter("sync_cluster_target_io_failures");
        this.windowWait = meters.timer("sync_cluster_target_pipeline_wait");
        this.reservedCommands = meters.summary("sync_cluster_target_pipeline_reserved");
        this.outstanding = meters.summary("sync_cluster_target_pipeline_outstanding");
    }

    synchronized void limitsUpdated(long ops, long bytes) {
        opsLimit = ops;
        byteLimit = bytes;
        for (var pacer : pacers.values())
            pacer.limitsUpdated(ops, bytes);
        limitsUpdated();
    }

    synchronized void limitsUpdated() {
        notifyAll();
        for (Channel channel : channels.values())
            LockSupport.unpark(channel.writer);
    }

    private Channel channel(RedisEndpoint endpoint, int slot) {
        Channel channel = channels.get(endpoint);
        if (channel == null || channel.stopped) {
            channel = new Channel(endpoint, slot, channel == null ? null : channel.retired);
            channels.put(endpoint, channel);
        }
        return channel;
    }

    /** During a prolonged outage, failed connects must not spend the one permitted resend. */
    @Override
    public void prepare(RedisEndpoint endpoint, int slot) throws IOException {
        CompletableFuture<Void> ready;
        synchronized (this) {
            if (closed)
                throw new CancellationException("Cluster target channels stopped");
            lease.assertValid();
            ready = channel(endpoint, slot).connected;
        }
        try {
            ready.get();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new CancellationException("interrupted opening target channel");
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof IOException error)
                throw error;
            if (failure.getCause() instanceof RuntimeException error)
                throw error;
            if (failure.getCause() instanceof Error error)
                throw error;
            throw new IOException("cannot prepare target channel", failure.getCause());
        }
    }

    @Override
    public CompletableFuture<Void> submit(RedisEndpoint endpoint, int bootstrapSlot,
            List<CommandPlan.PlannedCommand> commands) {
        return submitAll(List.of(new ClusterWriteWindow.Submission(endpoint, bootstrapSlot, commands))).getFirst();
    }

    private record Admission(Channel channel, Group group) {
    }
    private int waiters;

    // The source owns its unadmitted commands. Offer to every ready master before waiting for
    // any one of them. No background producer or overflow queue is created for blocked sources.
    @Override
    public List<CompletableFuture<Void>> submitAll(List<ClusterWriteWindow.Submission> submissions) {
        var results = new ArrayList<CompletableFuture<Void>>(submissions.size());
        var waiting = new ArrayList<Admission>();
        for (var request : submissions) {
            var group = new Group(List.copyOf(request.commands()));
            results.add(group.result);
            try {
                if (group.commands.isEmpty())
                    throw new IllegalArgumentException("expected a target command group");
                TargetCommandSession.rejectDestructive(group.commands);
                synchronized (this) {
                    checkActive();
                    waiting.add(new Admission(channel(request.endpoint(), request.slot()), group));
                }
            } catch (RuntimeException failure) {
                group.result.completeExceptionally(failure);
            }
        }
        try {
            synchronized (this) {
                while (!waiting.isEmpty()) {
                    checkActive();
                    int limit = pipelineSize.getAsInt();
                    waiting.removeIf(a -> a.channel.admit(a.group, limit));
                    if (!waiting.isEmpty()) {
                        long start = System.nanoTime();
                        waiters++;
                        try {
                            wait();
                        } finally {
                            waiters--;
                            windowWait.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
                        }
                    }
                }
            }
        } catch (InterruptedException | RuntimeException failure) {
            if (failure instanceof InterruptedException)
                Thread.currentThread().interrupt();
            for (var a : waiting) {
                if (a.group.admitted != 0)
                    a.channel.stop(failure);
                else
                    a.group.result.completeExceptionally(failure);
            }
        }
        return results;
    }

    private void checkActive() {
        if (closed || Thread.currentThread().isInterrupted())
            throw new CancellationException("Cluster target channels stopped");
        lease.assertValid();
    }

    @Override
    public void close() {
        List<Channel> snapshot;
        synchronized (this) {
            closed = true;
            notifyAll();
            snapshot = List.copyOf(channels.values());
        }
        for (Channel channel : snapshot)
            channel.stop(new CancellationException("Cluster target channels closed"));
    }

    private static final class Group {
        final List<CommandPlan.PlannedCommand> commands;
        final CompletableFuture<Void> result = new CompletableFuture<>();
        final long submitted = System.nanoTime();
        volatile int admitted;
        long firstWrite;
        boolean started;
        boolean flushed;
        boolean replied;
        TargetCommandRejectedException rejection;

        Group(List<CommandPlan.PlannedCommand> commands) {
            this.commands = commands;
        }
    }

    private final class Channel {
        final RedisEndpoint endpoint;
        final ApplyPacer pacer;
        // Guarded by the registry lock. A partial group cannot be interleaved with another source.
        int reserved;
        Group partial;
        Throwable stopCause;
        final ArrayDeque<Group> writes = new ArrayDeque<>();
        final ConcurrentLinkedQueue<Group> replies = new ConcurrentLinkedQueue<>();
        final ArrayDeque<Group> pending = new ArrayDeque<>();
        final CompletableFuture<Void> connected = new CompletableFuture<>();
        final CountDownLatch retired = new CountDownLatch(1);
        // One writer reserves command slots, one reader returns them. Each socket generation owns
        // its counter so a late reply cannot grant credit to its successor.
        final AtomicInteger inFlight = new AtomicInteger();
        volatile boolean waitingForCredit;
        final Thread writer;
        Thread reader;
        TargetCommandSession session;
        boolean stopped;

        Channel(RedisEndpoint endpoint, int slot, CountDownLatch predecessor) {
            this.endpoint = endpoint;
            pacer = pacers.computeIfAbsent(endpoint, ignored -> new ApplyPacer(pacingWait));
            writer = Thread.startVirtualThread(() -> write(slot, predecessor));
        }

        private boolean admit(Group group, int limit) {
            if (stopped) {
                if (group.admitted == 0)
                    group.result.completeExceptionally(
                            stopCause instanceof IOException io ? new NotSentException(io) : stopCause);
                return true;
            }
            if (reserved >= limit || (partial != null && partial != group))
                return false;
            int take = Math.min(limit - reserved, group.commands.size() - group.admitted);
            if (group.admitted == 0) {
                pending.addLast(group);
                writes.addLast(group);
            }
            reserved += take;
            reservedCommands.record(reserved);
            group.admitted += take;
            partial = group.admitted == group.commands.size() ? null : group;
            LockSupport.unpark(writer);
            return partial == null;
        }

        private Group pollWrite() {
            synchronized (ClusterTargetChannels.this) {
                if (closed || stopped)
                    throw new CancellationException("Cluster target channels stopped");
                return writes.pollFirst();
            }
        }

        private void write(int slot, CountDownLatch predecessor) {
            try {
                // A submit racing disconnect need not block, but its new socket must wait until
                // the old socket is closed and all of its unconfirmed groups have been settled.
                if (predecessor != null)
                    predecessor.await();
                lease.assertValid();
                var opened = TargetCommandSession.clusterSlot(profile, endpoint, taskId, connectTimeout,
                        socketTimeout, "incremental", slot);
                synchronized (ClusterTargetChannels.this) {
                    if (!stopped && !closed) {
                        session = opened;
                        reader = Thread.startVirtualThread(this::read);
                    }
                }
                if (session == null) {
                    opened.close();
                    return;
                }
                connected.complete(null);
                Group group = null;
                int offset = 0;
                while (true) {
                    if (group == null)
                        group = pollWrite();
                    if (group == null || group.admitted == offset) {
                        if (Thread.interrupted())
                            throw new InterruptedException();
                        LockSupport.park(this);
                        continue;
                    }
                    pacer.awaitSend(lease);
                    int available = awaitCredit();
                    long sending = System.nanoTime();
                    var finished = new ArrayList<Group>();
                    int count = 0;
                    long bytes = 0;
                    while (group != null && count < available) {
                        if (offset == 0) {
                            synchronized (ClusterTargetChannels.this) {
                                if (stopped || closed)
                                    return;
                                group.started = true;
                            }
                            // The reader owns one logical group even if it spans several flushes.
                            group.firstWrite = System.nanoTime();
                            queueTime.record(group.firstWrite - group.submitted, TimeUnit.NANOSECONDS);
                            replies.add(group);
                        }
                        int size = Math.min(available - count, group.admitted - offset);
                        if (size == 0)
                            break;
                        var part = group.commands.subList(offset, offset + size);
                        outstanding.record(inFlight.addAndGet(size));
                        session.writePipelineBuffered(part, lease);
                        count += size;
                        for (var command : part)
                            bytes += command.encodedBytes();
                        offset += size;
                        if (offset == group.commands.size()) {
                            finished.add(group);
                            offset = 0;
                            group = count < available ? pollWrite() : null;
                        }
                    }
                    synchronized (ClusterTargetChannels.this) {
                        pacer.sent(sending, count, bytes, opsLimit, byteLimit);
                    }
                    session.flushPipeline(lease);
                    sendTime.record(System.nanoTime() - sending, TimeUnit.NANOSECONDS);
                    flushCommands.record(count);
                    flushBytes.record(bytes);
                    for (Group complete : finished)
                        finishedSide(complete, true, null);
                }
            } catch (Throwable failure) {
                stop(failure);
            }
        }

        private int awaitCredit() throws InterruptedException {
            int room = pipelineSize.getAsInt() - inFlight.get();
            if (room > 0)
                return room;
            long start = System.nanoTime();
            waitingForCredit = true;
            try {
                // Recheck after publishing the waiter. Resize, shutdown and replies all wake it.
                while ((room = pipelineSize.getAsInt() - inFlight.get()) <= 0) {
                    lease.assertValid();
                    if (Thread.interrupted())
                        throw new InterruptedException();
                    LockSupport.park(this);
                }
                return room;
            } finally {
                waitingForCredit = false;
                windowWait.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
            }
        }

        private void consumed() {
            inFlight.decrementAndGet();
            synchronized (ClusterTargetChannels.this) {
                reserved--;
                if (waiters > 0)
                    ClusterTargetChannels.this.notifyAll();
            }
            if (waitingForCredit)
                LockSupport.unpark(writer);
        }

        private void read() {
            try {
                while (true) {
                    Group group = replies.poll();
                    if (group == null) {
                        // Retire dead idle sockets before a new, possibly non-repeatable write.
                        // The writer registers its group before emitting any command bytes.
                        try {
                            session.awaitPipelineInput();
                        } catch (java.net.SocketTimeoutException idle) {
                            continue;
                        }
                        group = replies.poll();
                        if (group == null)
                            throw new RespProtocolException("unsolicited target reply");
                    }
                    var rejected = session.readPipelineReplies(group.commands, lease, this::consumed);
                    // Includes transmitting this group and any earlier work on the same connection.
                    replyTime.record(System.nanoTime() - group.firstWrite, TimeUnit.NANOSECONDS);
                    if (rejected != null)
                        rejectedGroups.increment();
                    // A Redis error is a complete reply. Later groups may include another
                    // source's non-idempotent writes, so continue reading this same socket.
                    finishedSide(group, false, rejected);
                }
            } catch (Throwable failure) {
                stop(failure);
            }
        }

        // Both sides process groups in FIFO order. Neither waits for the other between groups.
        private void finishedSide(Group group, boolean writerDone, TargetCommandRejectedException rejection) {
            synchronized (ClusterTargetChannels.this) {
                if (stopped || closed)
                    return;
                lease.assertValid();
                if (writerDone) {
                    group.flushed = true;
                } else {
                    group.replied = true;
                    group.rejection = rejection;
                }
                if (!group.flushed || !group.replied)
                    return;
                pending.removeFirst();
            }
            completeReply(group);
        }

        private void completeReply(Group group) {
            if (group.rejection != null) {
                group.result.completeExceptionally(group.rejection);
                return;
            }
            groupTime.record(System.nanoTime() - group.submitted, TimeUnit.NANOSECONDS);
            group.result.complete(null);
        }

        private void stop(Throwable failure) {
            synchronized (ClusterTargetChannels.this) {
                if (stopped)
                    return;
                stopped = true;
                stopCause = failure;
                ClusterTargetChannels.this.notifyAll();
            }
            try {
                if (failure instanceof IOException)
                    ioFailures.increment();
                connected.completeExceptionally(failure);
                if (session != null)
                    session.close();
                if (writer != Thread.currentThread())
                    writer.interrupt();
                if (reader != null && reader != Thread.currentThread())
                    reader.interrupt();
                for (Group group : pending) {
                    // A large write can fail after a previous group in the same flush has
                    // already been fully answered. That earlier outcome is known.
                    if (failure instanceof IOException && group.replied && lease.valid())
                        completeReply(group);
                    else if (failure instanceof IOException io && !group.started)
                        group.result.completeExceptionally(new NotSentException(io));
                    else
                        group.result.completeExceptionally(failure);
                }
            } finally {
                synchronized (ClusterTargetChannels.this) {
                    channels.remove(endpoint, this);
                }
                retired.countDown();
            }
        }
    }
}
