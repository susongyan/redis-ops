package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.CommandPlan;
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
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.IntSupplier;

/**
 * One task's business sockets (ADR-075). Each source owns its WATCH, checkpoints and retry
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
    private final DistributionSummary flushCommands;
    private final DistributionSummary flushBytes;
    private final Timer groupTime;

    ClusterTargetChannels(WorkerRedisConnectionProfile profile, long taskId, Duration connectTimeout,
            Duration socketTimeout, LeaseGuard lease, IntSupplier pipelineSize, MeterRegistry meters) {
        this.profile = profile;
        this.taskId = taskId;
        this.connectTimeout = connectTimeout;
        this.socketTimeout = socketTimeout;
        this.lease = lease;
        this.pipelineSize = pipelineSize;
        this.flushCommands = meters.summary("sync_cluster_target_flush_commands");
        this.flushBytes = meters.summary("sync_cluster_target_flush_bytes");
        this.groupTime = meters.timer("sync_cluster_target_group_time");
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
        var group = new Group(List.copyOf(commands));
        if (group.commands.isEmpty())
            return CompletableFuture.failedFuture(new IllegalArgumentException("expected a target command group"));
        try {
            TargetCommandSession.rejectDestructive(group.commands);
        } catch (SyncBlockedException blocked) {
            return CompletableFuture.failedFuture(blocked);
        }
        synchronized (this) {
            if (closed || Thread.currentThread().isInterrupted())
                return CompletableFuture.failedFuture(new CancellationException("Cluster target channels stopped"));
            try {
                lease.assertValid();
            } catch (LeaseGuard.LeaseLostException lost) {
                return CompletableFuture.failedFuture(lost);
            }
            Channel channel = channel(endpoint, bootstrapSlot);
            channel.pending.addLast(group);
            channel.writes.add(group);
        }
        return group.result;
    }

    @Override
    public void close() {
        List<Channel> snapshot;
        synchronized (this) {
            closed = true;
            snapshot = List.copyOf(channels.values());
        }
        for (Channel channel : snapshot)
            channel.stop(new CancellationException("Cluster target channels closed"));
    }

    private static final class Group {
        final List<CommandPlan.PlannedCommand> commands;
        final CompletableFuture<Void> result = new CompletableFuture<>();
        final long submitted = System.nanoTime();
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
        final BlockingQueue<Group> writes = new LinkedBlockingQueue<>();
        final BlockingQueue<Group> replies = new LinkedBlockingQueue<>();
        final ArrayDeque<Group> pending = new ArrayDeque<>();
        final CompletableFuture<Void> connected = new CompletableFuture<>();
        final CountDownLatch retired = new CountDownLatch(1);
        final Thread writer;
        Thread reader;
        TargetCommandSession session;
        boolean stopped;

        Channel(RedisEndpoint endpoint, int slot, CountDownLatch predecessor) {
            this.endpoint = endpoint;
            writer = Thread.startVirtualThread(() -> write(slot, predecessor));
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
                while (true) {
                    Group first = writes.take();
                    var batch = new ArrayList<Group>();
                    batch.add(first);
                    int remaining = pipelineSize.getAsInt() - first.commands.size();
                    Group next;
                    while ((next = writes.peek()) != null && next.commands.size() <= remaining) {
                        batch.add(writes.remove());
                        remaining -= next.commands.size();
                    }
                    int count = 0;
                    long bytes = 0;
                    for (Group group : batch) {
                        synchronized (ClusterTargetChannels.this) {
                            if (stopped || closed)
                                return;
                            // Once a write is possible, even a failed flush has an uncertain outcome.
                            group.started = true;
                        }
                        // Start draining before a large group finishes writing.
                        replies.add(group);
                        session.writePipelineBuffered(group.commands, lease);
                        count += group.commands.size();
                        for (var command : group.commands)
                            bytes += command.encodedBytes();
                    }
                    session.flushPipeline(lease);
                    flushCommands.record(count);
                    flushBytes.record(bytes);
                    for (Group group : batch)
                        finishedSide(group, true, null);
                }
            } catch (Throwable failure) {
                stop(failure);
            }
        }

        private void read() {
            try {
                while (true) {
                    Group group = replies.take();
                    var rejected = session.readPipelineReplies(group.commands, lease);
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
            }
            try {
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
