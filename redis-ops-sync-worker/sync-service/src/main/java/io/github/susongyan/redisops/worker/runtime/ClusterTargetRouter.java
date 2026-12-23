package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.CommandPlan;
import io.github.susongyan.redisops.worker.protocol.RedisSlot;
import io.github.susongyan.redisops.worker.protocol.RespProtocolException;
import io.github.susongyan.redisops.worker.protocol.TargetErrorClass;

import java.io.IOException;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.LockSupport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Target-side protocol of one Cluster channel under the two-key layout (ADR-040). The fence and
 * the cursor live on the channel's anchor slot; the business commands are grouped per target
 * master and sent as one pipeline each, before a conditional cursor update on the anchor. The
 * recovery of a lost connection or a refused command ({@link TargetBatchApplier}) rebuilds every
 * node connection and re-pulls the topology, and a resend only repeats the nodes whose replies
 * were not read back.
 */
// Non-final so unit tests can substitute the restore path with a Mockito subclass mock
// (the project pins mock-maker-subclass).
class ClusterTargetRouter implements AutoCloseable, TargetBatchApplier.Reconnect {
    private static final Logger log = LoggerFactory.getLogger(ClusterTargetRouter.class);

    private final WorkerRedisConnectionProfile profile;
    private final RedisDataEndpointResolver endpoints;
    private final long taskId;
    private final String channel;
    private final Duration connectTimeout;
    private final Duration socketTimeout;
    private final TargetBatchApplier.Events events;
    private final ClusterWriteWindow.Sender shared;
    private final MasterConnection[] slots = new MasterConnection[16384];
    private final Map<RedisEndpoint, MasterConnection> connections = new LinkedHashMap<>();
    private volatile List<MasterConnection> allMasters = List.of();
    private volatile boolean closed;
    private int anchorSlot = -1;

    ClusterTargetRouter(WorkerRedisConnectionProfile profile, RedisDataEndpointResolver endpoints, long taskId,
            String channel, Duration connectTimeout, Duration socketTimeout, TargetBatchApplier.Events events)
            throws IOException {
        this(profile, endpoints, taskId, channel, connectTimeout, socketTimeout, events,
                endpoints.resolveClusterMasters(profile));
    }

    ClusterTargetRouter(WorkerRedisConnectionProfile profile, RedisDataEndpointResolver endpoints, long taskId,
            String channel, Duration connectTimeout, Duration socketTimeout, TargetBatchApplier.Events events,
            List<RedisDataEndpointResolver.ClusterMaster> masters) {
        this(profile, endpoints, taskId, channel, connectTimeout, socketTimeout, events, masters, null);
    }

    ClusterTargetRouter(WorkerRedisConnectionProfile profile, RedisDataEndpointResolver endpoints, long taskId,
            String channel, Duration connectTimeout, Duration socketTimeout, TargetBatchApplier.Events events,
            List<RedisDataEndpointResolver.ClusterMaster> masters, ClusterWriteWindow.Sender shared) {
        this.shared = shared;
        this.profile = profile;
        this.endpoints = endpoints;
        this.taskId = taskId;
        this.channel = channel;
        this.connectTimeout = connectTimeout;
        this.socketTimeout = socketTimeout;
        this.events = events;
        installTopology(masters);
    }

    synchronized void refreshTopology() throws IOException {
        requireOpen();
        installTopology(endpoints.resolveClusterMasters(profile));
    }

    private void installTopology(List<RedisDataEndpointResolver.ClusterMaster> masters) {
        MasterConnection[] refreshed = new MasterConnection[16384];
        for (RedisDataEndpointResolver.ClusterMaster master : masters) {
            MasterConnection connection = connections.computeIfAbsent(master.endpoint(),
                    endpoint -> new MasterConnection(endpoint, master.slotStart()));
            for (int slot = master.slotStart(); slot <= master.slotEnd(); slot++)
                refreshed[slot] = connection;
        }
        for (int slot = 0; slot < refreshed.length; slot++)
            if (refreshed[slot] == null)
                throw new IllegalStateException("target Cluster has no owner for slot " + slot);
        System.arraycopy(refreshed, 0, slots, 0, slots.length);
        allMasters = Arrays.stream(refreshed).distinct().toList();
    }

    /**
     * Publishes the fence on the channel's anchor slot once per runtime and returns the cursor
     * matched by the same metadata update (ADR-076). No retry: a second attempt could only tell the
     * first one's outcome apart by reading the anchor, which the caller does when it starts.
     */
    TargetCommandSession.FencePublication publishFences(BitSet ownedSlots, TargetFence fence, LeaseGuard leaseGuard)
            throws IOException {
        anchorSlot = ownedSlots.nextSetBit(0);
        if (anchorSlot < 0)
            throw new IllegalArgumentException("Cluster channel owns no slots");
        return anchorSession().publishFence(fence, leaseGuard);
    }

    /**
     * The checkpoint a completed full sync starts from, written through the batch protocol with
     * no commands: a lost cursor reply after minutes of restoring costs one re-read, not the
     * full sync.
     */
    TargetCheckpoint initializeFullCheckpoint(BitSet ownedSlots, TargetCheckpoint checkpoint, TargetFence fence,
            LeaseGuard leaseGuard) throws IOException {
        requireAnchor();
        return applier().apply(new ClusterBatch(List.of()), checkpoint, fence, leaseGuard);
    }

    void restore(TargetCommandSession.RestoreRequest request, LeaseGuard leaseGuard) throws IOException {
        restore(List.of(request), leaseGuard);
    }

    /**
     * Restores a batch by grouping it per target master and applying one pipeline per node. A
     * transient cluster-wide state (a CLUSTERDOWN failover window, LOADING after a restart) is
     * retried with backoff instead of failing the full sync — RESTORE is idempotent under
     * REPLACE and the lease guard still bounds this writer. Other errors keep a single
     * topology-refresh retry; a refusal of the permanent class — a payload the target cannot load —
     * keeps none (ADR-041 §2). Every failed send is logged by the node that answered it.
     */
    void restore(List<TargetCommandSession.RestoreRequest> requests, LeaseGuard leaseGuard) throws IOException {
        if (requests.isEmpty())
            return;
        for (int attempt = 0;; attempt++) {
            try {
                restoreGrouped(requests, leaseGuard);
                return;
            } catch (IOException | RespProtocolException error) {
                // A payload the target cannot load is refused by whichever node owns the slot
                // (ADR-041 §2): no refresh and no second send of the same bytes.
                if (error instanceof FullRestoreRejectedException rejected
                        && rejected.errorClass() == TargetErrorClass.PERMANENT)
                    throw rejected;
                // Topology may have moved slots between nodes: re-group against the fresh mapping.
                try {
                    refreshTopology();
                } catch (IOException refreshFailure) {
                    refreshFailure.addSuppressed(error);
                    throw refreshFailure;
                }
                boolean transientClusterState = error instanceof RespProtocolException protocol
                        && isTransientClusterState(protocol.getMessage());
                int maxAttempts = transientClusterState ? 5 : 2;
                if (attempt >= maxAttempts - 1)
                    throw error;
                if (transientClusterState && !backoff(attempt))
                    throw new IOException("interrupted while waiting for the Cluster target", error);
            }
        }
    }

    private static boolean isTransientClusterState(String message) {
        return message != null && (message.contains("CLUSTERDOWN") || message.contains("LOADING"));
    }

    /** Sleeps 1s, 2s, 4s, 8s before the next transient-state retry; false when interrupted. */
    private static boolean backoff(int attempt) {
        if (Thread.interrupted())
            return false;
        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1000L << attempt));
        return !Thread.currentThread().isInterrupted();
    }

    private void restoreGrouped(List<TargetCommandSession.RestoreRequest> requests, LeaseGuard leaseGuard)
            throws IOException {
        Map<MasterConnection, List<TargetCommandSession.RestoreRequest>> byNode = new LinkedHashMap<>();
        for (TargetCommandSession.RestoreRequest request : requests)
            byNode.computeIfAbsent(connection(RedisSlot.of(request.key())), ignored -> new ArrayList<>())
                    .add(request);
        for (Map.Entry<MasterConnection, List<TargetCommandSession.RestoreRequest>> entry : byNode.entrySet())
            entry.getKey().restoreNodeBatch(entry.getValue(), leaseGuard);
    }

    /**
     * One incremental batch (ADR-040 §3): anchor read and validation, one pipeline per target
     * master, then the anchor cursor write. Task runners use the same per-master sender for
     * mixed commands, planned transactions and broadcasts as for the progressive window (ADR-075).
     * The source owns all retries, confirmations and cursor recovery.
     */
    TargetCheckpoint apply(List<CommandPlan.PlannedCommand> commands, TargetCheckpoint checkpoint, TargetFence fence,
            LeaseGuard leaseGuard) throws IOException {
        return apply(commands, checkpoint, fence, leaseGuard, null, null);
    }

    TargetCheckpoint apply(List<CommandPlan.PlannedCommand> commands, TargetCheckpoint checkpoint, TargetFence fence,
            LeaseGuard leaseGuard, TargetCheckpoint previous, TargetBatchApplier.OutageWait outage) throws IOException {
        for (CommandPlan.PlannedCommand command : commands)
            if (command.slot() < 0 && command.slot() != CommandPlan.ALL_MASTERS_SLOT)
                throw new SyncBlockedException("BLOCKED_CLUSTER_COMMAND",
                        "target Cluster command does not have a Redis slot");
        return applier().apply(new ClusterBatch(commands), checkpoint, fence, leaseGuard, previous, outage);
    }

    Optional<TargetCheckpoint> checkpoint() throws IOException {
        return anchorSession().checkpoint();
    }

    void loadFunction(byte[] payload, LeaseGuard leaseGuard) throws IOException {
        for (MasterConnection connection : allMasters)
            connection.loadFunction(payload, leaseGuard);
    }

    // Split-path operations (design doc §7): the split writer is single-threaded, but its batches
    // share these node connections with the restore lanes, so every call goes through the
    // MasterConnection monitor. No fence is involved: the split key's slot carries none, the
    // lease guard bounds the writer (ADR-040 §7).

    void applySplitBatch(byte[] slotKey, List<byte[][]> commands, LeaseGuard leaseGuard) throws IOException {
        connection(RedisSlot.of(slotKey)).applySplitBatch(commands, leaseGuard);
    }

    long splitLlen(byte[] key) throws IOException {
        return connection(RedisSlot.of(key)).llen(key);
    }

    long splitExists(byte[] key) throws IOException {
        return connection(RedisSlot.of(key)).exists(key);
    }

    long splitUnlink(byte[] key) throws IOException {
        return connection(RedisSlot.of(key)).unlink(key);
    }

    long splitProtoMaxBulkLen() throws IOException {
        return connections.values().iterator().next().protoMaxBulkLen();
    }

    /** Drops the node connection serving the slot and refreshes the topology (MOVED retry path). */
    void reopenSplit(byte[] slotKey) throws IOException {
        connection(RedisSlot.of(slotKey)).close();
        refreshTopology();
    }

    /**
     * Every node connection is dropped and the topology re-pulled; the next attempt re-groups
     * against it. The anchor's cached state is gone with its session, and the applier reads the
     * control state again before anything is written.
     */
    @Override
    public synchronized void reopen() throws IOException {
        requireOpen();
        for (MasterConnection connection : connections.values())
            connection.close();
        refreshTopology();
    }

    @Override
    public synchronized void close() {
        closed = true;
        for (MasterConnection connection : connections.values())
            connection.close();
        connections.clear();
    }

    private void requireOpen() {
        if (closed)
            throw new CancellationException("Cluster target router closed");
    }

    TargetBatchApplier applier() {
        return new TargetBatchApplier(this, events);
    }

    RedisEndpoint targetForSlot(int slot) {
        return connection(slot).endpoint;
    }

    TargetCommandSession.ControlState readWindowState(LeaseGuard lease) throws IOException {
        return anchorSession().readControlState(lease);
    }

    void writeWindowCursor(TargetCheckpoint checkpoint, LeaseGuard lease) throws IOException {
        anchorSession().writeCursor(checkpoint, lease);
    }

    private MasterConnection connection(int slot) {
        if (slot < 0 || slot >= slots.length)
            throw new IllegalArgumentException("invalid Redis slot");
        return slots[slot];
    }

    private void requireAnchor() {
        if (anchorSlot < 0)
            throw new IllegalStateException("Cluster target fence has not been published");
    }

    // The channel's apply thread alone uses the anchor. Lock only session acquisition so
    // close() can interrupt a stalled reply immediately on cancellation or lease loss.
    private TargetCommandSession anchorSession() throws IOException {
        requireAnchor();
        return connection(anchorSlot).anchor(anchorSlot);
    }

    /**
     * The commands of one batch as {@link TargetBatchApplier.Batch} sees them. Commands stay
     * pending until their node's whole pipeline has been read back, so a resend after a lost
     * connection repeats only the nodes whose replies were not read; they are grouped against the
     * current topology on every send, because a reopen may have moved slots between nodes. Each
     * command keeps its index in the batch, so a refusal is reported where the operator finds it
     * in the spool, not at its position inside the node pipeline.
     */
    private final class ClusterBatch implements TargetBatchApplier.Batch {
        private record Indexed(int index, CommandPlan.PlannedCommand command) {
        }

        private final List<Indexed> pending;
        private final boolean parallelSets;
        /** Masters that have already confirmed each {@link CommandPlan#ALL_MASTERS_SLOT} command. */
        private final Map<Integer, Set<RedisEndpoint>> broadcastConfirmed = new HashMap<>();
        // Only the caller mutates confirmation state, after all in-flight sends in a round finish.
        private final BitSet confirmed = new BitSet();
        private int confirmedDeliveries;

        private ClusterBatch(List<CommandPlan.PlannedCommand> commands) {
            // Only a router without task-owned channels needs the original local socket path.
            this.parallelSets = shared == null && commands.size() > 1 && commands.stream().allMatch(
                    command -> command.slot() >= 0 && "SET".equals(command.commandName()));
            this.pending = new ArrayList<>();
            for (int i = 0; i < commands.size(); i++)
                pending.add(new Indexed(i, commands.get(i)));
        }

        @Override
        public int pendingCommands() {
            return pending.size();
        }

        @Override
        public String resendDetail() {
            if (pending.isEmpty())
                return "";
            Set<MasterConnection> nodes = new HashSet<>();
            for (Indexed command : pending) {
                if (command.command().slot() == CommandPlan.ALL_MASTERS_SLOT) {
                    Set<RedisEndpoint> confirmed = broadcastConfirmed.getOrDefault(command.index(), Set.of());
                    for (MasterConnection master : allMasters)
                        if (!confirmed.contains(master.endpoint))
                            nodes.add(master);
                } else {
                    nodes.add(connection(command.command().slot()));
                }
            }
            return " nodes=" + nodes.size();
        }

        @Override
        public TargetCommandSession.ControlState readControlState(LeaseGuard leaseGuard) throws IOException {
            return readWindowState(leaseGuard);
        }

        private Map<MasterConnection, List<Indexed>> pendingByNode() {
            Map<MasterConnection, List<Indexed>> byNode = new LinkedHashMap<>();
            for (Indexed command : pending) {
                if (command.command().slot() == CommandPlan.ALL_MASTERS_SLOT) {
                    Set<RedisEndpoint> confirmed = broadcastConfirmed.computeIfAbsent(command.index(),
                            ignored -> new HashSet<>());
                    for (MasterConnection master : allMasters)
                        if (!confirmed.contains(master.endpoint))
                            byNode.computeIfAbsent(master, ignored -> new ArrayList<>()).add(command);
                } else {
                    byNode.computeIfAbsent(connection(command.command().slot()), ignored -> new ArrayList<>())
                            .add(command);
                }
            }
            return byNode;
        }

        @Override
        public void prepareRetry(LeaseGuard leaseGuard) throws IOException {
            for (MasterConnection master : pendingByNode().keySet()) {
                leaseGuard.assertValid();
                if (shared == null)
                    master.node();
                else
                    shared.prepare(master.endpoint, master.bootstrapSlot);
            }
        }

        @Override
        public void send(TargetFence fence, LeaseGuard leaseGuard) throws IOException {
            var byNode = pendingByNode();
            try {
                if (shared != null) {
                    sendShared(new ArrayList<>(byNode.entrySet()), leaseGuard);
                } else if (byNode.size() > 1 && parallelSets) {
                    sendParallel(new ArrayList<>(byNode.entrySet()), leaseGuard);
                } else {
                    for (var group : byNode.entrySet()) {
                        try {
                            sendNode(group, leaseGuard);
                        } catch (TargetCommandRejectedException rejected) {
                            confirmedDeliveries += group.getValue().size() - rejected.rejected();
                            throw rejected;
                        }
                        confirm(group);
                    }
                }
            } catch (TargetCommandRejectedException rejected) {
                if (rejected.errorClass() == TargetErrorClass.TRANSIENT)
                    refreshTopology();
                throw rejected.beside(confirmedDeliveries);
            } finally {
                pending.removeIf(item -> confirmed.get(item.index()));
            }
            pending.removeIf(item -> item.command().slot() == CommandPlan.ALL_MASTERS_SLOT
                    && allMasters.stream().allMatch(
                            master -> broadcastConfirmed.getOrDefault(item.index(), Set.of())
                                    .contains(master.endpoint)));
        }

        private void sendNode(Map.Entry<MasterConnection, List<Indexed>> group, LeaseGuard guard)
                throws IOException {
            var commands = group.getValue();
            guard.assertValid();
            try {
                group.getKey().applyPipeline(commands.stream().map(Indexed::command).toList(), guard);
            } catch (TargetCommandRejectedException rejected) {
                int index = commands.get(rejected.index()).index();
                throw rejected.atIndex(index).onNode(group.getKey().address());
            }
        }

        private void confirm(Map.Entry<MasterConnection, List<Indexed>> group) {
            confirmedDeliveries += group.getValue().size();
            for (Indexed item : group.getValue()) {
                if (item.command().slot() == CommandPlan.ALL_MASTERS_SLOT)
                    broadcastConfirmed.get(item.index()).add(group.getKey().endpoint);
                else
                    confirmed.set(item.index());
            }
        }

        private void sendParallel(List<Map.Entry<MasterConnection, List<Indexed>>> groups, LeaseGuard guard)
                throws IOException {
            try (var sends = Executors.newVirtualThreadPerTaskExecutor()) {
                guard.assertValid();
                var results = sends.invokeAll(groups.stream().<Callable<Void>>map(group -> () -> {
                    sendNode(group, guard);
                    return null;
                }).toList());
                guard.assertValid();
                collect(groups, results);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new CancellationException("interrupted sending Cluster batch");
            }
        }

        /**
         * Enqueue every target before waiting. The writer preserves group order, including
         * a planned transaction or a broadcast at its original position on each node.
         */
        private void sendShared(List<Map.Entry<MasterConnection, List<Indexed>>> groups, LeaseGuard guard)
                throws IOException {
            guard.assertValid();
            var results = new ArrayList<CompletableFuture<Void>>(groups.size());
            for (var group : groups) {
                var master = group.getKey();
                results.add(shared.submit(master.endpoint, master.bootstrapSlot,
                        group.getValue().stream().map(Indexed::command).toList()));
            }
            try {
                collect(groups, results);
                guard.assertValid();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new CancellationException("interrupted awaiting Cluster target replies");
            }
        }

        /** Settle every submitted node before considering a retry, even if the first one failed. */
        private void collect(List<Map.Entry<MasterConnection, List<Indexed>>> groups,
                List<? extends Future<?>> results) throws InterruptedException, IOException {
            Throwable failure = null;
            for (int i = 0; i < results.size(); i++) {
                try {
                    results.get(i).get();
                    confirm(groups.get(i));
                } catch (ExecutionException failed) {
                    Throwable cause = failed.getCause();
                    var group = groups.get(i);
                    if (cause instanceof TargetCommandRejectedException rejected) {
                        int applied = group.getValue().size() - rejected.rejected();
                        confirmedDeliveries += applied;
                        if (shared != null) {
                            var indexed = rejected.atIndex(group.getValue().get(rejected.index()).index())
                                    .onNode(group.getKey().address()).beside(applied);
                            cause = indexed;
                            if (applied > 0 && indexed.errorClass() == TargetErrorClass.TRANSIENT
                                    && !canRepeat(group.getValue())) {
                                events.event(indexed.eventLine());
                                cause = new SyncBlockedException("BLOCKED_TARGET_COMMAND_REJECTED",
                                        "partial target group cannot be replayed without repeating a write", indexed);
                            }
                        }
                    } else if (shared != null
                            && (cause instanceof IOException || cause instanceof RespProtocolException)
                            && !(cause instanceof ClusterTargetChannels.NotSentException)
                            && !canRepeat(group.getValue())) {
                        cause = new SyncBlockedException("BLOCKED_TARGET_UNREACHABLE",
                                "target write outcome unknown, inspect the target before resuming", cause);
                    }
                    if (failure == null || priority(cause) > priority(failure))
                        failure = cause;
                }
            }
            if (failure instanceof IOException io)
                throw io;
            if (failure instanceof RuntimeException runtime)
                throw runtime;
            if (failure instanceof Error error)
                throw error;
            if (failure != null)
                throw new IllegalStateException(failure);
        }

        /**
         * An error can affect one group while other masters have already succeeded.
         * Only retry an uncertain group if the whole group can be safely repeated in order.
         */
        private boolean canRepeat(List<Indexed> commands) {
            var family = commands.getFirst().command().replayFamily();
            return family != CommandPlan.PlannedCommand.ReplayFamily.NONE
                    && commands.stream().allMatch(item -> item.command().replayFamily() == family);
        }

        private static int priority(Throwable failure) {
            if (failure instanceof SyncBlockedException)
                return 3;
            if (failure instanceof TargetCommandRejectedException rejected)
                return rejected.errorClass() == TargetErrorClass.PERMANENT ? 4 : 1;
            if (failure instanceof IOException || failure instanceof RespProtocolException)
                return 2;
            return 5; // Lease loss, cancellation and unexpected failures cannot enter retry.
        }

        @Override
        public void writeCursor(TargetCheckpoint next, LeaseGuard leaseGuard) throws IOException {
            writeWindowCursor(next, leaseGuard);
        }
    }

    /**
     * One master and its two sessions: a node session for everything that names no reserved key
     * (business pipelines, restores, functions, split batches) and, only on the master serving
     * the anchor, a session whose keyspace is the anchor's. Both are opened lazily and dropped
     * together.
     */
    private final class MasterConnection implements AutoCloseable {
        private final RedisEndpoint endpoint;
        /** First slot of the first range this master served: the keyspace slot of the node session. */
        private final int bootstrapSlot;
        private TargetCommandSession node;
        private TargetCommandSession anchor;
        private int anchorSlot = -1;

        private MasterConnection(RedisEndpoint endpoint, int bootstrapSlot) {
            this.endpoint = endpoint;
            this.bootstrapSlot = bootstrapSlot;
        }

        String address() {
            return endpoint.host() + ":" + endpoint.port();
        }

        /**
         * One pipeline per node batch; no internal retry, the applier decides what a failure means.
         * A lost connection costs this master's sessions (the anchor's cached state with them),
         * which is what the reopen that follows does to every master anyway.
         */
        // Incremental apply has one writer per node, after full restore has drained. Keep only
        // session acquisition and replacement synchronized: holding a monitor during socket I/O
        // or a reply-reader join would pin the virtual writer on Java 21.
        void applyPipeline(List<CommandPlan.PlannedCommand> commands, LeaseGuard leaseGuard)
                throws IOException {
            try {
                node().applyPipeline(commands, leaseGuard);
            } catch (IOException | RespProtocolException error) {
                // The reply stream may be partially consumed: the connection is only fit for reconnect.
                reconnect();
                throw error;
            }
        }

        synchronized void restoreNodeBatch(List<TargetCommandSession.RestoreRequest> requests,
                LeaseGuard leaseGuard) throws IOException {
            try {
                node().restoreNodeBatch(requests, leaseGuard);
            } catch (IOException | RespProtocolException error) {
                log.warn("Cluster full restore task {} channel {}: node batch of {} on {} failed: {}{}",
                        taskId, channel, requests.size(), address(), FailureDetail.describe(error),
                        FailureDetail.keyLabel(requests.get(0).key()));
                reconnect();
                throw error;
            }
        }

        synchronized void loadFunction(byte[] payload, LeaseGuard leaseGuard) throws IOException {
            node().loadFunction(payload, leaseGuard);
        }

        synchronized void applySplitBatch(List<byte[][]> commands, LeaseGuard leaseGuard) throws IOException {
            node().applySplitBatch(commands, leaseGuard);
        }

        synchronized long llen(byte[] key) throws IOException {
            return node().llen(key);
        }

        synchronized long exists(byte[] key) throws IOException {
            return node().exists(key);
        }

        synchronized long unlink(byte[] key) throws IOException {
            return node().unlink(key);
        }

        synchronized long protoMaxBulkLen() throws IOException {
            return node().protoMaxBulkLen();
        }

        private synchronized TargetCommandSession node() throws IOException {
            requireOpen();
            if (node == null)
                node = TargetCommandSession.clusterSlot(profile, endpoint, taskId, connectTimeout, socketTimeout,
                        channel, bootstrapSlot);
            return node;
        }

        private synchronized TargetCommandSession anchor(int slot) throws IOException {
            requireOpen();
            if (anchor == null || anchorSlot != slot) {
                closeQuietly(anchor);
                anchor = TargetCommandSession.clusterSlot(profile, endpoint, taskId, connectTimeout, socketTimeout,
                        channel, slot);
                anchorSlot = slot;
            }
            return anchor;
        }

        private synchronized void reconnect() {
            closeQuietly(node);
            closeQuietly(anchor);
            node = null;
            anchor = null;
            anchorSlot = -1;
        }

        @Override
        public synchronized void close() {
            reconnect();
        }
    }

    static BitSet allSlots() {
        BitSet result = new BitSet(16384);
        result.set(0, 16384);
        return result;
    }

    static BitSet slots(List<RedisDataEndpointResolver.ClusterMaster> ranges, RedisEndpoint endpoint) {
        BitSet result = new BitSet(16384);
        for (RedisDataEndpointResolver.ClusterMaster range : ranges)
            if (range.endpoint().equals(endpoint))
                result.set(range.slotStart(), range.slotEnd() + 1);
        return result;
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null)
            return;
        try {
            closeable.close();
        } catch (Exception ignored) {
            // Best effort during topology refresh and shutdown.
        }
    }
}
