package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.runtime.TargetCommandSession.FencingException;
import io.github.susongyan.redisops.worker.runtime.TargetFaultProxy.Action;
import io.github.susongyan.redisops.worker.protocol.*;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReferenceArray;
import org.junit.jupiter.api.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * The router-level protocol of a Cluster target on three disposable masters (ADR-040): one fence
 * and cursor on the anchor, one pipeline per master between one read and one write there, and
 * the recovery of a lost node connection, a refused command and a moved slot. Only endpoint NAT
 * is adapted (the masters are listed in ascending slot-range order); a master can be put behind
 * a one-connection {@link TargetFaultProxy} for a single cut or hook.
 */
class ClusterBatchRecoveryRedisTest {
    private static final String CHANNEL = "fixture";
    private static final BitSet ALL = ClusterTargetRouter.allSlots();
    private List<RedisEndpoint> nodes;
    /** Where the router reaches each master (by slot-range order); a test may swap in a proxy. */
    private final AtomicReferenceArray<RedisEndpoint> routes = new AtomicReferenceArray<>(3);
    private WorkerRedisConnectionProfile profile;
    private RedisDataEndpointResolver resolver;
    private long taskId;
    private LeaseGuard guard;
    private TargetFence fence;
    private final List<String> events = new ArrayList<>();

    @BeforeEach
    void setup() throws Exception {
        String configured = System.getenv("SYNC_BATCH_TEST_CLUSTER_MASTERS");
        Assumptions.assumeTrue(configured != null);
        var seeds = List.of(configured.split(","));
        assertEquals(3, seeds.size());
        assertTrue(seeds.stream().allMatch(s -> s.startsWith("127.0.0.1:")));
        nodes = seeds.stream().map(RedisEndpoint::parse).toList();
        for (int i = 0; i < nodes.size(); i++)
            routes.set(i, nodes.get(i));
        profile = new WorkerRedisConnectionProfile(1, WorkerClusterMode.CLUSTER, seeds, null, null, "NONE", null);
        resolver = new RedisDataEndpointResolver(2000) {
            @Override
            public List<ClusterMaster> resolveClusterMasters(WorkerRedisConnectionProfile connection)
                    throws java.io.IOException {
                var discovered = super.resolveClusterMasters(connection).stream()
                        .sorted(Comparator.comparingInt(ClusterMaster::slotStart)).toList();
                assertEquals(3, discovered.size());
                var translated = new ArrayList<ClusterMaster>();
                for (int i = 0; i < discovered.size(); i++) {
                    var master = discovered.get(i);
                    translated.add(new ClusterMaster(routes.get(i), master.nodeId(), master.slotStart(),
                            master.slotEnd()));
                }
                return translated;
            }
        };
        taskId = UUID.randomUUID().getMostSignificantBits() & Long.MAX_VALUE;
        guard = new LeaseGuard(Duration.ZERO);
        guard.grant(Duration.ofMinutes(2));
        fence = new TargetFence("epoch", 1, "runtime", "worker", Instant.now());
    }

    @Test
    void batchAcrossThreeMastersKeepsOneFenceAndCursorOnTheAnchor() throws Exception {
        var masters = resolver.resolveClusterMasters(profile);
        var batch = masters.stream().map(m -> planned(m.slotStart(), "INCR", key(m.slotStart(), "counter"))).toList();
        try (var router = router()) {
            router.publishFences(ALL, fence, guard);
            router.initializeFullCheckpoint(ALL, checkpoint(0, 1), fence, guard);
            assertEquals(100, router.apply(batch, checkpoint(100, 1), fence, guard).appliedOffset());
            assertEquals(100, router.checkpoint().orElseThrow().appliedOffset());
        }
        assertTrue(events.isEmpty(), events.toString());
        for (int i = 0; i < nodes.size(); i++) {
            int slot = masters.get(i).slotStart();
            assertEquals("1", value(call(nodes.get(i), "GET", key(slot, "counter"))));
            // The anchor (lowest owned slot) carries the pair; the other masters carry nothing of it.
            assertEquals(i == 0 ? 1 : 0, integer(call(nodes.get(i), "EXISTS", fenceKey(slot))), "fence on master " + i);
            assertEquals(i == 0 ? 1 : 0, integer(call(nodes.get(i), "EXISTS", cursorKey(slot))),
                    "cursor on master " + i);
        }
    }

    @Test
    void lostNodeReplyResendsOnlyThatNode() throws Exception {
        var masters = resolver.resolveClusterMasters(profile);
        int first = masters.get(0).slotStart();
        int second = masters.get(1).slotStart();
        int third = masters.get(2).slotStart();
        String cutKey = key(second, "counter");
        // The cut master's command goes last, so nothing after it is pending when its reply is lost.
        var batch = List.of(planned(first, "INCR", key(first, "counter")),
                planned(third, "INCR", key(third, "counter")),
                planned(second, "INCR", cutKey));
        try (var router = router()) {
            router.publishFences(ALL, fence, guard);
            router.initializeFullCheckpoint(ALL, checkpoint(0, 1), fence, guard);
        }
        // Master 1 answers the INCR and the reply is dropped; the rebuilt router reaches the real node.
        try (var proxy = new TargetFaultProxy(nodes.get(1).port(), (ordinal, args) -> {
            if (!"INCR".equals(name(args)))
                return Action.FORWARD;
            routes.set(1, nodes.get(1));
            return Action.CUT_AFTER;
        })) {
            routes.set(1, RedisEndpoint.parse(proxy.endpoint()));
            try (var router = router()) {
                router.publishFences(ALL, fence, guard);
                assertEquals(100, router.apply(batch, checkpoint(100, 1), fence, guard).appliedOffset());
            }
        }
        assertEquals(List.of("TARGET_BATCH_RESENT commands=1 nodes=1 reason=connection"), events);
        assertEquals("1", value(call(nodes.get(0), "GET", key(first, "counter"))));
        assertEquals("1", value(call(nodes.get(2), "GET", key(third, "counter"))));
        // The accepted boundary of ADR-040 §4: the node whose reply was lost repeated once.
        assertEquals("2", value(call(nodes.get(1), "GET", cutKey)));
    }

    @Test
    void parallelSetsWaitForBothMastersAndResendOnlyTheLostReply() throws Exception {
        var masters = resolver.resolveClusterMasters(profile);
        // Keep the anchor on master 0. The other two proxies each see a business connection only.
        int second = masters.get(1).slotStart();
        int third = masters.get(2).slotStart();
        String cutKey = key(second, "cut");
        String otherKey = key(third, "other");
        var batch = List.of(planned(second, "SET", cutKey, "a"), planned(third, "SET", otherKey, "b"));
        var inFlight = new CyclicBarrier(2);
        var retries = new AtomicInteger();
        // Neither proxy forwards a SET until both have seen one. Serial dispatch cannot pass the barrier.
        try (var cut = new TargetFaultProxy(nodes.get(1).port(), (ordinal, args) -> {
            assertEquals("SET", name(args));
            inFlight.await(5, TimeUnit.SECONDS);
            return Action.CUT_AFTER;
        }); var other = new TargetFaultProxy(nodes.get(2).port(), (ordinal, args) -> {
            assertEquals("SET", name(args));
            inFlight.await(5, TimeUnit.SECONDS);
            return Action.FORWARD;
        }); var retry = new TargetFaultProxy(nodes.get(1).port(), (ordinal, args) -> {
            assertEquals("SET", name(args));
            assertEquals("a", value(call(nodes.get(1), "GET", cutKey)));
            retries.incrementAndGet();
            return Action.FORWARD;
        }); var confirmed = new TargetFaultProxy(nodes.get(2).port(), (ordinal, args) -> {
            assertNotEquals("SET", name(args), "a confirmed master must not receive the retry");
            return Action.FORWARD;
        })) {
            routes.set(1, RedisEndpoint.parse(cut.endpoint()));
            routes.set(2, RedisEndpoint.parse(other.endpoint()));
            try (var router = router()) {
                router.publishFences(ALL, fence, guard);
                router.initializeFullCheckpoint(ALL, checkpoint(0, 1), fence, guard);
                // The next topology lookup follows the cut. The successful master comes last in the batch.
                routes.set(1, RedisEndpoint.parse(retry.endpoint()));
                routes.set(2, RedisEndpoint.parse(confirmed.endpoint()));
                assertEquals(100, router.apply(batch, checkpoint(100, 1), fence, guard).appliedOffset());
                assertEquals(100, router.checkpoint().orElseThrow().appliedOffset());
            }
        }
        assertEquals(1, retries.get());
        assertEquals(List.of("TARGET_BATCH_RESENT commands=1 nodes=1 reason=connection"), events);
        assertEquals("a", value(call(nodes.get(1), "GET", cutKey)));
        assertEquals("b", value(call(nodes.get(2), "GET", otherKey)));
    }

    @Test
    void parallelSetRefusalKeepsTheCursorAndReportsTheBatchIndexAndPartialWrite() throws Exception {
        var masters = resolver.resolveClusterMasters(profile);
        int first = masters.get(0).slotStart();
        int second = masters.get(1).slotStart();
        int third = masters.get(2).slotStart();
        String invalidKey = key(second, "invalid");
        // PX 0 is a permanent Redis error at node-local index 0, global index 1.
        var batch = List.of(planned(first, "SET", key(first, "before"), "a"),
                planned(second, "SET", invalidKey, "b", "PX", "0"),
                planned(third, "SET", key(third, "after"), "c"));
        try (var router = router()) {
            router.publishFences(ALL, fence, guard);
            router.initializeFullCheckpoint(ALL, checkpoint(0, 1), fence, guard);
            var blocked = assertThrows(SyncBlockedException.class,
                    () -> router.apply(batch, checkpoint(100, 1), fence, guard));
            assertEquals("BLOCKED_TARGET_COMMAND_REJECTED", blocked.reason());
            assertTrue(blocked.getMessage().contains("SET at index 1 (ERR, after other commands took effect"));
            assertEquals(0, router.checkpoint().orElseThrow().appliedOffset());
        }
        assertEquals(1, events.size());
        assertTrue(events.get(0).startsWith("TARGET_COMMAND_REJECTED key=" + invalidKey
                + " command=SET error=ERR index=1 rejected=1 node=" + nodes.get(1).host() + ":" + nodes.get(1).port()));
        assertEquals("a", value(call(nodes.get(0), "GET", key(first, "before"))));
        assertEquals(RespValue.NullValue.INSTANCE, call(nodes.get(1), "GET", invalidKey));
        assertEquals("c", value(call(nodes.get(2), "GET", key(third, "after"))));
    }

    @Test
    void mixedBatchRetryStaysSerialWhenOnlySetsRemain() throws Exception {
        var masters = resolver.resolveClusterMasters(profile);
        int first = masters.get(0).slotStart();
        int second = masters.get(1).slotStart();
        int third = masters.get(2).slotStart();
        String counter = key(first, "counter");
        String invalidKey = key(second, "invalid");
        String unsentKey = key(third, "unsent");
        var batch = List.of(planned(first, "INCR", counter),
                planned(second, "SET", invalidKey, "b", "PX", "0"),
                planned(third, "SET", unsentKey, "c"));
        // The INCR is confirmed before the cut. On retry the first remaining SET is refused,
        // and the original mixed batch must still stop before the next master.
        try (var proxy = new TargetFaultProxy(nodes.get(1).port(), (ordinal, args) -> {
            assertEquals("SET", name(args));
            routes.set(1, nodes.get(1));
            return Action.CUT_BEFORE;
        })) {
            routes.set(1, RedisEndpoint.parse(proxy.endpoint()));
            try (var router = router()) {
                router.publishFences(ALL, fence, guard);
                router.initializeFullCheckpoint(ALL, checkpoint(0, 1), fence, guard);
                var blocked = assertThrows(SyncBlockedException.class,
                        () -> router.apply(batch, checkpoint(100, 1), fence, guard));
                assertEquals("BLOCKED_TARGET_COMMAND_REJECTED", blocked.reason());
                assertEquals(0, router.checkpoint().orElseThrow().appliedOffset());
            }
        }
        assertEquals(2, events.size());
        assertEquals("TARGET_BATCH_RESENT commands=2 nodes=2 reason=connection", events.get(0));
        assertTrue(events.get(1).startsWith("TARGET_COMMAND_REJECTED key=" + invalidKey
                + " command=SET error=ERR index=1 rejected=1"));
        assertEquals("1", value(call(nodes.get(0), "GET", counter)));
        assertEquals(RespValue.NullValue.INSTANCE, call(nodes.get(2), "GET", unsentKey));
    }

    @Test
    void refusedCommandOnOneMasterNamesTheNodeAndKeepsTheCursor() throws Exception {
        var masters = resolver.resolveClusterMasters(profile);
        int first = masters.get(0).slotStart();
        int second = masters.get(1).slotStart();
        String invalidKey = key(second, "invalid");
        call(nodes.get(1), "SADD", invalidKey, "member");
        var batch = List.of(planned(first, "INCR", key(first, "counter")),
                planned(second, "INCR", key(second, "counter")), planned(second, "INCR", invalidKey));
        try (var router = router()) {
            router.publishFences(ALL, fence, guard);
            router.initializeFullCheckpoint(ALL, checkpoint(0, 1), fence, guard);
            var blocked = assertThrows(SyncBlockedException.class,
                    () -> router.apply(batch, checkpoint(100, 1), fence, guard));
            assertEquals("BLOCKED_TARGET_COMMAND_REJECTED", blocked.reason());
            assertFalse(blocked.getMessage().contains(invalidKey), blocked.getMessage());
            assertEquals(0, router.checkpoint().orElseThrow().appliedOffset());
        }
        assertEquals(List.of("TARGET_COMMAND_REJECTED key=" + invalidKey + " command=INCR error=WRONGTYPE"
                + " index=2 rejected=1"
                + " node=" + nodes.get(1).host() + ":" + nodes.get(1).port()), events);
        // Both pipelines before the refusal landed; the refused node's other command did too.
        assertEquals("1", value(call(nodes.get(0), "GET", key(first, "counter"))));
        assertEquals("1", value(call(nodes.get(1), "GET", key(second, "counter"))));
        // The operator removes the cause and resumes: the batch replays from the cursor, so the
        // commands that had landed repeat once.
        call(nodes.get(1), "DEL", invalidKey);
        events.clear();
        try (var router = router()) {
            router.publishFences(ALL, fence, guard);
            assertEquals(100, router.apply(batch, checkpoint(100, 1), fence, guard).appliedOffset());
        }
        assertTrue(events.isEmpty(), events.toString());
        assertEquals("2", value(call(nodes.get(0), "GET", key(first, "counter"))));
        assertEquals("2", value(call(nodes.get(1), "GET", key(second, "counter"))));
        assertEquals("1", value(call(nodes.get(1), "GET", invalidKey)));
    }

    @Test
    void refusedCommandIsPartialOnlyBesideCommandsThatTookEffect() throws Exception {
        var masters = resolver.resolveClusterMasters(profile);
        int first = masters.get(0).slotStart();
        int second = masters.get(1).slotStart();
        String firstInvalid = key(first, "invalid");
        String firstOther = key(first, "other");
        String firstCounter = key(first, "counter");
        String secondInvalid = key(second, "invalid");
        String secondCounter = key(second, "counter");
        String firstNode = nodes.get(0).host() + ":" + nodes.get(0).port();
        String secondNode = nodes.get(1).host() + ":" + nodes.get(1).port();
        call(nodes.get(0), "SADD", firstInvalid, "member");
        call(nodes.get(0), "SADD", firstOther, "member");
        call(nodes.get(1), "SADD", secondInvalid, "member");
        String refused = "the target kept refusing a command of the batch: target rejected INCR at index ";
        // Every command of the first node refused, and the second node's never sent: a batch of
        // three in which nothing took effect.
        try (var router = router()) {
            router.publishFences(ALL, fence, guard);
            router.initializeFullCheckpoint(ALL, checkpoint(0, 1), fence, guard);
            var blocked = assertThrows(SyncBlockedException.class,
                    () -> router.apply(List.of(planned(first, "INCR", firstInvalid),
                            planned(first, "INCR", firstOther), planned(second, "INCR", secondCounter)),
                            checkpoint(100, 1), fence, guard));
            assertEquals("BLOCKED_TARGET_COMMAND_REJECTED", blocked.reason());
            assertEquals(refused + "0 (WRONGTYPE, nothing applied, node " + firstNode + ")",
                    blocked.getMessage());
        }
        assertEquals(List.of("TARGET_COMMAND_REJECTED key=" + firstInvalid + " command=INCR error=WRONGTYPE"
                + " index=0 rejected=2 node=" + firstNode), events);
        assertEquals(RespValue.NullValue.INSTANCE, call(nodes.get(1), "GET", secondCounter));
        // Two commands on two nodes, the first refused: the second node's command is never sent.
        events.clear();
        try (var router = router()) {
            router.publishFences(ALL, fence, guard);
            var blocked = assertThrows(SyncBlockedException.class,
                    () -> router.apply(List.of(planned(first, "INCR", firstInvalid),
                            planned(second, "INCR", secondCounter)), checkpoint(100, 1), fence, guard));
            assertEquals(refused + "0 (WRONGTYPE, nothing applied, node " + firstNode + ")",
                    blocked.getMessage());
        }
        assertEquals(RespValue.NullValue.INSTANCE, call(nodes.get(1), "GET", secondCounter));
        // The first node's command went through before the second node refused.
        events.clear();
        try (var router = router()) {
            router.publishFences(ALL, fence, guard);
            var blocked = assertThrows(SyncBlockedException.class,
                    () -> router.apply(List.of(planned(first, "INCR", firstCounter),
                            planned(second, "INCR", secondInvalid)), checkpoint(100, 1), fence, guard));
            assertEquals(refused + "1 (WRONGTYPE, after other commands took effect, node " + secondNode + ")",
                    blocked.getMessage());
        }
        assertEquals(List.of("TARGET_COMMAND_REJECTED key=" + secondInvalid + " command=INCR error=WRONGTYPE"
                + " index=1 rejected=1 node=" + secondNode), events);
        assertEquals("1", value(call(nodes.get(0), "GET", firstCounter)));
    }

    @Test
    void transientRefusalResendsOnceAndOnlyTheRefusedNode() throws Exception {
        var masters = resolver.resolveClusterMasters(profile);
        int first = masters.get(0).slotStart();
        int third = masters.get(2).slotStart();
        String thirdKey = key(third, "counter");
        // The first topology answer maps the third master's range onto the second master, so its
        // command is answered with MOVED; the refresh that follows maps it right.
        AtomicInteger resolutions = new AtomicInteger();
        RedisDataEndpointResolver staleOnce = new RedisDataEndpointResolver(2000) {
            @Override
            public List<ClusterMaster> resolveClusterMasters(WorkerRedisConnectionProfile connection)
                    throws java.io.IOException {
                boolean stale = resolutions.getAndIncrement() == 0;
                RedisEndpoint real = routes.get(2);
                if (stale)
                    routes.set(2, routes.get(1));
                try {
                    return resolver.resolveClusterMasters(connection);
                } finally {
                    routes.set(2, real);
                }
            }
        };
        var batch = List.of(planned(first, "INCR", key(first, "counter")), planned(third, "INCR", thirdKey));
        try (var router = new ClusterTargetRouter(profile, staleOnce, taskId, CHANNEL, Duration.ofSeconds(2),
                Duration.ofSeconds(10), events::add)) {
            router.publishFences(ALL, fence, guard);
            assertEquals(100, router.apply(batch, checkpoint(100, 1), fence, guard).appliedOffset());
            assertEquals(100, router.checkpoint().orElseThrow().appliedOffset());
        }
        assertEquals(List.of("TARGET_COMMAND_REJECTED key=" + thirdKey + " command=INCR error=MOVED"
                + " index=1 rejected=1"
                + " node=" + nodes.get(1).host() + ":" + nodes.get(1).port(),
                "TARGET_BATCH_RESENT commands=1 nodes=1 reason=transient"), events);
        assertEquals("1", value(call(nodes.get(0), "GET", key(first, "counter"))));
        assertEquals("1", value(call(nodes.get(2), "GET", thirdKey)));
    }

    @Test
    void confirmedBatchIsDeduplicatedAfterTakeover() throws Exception {
        var masters = resolver.resolveClusterMasters(profile);
        var batch = masters.stream().map(m -> planned(m.slotStart(), "INCR", key(m.slotStart(), "counter"))).toList();
        try (var router = router()) {
            router.publishFences(ALL, fence, guard);
            router.apply(batch, checkpoint(100, 1), fence, guard);
            assertEquals(100, router.checkpoint().orElseThrow().appliedOffset());
        }
        var newer = new TargetFence("epoch", 2, "replacement", "worker", Instant.now());
        try (var restarted = router()) {
            // The cursor comes back inside the publication window: recovery starts from it.
            assertEquals(100, restarted.publishFences(ALL, newer, guard).checkpoint().orElseThrow().appliedOffset());
            restarted.apply(batch, checkpoint(100, 2), newer, guard);
            assertEquals(100, restarted.checkpoint().orElseThrow().appliedOffset());
            assertEquals(2, restarted.checkpoint().orElseThrow().generation());
        }
        for (var master : masters)
            assertEquals("1", value(call(master.endpoint(), "GET", key(master.slotStart(), "counter"))));
    }

    @Test
    void takeoverBetweenAnchorReadAndNodePipelinesLosesTheCursorWrite() throws Exception {
        var masters = resolver.resolveClusterMasters(profile);
        int first = masters.get(0).slotStart();
        int second = masters.get(1).slotStart();
        var newer = new TargetFence("epoch", 2, "replacement", "worker", Instant.now());
        var batch = List.of(planned(first, "INCR", key(first, "counter")),
                planned(second, "INCR", key(second, "counter")));
        // The node pipelines are not under the anchor's WATCH (CROSSSLOT): a takeover that lands
        // between the read and the pipelines is caught by the cursor write, which aborts (§7).
        try (var takeover = router();
                var proxy = new TargetFaultProxy(nodes.get(1).port(), (ordinal, args) -> {
                    if ("INCR".equals(name(args)))
                        takeover.publishFences(ALL, newer, guard);
                    return Action.FORWARD;
                })) {
            routes.set(1, RedisEndpoint.parse(proxy.endpoint()));
            try (var router = router()) {
                router.publishFences(ALL, fence, guard);
                assertThrows(FencingException.class, () -> router.apply(batch, checkpoint(100, 1), fence, guard));
                assertTrue(router.checkpoint().isEmpty());
            }
        }
        assertEquals("1", value(call(nodes.get(0), "GET", key(first, "counter"))));
        assertEquals("1", value(call(nodes.get(1), "GET", key(second, "counter"))));
        try (var verify = router()) {
            verify.publishFences(ALL, newer, guard);
            assertTrue(verify.checkpoint().isEmpty());
        }
    }

    @Test
    void crashMidBatchReplaysFromTheCursorOnceAfterTakeover() throws Exception {
        var masters = resolver.resolveClusterMasters(profile);
        int first = masters.get(0).slotStart();
        int second = masters.get(1).slotStart();
        int third = masters.get(2).slotStart();
        var newer = new TargetFence("epoch", 2, "replacement", "worker", Instant.now());
        var batch = List.of(planned(first, "INCR", key(first, "counter")),
                planned(second, "INCR", key(second, "counter")), planned(third, "INCR", key(third, "counter")));
        // The old runtime has read master 0 back and master 1 has executed its INCR when the new
        // owner takes over and master 1's reply is lost: the rebuilt old runtime finds a fence that
        // is not its own and stops without resending (the crash case of ADR-040 §4).
        try (var stale = router();
                var proxy = new TargetFaultProxy(nodes.get(1).port(), (ordinal, args) -> {
                    if (!"INCR".equals(name(args)))
                        return Action.FORWARD;
                    routes.set(1, nodes.get(1));
                    stale.publishFences(ALL, newer, guard);
                    return Action.CUT_AFTER;
                })) {
            routes.set(1, RedisEndpoint.parse(proxy.endpoint()));
            try (var router = router()) {
                router.publishFences(ALL, fence, guard);
                router.initializeFullCheckpoint(ALL, checkpoint(0, 1), fence, guard);
                assertThrows(FencingException.class, () -> router.apply(batch, checkpoint(100, 1), fence, guard));
            }
        }
        assertTrue(events.isEmpty(), events.toString());
        assertEquals("1", value(call(nodes.get(0), "GET", key(first, "counter"))));
        assertEquals("1", value(call(nodes.get(1), "GET", key(second, "counter"))));
        assertEquals(RespValue.NullValue.INSTANCE, call(nodes.get(2), "GET", key(third, "counter")));
        // The cursor never moved: the new owner replays the whole batch, so the two nodes that had
        // landed repeat exactly once and the third one lands once.
        try (var owner = router()) {
            assertEquals(0, owner.publishFences(ALL, newer, guard).checkpoint().orElseThrow().appliedOffset());
            assertEquals(100, owner.apply(batch, checkpoint(100, 2), newer, guard).appliedOffset());
        }
        assertTrue(events.isEmpty(), events.toString());
        assertEquals("2", value(call(nodes.get(0), "GET", key(first, "counter"))));
        assertEquals("2", value(call(nodes.get(1), "GET", key(second, "counter"))));
        assertEquals("1", value(call(nodes.get(2), "GET", key(third, "counter"))));
    }

    @Test
    void takeoverFromTheV2LayoutReadsTheAnchorCursorAndIgnoresTheSlotKeys() throws Exception {
        var masters = resolver.resolveClusterMasters(profile);
        int first = masters.get(0).slotStart();
        int second = masters.get(1).slotStart();
        // What protocol v2 left: a pending marker and a fence on every slot it touched, and the
        // cursor it wrote at the anchor after each batch (same record format as today).
        TargetFence old = new TargetFence("epoch", 1, "old-runtime", "worker", Instant.now());
        call(nodes.get(0), "SET", fenceKey(first), text(old.encode()));
        call(nodes.get(1), "SET", fenceKey(second), text(old.encode()));
        call(nodes.get(0), "SET", legacyCheckpointKey(first), "pending-batch-v2:" + taskId + ":AAAA:BBBB");
        call(nodes.get(1), "SET", legacyCheckpointKey(second), "pending-batch-v2:" + taskId + "CCCC:DDDD");
        call(nodes.get(0), "SET", cursorKey(first), text(checkpoint(50, 1).encode()));
        var batch = List.of(planned(first, "INCR", key(first, "counter")),
                planned(second, "INCR", key(second, "counter")));
        var newer = new TargetFence("epoch", 2, "replacement", "worker", Instant.now());
        try (var router = router()) {
            var publication = router.publishFences(ALL, newer, guard);
            // The anchor cursor is the entry point; the slot keys are neither read nor removed.
            assertEquals(50, publication.checkpoint().orElseThrow().appliedOffset());
            assertEquals(100, router.apply(batch, checkpoint(100, 2), newer, guard).appliedOffset());
        }
        assertTrue(events.isEmpty(), events.toString());
        assertEquals(text(newer.encode()), value(call(nodes.get(0), "GET", fenceKey(first))));
        assertEquals(text(old.encode()), value(call(nodes.get(1), "GET", fenceKey(second))));
        assertEquals("pending-batch-v2:" + taskId + ":AAAA:BBBB",
                value(call(nodes.get(0), "GET", legacyCheckpointKey(first))));
        assertEquals("1", value(call(nodes.get(0), "GET", key(first, "counter"))));
        assertEquals("1", value(call(nodes.get(1), "GET", key(second, "counter"))));
    }

    /** Protocol v2 wrote its checkpoint (and the pending marker) under this name on every slot. */
    private String legacyCheckpointKey(int slot) {
        return "__redis_ops_sync_ckpt__:{" + ClusterSlotKeyspace.tag(slot) + "}:" + taskId + ":" + CHANNEL;
    }

    private ClusterTargetRouter router() throws Exception {
        return new ClusterTargetRouter(profile, resolver, taskId, CHANNEL, Duration.ofSeconds(2),
                Duration.ofSeconds(10),
                events::add);
    }
    private TargetCheckpoint checkpoint(long offset, long generation) {
        return new TargetCheckpoint("epoch", generation, "repl", offset, 0, Instant.now());
    }
    private String key(int slot, String suffix) {
        return "batch-recovery:{" + ClusterSlotKeyspace.tag(slot) + "}:" + taskId + ":" + suffix;
    }
    private String fenceKey(int slot) {
        return new String(ClusterSlotKeyspace.fence(taskId, CHANNEL, slot), StandardCharsets.US_ASCII);
    }
    private String cursorKey(int slot) {
        return new String(ClusterSlotKeyspace.cursor(taskId, CHANNEL, slot), StandardCharsets.US_ASCII);
    }
    private CommandPlan.PlannedCommand planned(int slot, String... args) {
        return new CommandPlan.PlannedCommand(slot,
                Arrays.stream(args).map(s -> s.getBytes(StandardCharsets.UTF_8)).toList());
    }
    /** Both records are plain ASCII, so the raw-connection helper can set them as strings. */
    private static String text(byte[] record) {
        return new String(record, StandardCharsets.US_ASCII);
    }
    private static String name(byte[][] args) {
        return new String(args[0], StandardCharsets.US_ASCII);
    }
    private RespValue call(RedisEndpoint endpoint, String... args) throws Exception {
        try (var socket = new Socket(endpoint.host(), endpoint.port())) {
            socket.setSoTimeout(3000);
            var codec = new RespCodec(socket.getInputStream(), socket.getOutputStream());
            codec.writeCommand(args);
            return codec.read();
        }
    }
    private static String value(RespValue response) {
        return new String(((RespValue.Bulk) response).value(), StandardCharsets.UTF_8);
    }
    private static long integer(RespValue response) {
        return ((RespValue.IntegerValue) response).value();
    }
}
