package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.*;
import io.github.susongyan.redisops.worker.runtime.TargetCommandSession.FencingException;
import java.io.IOException;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;
import java.util.stream.Collectors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;
import org.junit.jupiter.api.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Opt-in: requires a disposable standalone Redis ({@code SYNC_BATCH_TEST_REDIS}). Uses unique
 * keys; never FLUSHes any database. Covers the two-key protocol of ADR-040 at the session level
 * and the bounded recovery of {@link TargetBatchApplier}; the connection cuts go through
 * {@link TargetFaultProxy}, which serves one connection, so a rebuilt session goes to the real
 * endpoint (or a second proxy) instead.
 */
class TargetBatchRedisTest {
    @Test
    void firstBatchMatchesNativeRedisEffects() throws Exception {
        assumeMultiKeyVersion();
        record Case(String[] command, List<String[]> setup) {
        }
        List<String[]> strings = List.of(new String[]{"SET", "@a", "ab"}, new String[]{"SET", "@b", "cd"});
        List<String[]> sets = List.of(new String[]{"SADD", "@a", "1", "2"}, new String[]{"SADD", "@b", "2", "3"});
        List<String[]> lists = List.of(new String[]{"RPUSH", "@a", "1", "2"}, new String[]{"RPUSH", "@b", "3"});
        List<String[]> zsets = List.of(new String[]{"ZADD", "@a", "1", "x", "2", "y"},
                new String[]{"ZADD", "@b", "3", "y", "4", "z"});
        var cases = List.of(
                new Case(new String[]{"MSETNX", "@a", "1", "@b", "2"}, List.of()),
                new Case(new String[]{"RENAME", "@a", "@b"}, strings),
                new Case(new String[]{"RENAMENX", "@a", "@out"}, strings),
                new Case(new String[]{"SMOVE", "@a", "@b", "1"}, sets),
                new Case(new String[]{"LMOVE", "@a", "@b", "RIGHT", "LEFT"}, lists),
                new Case(new String[]{"RPOPLPUSH", "@a", "@b"}, lists),
                new Case(new String[]{"COPY", "@a", "@out", "DB", "0", "REPLACE"}, strings),
                new Case(new String[]{"BITOP", "XOR", "@out", "@a", "@b"}, strings),
                new Case(new String[]{"SUNIONSTORE", "@out", "@a", "@b"}, sets),
                new Case(new String[]{"SINTERSTORE", "@out", "@a", "@b"}, sets),
                new Case(new String[]{"SDIFFSTORE", "@out", "@a", "@b"}, sets),
                new Case(new String[]{"ZUNIONSTORE", "@out", "2", "@a", "@b", "WEIGHTS", "2", "3", "AGGREGATE", "MAX"},
                        zsets),
                new Case(new String[]{"ZINTERSTORE", "@out", "2", "@a", "@b"}, zsets),
                new Case(new String[]{"ZDIFFSTORE", "@out", "2", "@a", "@b"}, zsets),
                new Case(new String[]{"PFMERGE", "@out", "@a", "@b"},
                        List.of(new String[]{"PFADD", "@a", "1", "2"}, new String[]{"PFADD", "@b", "2", "3"})));
        var policy = new io.github.susongyan.redisops.sync.contract.SyncCommandPolicy(false, true, Set.of(), "v2");
        boolean cluster = endpointVariable().equals("SYNC_BATCH_TEST_CLUSTER_SLOT0");
        var planner = new CommandPlanner(new KeyFilter(List.of(), List.of()), cluster, null, policy);
        try (var target = session()) {
            target.requireMultiKeyVersion(policy);
            target.publishFence(fence, guard);
            int offset = 0;
            for (var fixture : cases) {
                String caseId = fixture.command()[0];
                for (String[] setup : fixture.setup()) {
                    assertFalse(call(fixtureArgs(setup, caseId + ":native")).getClass().equals(RespValue.Error.class));
                    assertFalse(call(fixtureArgs(setup, caseId + ":planned")).getClass().equals(RespValue.Error.class));
                }
                assertFalse(call(fixtureArgs(fixture.command(), caseId + ":native")) instanceof RespValue.Error,
                        caseId);
                var args = fixtureArgs(fixture.command(), caseId + ":planned");
                var plan = planner.plan(new ReplicationCommand(args[0], Arrays.stream(args)
                        .map(s -> s.getBytes(StandardCharsets.UTF_8)).toList(), offset, ++offset));
                assertEquals(CommandPlan.Disposition.APPLY, plan.disposition(), caseId);
                target.apply(plan.commands(), new TargetCheckpoint("epoch", 1, "repl", offset, 0, Instant.now()), fence,
                        guard);
                for (String suffix : List.of("a", "b", "out")) {
                    var expected = call("DUMP", key(caseId + ":native:" + suffix));
                    var actual = call("DUMP", key(caseId + ":planned:" + suffix));
                    if (expected == RespValue.NullValue.INSTANCE)
                        assertEquals(expected, actual, caseId);
                    else
                        assertArrayEquals(((RespValue.Bulk) expected).value(), ((RespValue.Bulk) actual).value(),
                                caseId);
                }
            }
        }
    }
    private String[] fixtureArgs(String[] args, String prefix) {
        return Arrays.stream(args).map(arg -> arg.startsWith("@") ? key(prefix + ":" + arg.substring(1)) : arg)
                .toArray(String[]::new);
    }
    @Test
    void keyParserMatchesRedisCommandGetKeysForFirstBatch() throws Exception {
        assumeMultiKeyVersion();
        List<List<String>> commands = List.of(
                List.of("DEL", "a", "b"), List.of("UNLINK", "a", "b"),
                List.of("MSET", "a", "1", "b", "2"), List.of("MSETNX", "a", "1", "b", "2"),
                List.of("RENAME", "a", "b"), List.of("RENAMENX", "a", "b"),
                List.of("SMOVE", "a", "b", "member"), List.of("LMOVE", "a", "b", "RIGHT", "LEFT"),
                List.of("RPOPLPUSH", "a", "b"), List.of("COPY", "a", "b", "DB", "0", "REPLACE"),
                List.of("BITOP", "AND", "out", "a", "b"), List.of("BITOP", "NOT", "out", "a"),
                List.of("SUNIONSTORE", "out", "a", "b"), List.of("SINTERSTORE", "out", "a", "b"),
                List.of("SDIFFSTORE", "out", "a", "b"), List.of("PFMERGE", "out", "a", "b"),
                List.of("ZUNIONSTORE", "out", "2", "a", "b", "WEIGHTS", "2", "3", "AGGREGATE", "MAX"),
                List.of("ZINTERSTORE", "out", "2", "a", "b", "AGGREGATE", "MIN", "WEIGHTS", "-1", "2"),
                List.of("ZDIFFSTORE", "out", "2", "a", "b"), List.of("XGROUP", "CREATE", "a", "group", "0"));
        for (var args : commands) {
            var query = new ArrayList<>(List.of("COMMAND", "GETKEYS"));
            query.addAll(args);
            var actual = (RespValue.Array) call(query.toArray(String[]::new));
            var encoded = args.stream().map(s -> s.getBytes(StandardCharsets.UTF_8)).toList();
            var parsed = CommandKeySemantics.describe(args.get(0), encoded).orElseThrow();
            assertEquals(parsed.keys().size(), actual.values().size(), args.get(0));
            // Redis 6.2's movable-key callbacks and 7.x key specs can order results differently.
            var expectedKeys = parsed.keys().stream().map(k -> HexFormat.of().formatHex(encoded.get(k.index())))
                    .sorted().toList();
            var actualKeys = actual.values().stream().map(v -> HexFormat.of().formatHex(((RespValue.Bulk) v).value()))
                    .sorted().toList();
            assertEquals(expectedKeys, actualKeys, args.get(0));
        }
    }

    @Test
    void destructiveCommandCannotEraseRecoveryState() throws Exception {
        try (var session = session()) {
            session.publishFence(fence, guard);
            var error = assertThrows(SyncBlockedException.class,
                    () -> session.apply(List.of(planned("FLUSHDB")), next(), fence, guard));
            assertEquals("BLOCKED_DESTRUCTIVE_BATCH_CONFIRMATION", error.reason());
            assertTrue(session.checkpoint().isEmpty());
        }
    }

    @Test
    void successAndConfirmedReplayApplyNonIdempotentCommandOnce() throws Exception {
        var next = next();
        try (var session = session()) {
            session.publishFence(fence, guard);
            session.apply(List.of(planned("INCR", key("counter"))), next, fence, guard);
            // A replay of the same batch (the cursor already reached its offset) sends nothing.
            session.apply(List.of(planned("INCR", key("counter"))), next, fence, guard);
            assertEquals(next().appliedOffset(), session.checkpoint().orElseThrow().appliedOffset());
        }
        assertEquals("1", counter());
    }

    @Test
    void queueTimeErrorAppliesNothingAndLeavesTheConnectionUsable() throws Exception {
        try (var session = session()) {
            session.publishFence(fence, guard);
            var rejected = assertThrows(TargetCommandRejectedException.class,
                    () -> session.applyMulti(List.of(planned("INCR", key("counter")), planned("INCR")), fence,
                            guard));
            assertEquals(1, rejected.index());
            assertEquals("", rejected.key());
            assertEquals("ERR", rejected.errorWord());
            assertEquals(TargetErrorClass.PERMANENT, rejected.errorClass());
            assertFalse(rejected.partial());
            assertEquals(RespValue.NullValue.INSTANCE, call("GET", key("counter")));
            assertTrue(session.checkpoint().isEmpty());
            // The transaction was discarded, not left open: the next batch runs normally.
            session.apply(List.of(planned("INCR", key("counter"))), next(), fence, guard);
            assertEquals(next().appliedOffset(), session.checkpoint().orElseThrow().appliedOffset());
        }
        assertEquals("1", counter());
    }

    @Test
    void execTimeErrorReportsIndexKeyAndClassAfterTheOtherCommandsTookEffect() throws Exception {
        call("SADD", key("wrongtype"), "member");
        try (var session = session()) {
            session.publishFence(fence, guard);
            var rejected = assertThrows(TargetCommandRejectedException.class,
                    () -> session.applyMulti(List.of(planned("INCR", key("counter")),
                            planned("INCR", key("wrongtype"))), fence, guard));
            assertEquals(1, rejected.index());
            assertEquals(key("wrongtype"), rejected.key());
            assertEquals("WRONGTYPE", rejected.errorWord());
            assertEquals(TargetErrorClass.PERMANENT, rejected.errorClass());
            assertTrue(rejected.partial());
            assertEquals(1, rejected.rejected());
            assertFalse(rejected.getMessage().contains("wrong kind"), rejected.getMessage());
        }
        assertEquals("1", counter());
    }

    @Test
    void aRefusedCommandIsPartialOnlyBesideCommandsThatTookEffect() throws Exception {
        call("SADD", key("wrongtype"), "member");
        call("SADD", key("other-wrongtype"), "member");
        try (var session = session()) {
            session.publishFence(fence, guard);
            // Alone in its batch: EXEC answered the error, nothing else ran.
            var alone = assertThrows(TargetCommandRejectedException.class,
                    () -> session.applyMulti(List.of(planned("INCR", key("wrongtype"))), fence, guard));
            assertEquals("target rejected INCR at index 0 (WRONGTYPE, nothing applied)", alone.getMessage());
            assertEquals(1, alone.rejected());
            assertFalse(alone.partial());
            // The whole batch refused: nothing took effect either, whatever the count.
            var allRefused = assertThrows(TargetCommandRejectedException.class,
                    () -> session.applyMulti(List.of(planned("INCR", key("wrongtype")),
                            planned("INCR", key("other-wrongtype"))), fence, guard));
            assertEquals("target rejected INCR at index 0 (WRONGTYPE, nothing applied)", allRefused.getMessage());
            assertEquals(2, allRefused.rejected());
            assertFalse(allRefused.partial());
            // Beside a command that went through.
            var besideApplied = assertThrows(TargetCommandRejectedException.class,
                    () -> session.applyMulti(List.of(planned("INCR", key("wrongtype")),
                            planned("INCR", key("counter"))), fence, guard));
            assertEquals("target rejected INCR at index 0 (WRONGTYPE, after other commands took effect)",
                    besideApplied.getMessage());
            assertEquals(1, besideApplied.rejected());
            assertTrue(besideApplied.partial());
            assertTrue(session.checkpoint().isEmpty());
        }
        assertEquals("1", counter());
    }

    @Test
    void takeoverBetweenReadAndBusinessExecAbortsTheStaleBatch() throws Exception {
        try (var direct = session(); var takeover = session()) {
            direct.publishFence(fence, guard);
            var newer = new TargetFence("epoch", 2, "new-runtime", "worker", Instant.now());
            try (var proxy = new TargetFaultProxy(port(), TargetFaultProxy.hookExec(1, () -> {
                takeover.publishFence(newer, guard);
            })); var stale = session(proxy.endpoint())) {
                // The fence changed inside the WATCH window: the business EXEC aborts.
                assertThrows(FencingException.class,
                        () -> stale.apply(List.of(planned("INCR", key("counter"))), next(), fence, guard));
            }
            assertEquals(RespValue.NullValue.INSTANCE, call("GET", key("counter")));
            assertTrue(direct.checkpoint().isEmpty());
            assertEquals(2, takeover.currentFence().orElseThrow().generation());
        }
    }

    @Test
    void takeoverBetweenBusinessExecAndCursorWriteRevokesTheStaleWriter() throws Exception {
        try (var direct = session(); var takeover = session()) {
            direct.publishFence(fence, guard);
            var newer = new TargetFence("epoch", 2, "new-runtime", "worker", Instant.now());
            try (var proxy = new TargetFaultProxy(port(), TargetFaultProxy.hookExec(2, () -> {
                takeover.publishFence(newer, guard);
            })); var stale = session(proxy.endpoint())) {
                assertThrows(FencingException.class,
                        () -> stale.apply(List.of(planned("INCR", key("counter"))), next(), fence, guard));
            }
            // ADR-040 §7: the business transaction landed before the new fence; the cursor did not.
            assertEquals("1", counter());
            assertTrue(direct.checkpoint().isEmpty());
            assertEquals(2, takeover.currentFence().orElseThrow().generation());
        }
    }

    @Test
    void lostBusinessReplyResendsTheBatchOnce() throws Exception {
        publishDirectFence();
        var events = new ArrayList<String>();
        try (var proxy = new TargetFaultProxy(port(), TargetFaultProxy.cutExec(1, false, () -> {
        }));
                var proxied = applierOver(proxy, events)) {
            var applied = proxied.apply(List.of(planned("INCR", key("counter"))), next());
            assertEquals(next().appliedOffset(), applied.appliedOffset());
        }
        // The accepted boundary of ADR-040 §4: one repeat of the batch that landed.
        assertEquals("2", counter());
        assertEquals(List.of("TARGET_BATCH_RESENT commands=1 reason=connection"), events);
        assertEquals(next().appliedOffset(), directCheckpoint().orElseThrow().appliedOffset());
    }

    @Test
    void cutBeforeBusinessExecResendsABatchThatNeverLanded() throws Exception {
        publishDirectFence();
        var events = new ArrayList<String>();
        try (var proxy = new TargetFaultProxy(port(), TargetFaultProxy.cutExec(1, true, () -> {
        }));
                var proxied = applierOver(proxy, events)) {
            proxied.apply(List.of(planned("INCR", key("counter"))), next());
        }
        assertEquals("1", counter());
        assertEquals(List.of("TARGET_BATCH_RESENT commands=1 reason=connection"), events);
        assertEquals(next().appliedOffset(), directCheckpoint().orElseThrow().appliedOffset());
    }

    @Test
    void lostCursorReplyContinuesWithoutResend() throws Exception {
        publishDirectFence();
        var events = new ArrayList<String>();
        try (var proxy = new TargetFaultProxy(port(), TargetFaultProxy.cutExec(2, false, () -> {
        }));
                var proxied = applierOver(proxy, events)) {
            proxied.apply(List.of(planned("INCR", key("counter"))), next());
        }
        assertEquals("1", counter());
        assertTrue(events.isEmpty());
        assertEquals(next().appliedOffset(), directCheckpoint().orElseThrow().appliedOffset());
    }

    @Test
    void cutBeforeCursorWriteOnlyRewritesTheCursor() throws Exception {
        publishDirectFence();
        var events = new ArrayList<String>();
        try (var proxy = new TargetFaultProxy(port(), TargetFaultProxy.cutExec(2, true, () -> {
        }));
                var proxied = applierOver(proxy, events)) {
            proxied.apply(List.of(planned("INCR", key("counter"))), next());
        }
        assertEquals("1", counter());
        assertTrue(events.isEmpty());
        assertEquals(next().appliedOffset(), directCheckpoint().orElseThrow().appliedOffset());
    }

    @Test
    void secondLossBlocksAsUnreachableAndKeepsTheKeys() throws Exception {
        publishDirectFence();
        var events = new ArrayList<String>();
        try (var first = new TargetFaultProxy(port(), TargetFaultProxy.cutExec(1, false, () -> {
        }));
                var second = new TargetFaultProxy(port(), TargetFaultProxy.cutExec(1, false, () -> {
                }));
                // The resend goes through a second proxy whose EXEC reply is dropped as well.
                var proxied = applierOver(first.endpoint(), events,
                        rebuild -> rebuild == 0 ? second.endpoint() : endpoint)) {
            var blocked = assertThrows(SyncBlockedException.class,
                    () -> proxied.apply(List.of(planned("INCR", key("counter"))), next()));
            assertEquals("BLOCKED_TARGET_UNREACHABLE", blocked.reason());
        }
        // The business transaction landed twice; the cursor never moved, so recovery replays it once more.
        assertEquals("2", counter());
        assertEquals(List.of("TARGET_BATCH_RESENT commands=1 reason=connection"), events);
        assertTrue(directCheckpoint().isEmpty());
        try (var verify = session()) {
            assertEquals(1, verify.currentFence().orElseThrow().generation());
        }
    }

    @Test
    void heartbeatIsAPlainSetAndARelativeExpireThatNoSourceHasToRewriteForAnOlderTarget() throws Exception {
        // ADR-040 §6: the heartbeat reaches the source's replication stream and is applied to the
        // target as it is. SET … PX is rewritten by a 7.x source into SET … PXAT, which a target
        // before 6.2 refuses (every task blocked right after its full sync); PEXPIRE becomes a
        // PEXPIREAT of the source's own clock instead, and the relative TTL survives clock skew.
        String heartbeat = heartbeatKey();
        List<String> writes = Collections.synchronizedList(new ArrayList<>());
        long timestamp = System.currentTimeMillis();
        try (var proxy = new TargetFaultProxy(port(), (ordinal, args) -> {
            writes.add(Arrays.stream(args).map(arg -> new String(arg, StandardCharsets.UTF_8))
                    .collect(Collectors.joining(" ")));
            return TargetFaultProxy.Action.FORWARD;
        })) {
            try (var session = session(proxy.endpoint())) {
                session.writeHeartbeat(timestamp);
            }
        }
        assertTrue(writes.contains("SET " + heartbeat + " " + timestamp), writes.toString());
        assertTrue(writes.contains("PEXPIRE " + heartbeat + " 60000"), writes.toString());
        assertTrue(writes.stream().noneMatch(write -> write.contains(" PX")), writes.toString());
        assertEquals(String.valueOf(timestamp),
                new String(((RespValue.Bulk) call("GET", heartbeat)).value(), StandardCharsets.UTF_8));
        long ttl = ((RespValue.IntegerValue) call("PTTL", heartbeat)).value();
        assertTrue(ttl > 0 && ttl <= 60_000, "ttl=" + ttl);
        call("DEL", heartbeat);
    }

    @Test
    void permanentRejectionBlocksTheTaskAndTheEventNamesTheKey() throws Exception {
        call("SADD", key("wrongtype"), "member");
        publishDirectFence();
        var events = new ArrayList<String>();
        var batch = List.of(planned("INCR", key("counter")), planned("INCR", key("wrongtype")));
        try (var session = session()) {
            var applier = over(session, events);
            var blocked = assertThrows(SyncBlockedException.class,
                    () -> applier.apply(batchOf(session, batch), next(), fence, guard));
            assertEquals("BLOCKED_TARGET_COMMAND_REJECTED", blocked.reason());
            assertFalse(blocked.getMessage().contains(key("wrongtype")));
            assertFalse(blocked.getMessage().contains("wrong kind"), blocked.getMessage());
        }
        assertEquals(List.of("TARGET_COMMAND_REJECTED key=" + key("wrongtype") + " command=INCR"
                + " error=WRONGTYPE index=1 rejected=1"), events);
        // The other command executed; the cursor did not move.
        assertEquals("1", counter());
        assertTrue(directCheckpoint().isEmpty());
        // The operator removes the cause and resumes: the batch replays from the cursor, so the
        // command that had landed repeats once.
        call("DEL", key("wrongtype"));
        try (var session = session()) {
            var resumed = over(session, events);
            assertEquals(next().appliedOffset(),
                    resumed.apply(batchOf(session, batch), next(), fence, guard).appliedOffset());
        }
        assertEquals("2", counter());
    }

    @Test
    void transientRejectionResendsOnceThenBlocksIfItPersists() throws Exception {
        publishDirectFence();
        // A target at its memory limit refuses writes with OOM until the pressure is gone.
        call("CONFIG", "SET", "maxmemory", "1");
        try {
            var events = new ArrayList<String>();
            try (var session = session()) {
                var applier = over(session, events);
                var blocked = assertThrows(SyncBlockedException.class,
                        () -> applier.apply(batchOf(session, planned("INCR", key("counter"))), next(), fence, guard));
                assertEquals("BLOCKED_TARGET_COMMAND_REJECTED", blocked.reason());
            }
            assertEquals(List.of("TARGET_COMMAND_REJECTED key=" + key("counter") + " command=INCR"
                    + " error=OOM index=0 rejected=1", "TARGET_BATCH_RESENT commands=1 reason=transient",
                    "TARGET_COMMAND_REJECTED key=" + key("counter") + " command=INCR error=OOM index=0"
                            + " rejected=1"),
                    events);
            assertEquals(RespValue.NullValue.INSTANCE, call("GET", key("counter")));
            assertTrue(directCheckpoint().isEmpty());
        } finally {
            call("CONFIG", "SET", "maxmemory", "0");
        }
        try (var session = session()) {
            var resumed = quiet(session);
            resumed.apply(batchOf(session, planned("INCR", key("counter"))), next(), fence, guard);
        }
        assertEquals("1", counter());
    }

    @Test
    void legacyPendingValueInTheCursorKeyBlocksOnTheReservedNamespace() throws Exception {
        publishDirectFence();
        call("SET", checkpointKey(), "pending-batch-v2:fixture:AAAA:BBBB");
        try (var session = session()) {
            var applier = quiet(session);
            var blocked = assertThrows(SyncBlockedException.class,
                    () -> applier.apply(batchOf(session, planned("INCR", key("counter"))), next(), fence, guard));
            assertEquals("BLOCKED_RESERVED_NAMESPACE", blocked.reason());
            // A takeover cannot publish over it either.
            assertEquals("BLOCKED_RESERVED_NAMESPACE", assertThrows(SyncBlockedException.class,
                    () -> session.publishFence(new TargetFence("epoch", 2, "new-runtime", "worker", Instant.now()),
                            guard))
                    .reason());
        }
        assertEquals(RespValue.NullValue.INSTANCE, call("GET", key("counter")));
    }

    @Test
    void unparseableFenceValueBlocksOnTheReservedNamespace() throws Exception {
        call("SET", fenceKey(), "garbage");
        try (var session = session()) {
            var applier = quiet(session);
            var blocked = assertThrows(SyncBlockedException.class,
                    () -> applier.apply(batchOf(session, planned("INCR", key("counter"))), next(), fence, guard));
            assertEquals("BLOCKED_RESERVED_NAMESPACE", blocked.reason());
        }
        assertEquals(RespValue.NullValue.INSTANCE, call("GET", key("counter")));
    }

    String endpoint;
    long taskId;
    private TargetFence fence;
    private LeaseGuard guard;

    @BeforeEach
    void setup() {
        endpoint = System.getenv(endpointVariable());
        Assumptions.assumeTrue(endpoint != null && endpoint.startsWith("127.0.0.1:"));
        taskId = Math.abs(UUID.randomUUID().getMostSignificantBits());
        fence = new TargetFence("epoch", 1, "runtime", "worker", Instant.now());
        guard = new LeaseGuard(Duration.ZERO);
        guard.grant(Duration.ofMinutes(2));
    }
    String endpointVariable() {
        return "SYNC_BATCH_TEST_REDIS";
    }
    String checkpointKey() {
        return "__redis_ops_sync_ckpt__:{" + taskId + "}:standalone";
    }
    String fenceKey() {
        return "__redis_ops_sync_fence__:{" + taskId + "}:standalone";
    }
    TargetCommandSession session() throws IOException {
        return session(endpoint);
    }
    TargetCommandSession session(String address) throws IOException {
        return new TargetCommandSession(new WorkerRedisConnectionProfile(1, WorkerClusterMode.STANDALONE,
                List.of(address), null, null, "NONE", null), 0, taskId, Duration.ofSeconds(2),
                Duration.ofSeconds(10));
    }
    /** The session's heartbeat key; a Cluster slot session tags its slot in it. */
    String heartbeatKey() {
        return "__redis_ops_sync_hb__:{" + taskId + "}:standalone";
    }
    String key(String suffix) {
        return "batch-fixture:" + taskId + ":" + suffix;
    }
    TargetCheckpoint next() {
        return new TargetCheckpoint("epoch", 1, "repl", 100, 0, Instant.now());
    }
    CommandPlan.PlannedCommand planned(String... args) {
        return new CommandPlan.PlannedCommand(-1,
                Arrays.stream(args).map(s -> s.getBytes(StandardCharsets.UTF_8)).toList());
    }
    RespValue call(String... args) throws Exception {
        try (var socket = new Socket("127.0.0.1", port())) {
            var codec = new RespCodec(socket.getInputStream(), socket.getOutputStream());
            codec.writeCommand(args);
            return codec.read();
        }
    }
    int port() {
        return Integer.parseInt(endpoint.split(":")[1]);
    }
    String counter() throws Exception {
        var value = call("GET", key("counter"));
        return value == RespValue.NullValue.INSTANCE
                ? null
                : new String(((RespValue.Bulk) value).value(), StandardCharsets.UTF_8);
    }
    /** The native-effects matrix needs COPY, LMOVE, ZDIFFSTORE and COMMAND GETKEYS (Redis 6.2+). */
    private void assumeMultiKeyVersion() throws Exception {
        var policy = new io.github.susongyan.redisops.sync.contract.SyncCommandPolicy(false, true, Set.of(), "v2");
        try (var session = session()) {
            try {
                session.requireMultiKeyVersion(policy);
            } catch (SyncBlockedException unsupported) {
                Assumptions.assumeTrue(false, "disposable Redis outside the multi-key version range");
            }
        }
    }
    private void publishDirectFence() throws Exception {
        try (var direct = session()) {
            direct.publishFence(fence, guard);
        }
    }
    private Optional<TargetCheckpoint> directCheckpoint() throws Exception {
        try (var verify = session()) {
            return verify.checkpoint();
        }
    }
    /** An applier over one session that stays usable across its calls (a rejected command does not consume it). */
    private static TargetBatchApplier over(TargetCommandSession session, List<String> events) {
        return new TargetBatchApplier(() -> {
        }, events::add);
    }

    /** The same, with every unexpected event line failing the test. */
    private static TargetBatchApplier quiet(TargetCommandSession session) {
        return new TargetBatchApplier(() -> {
        }, line -> fail(line));
    }

    private static TargetBatchApplier.Batch batchOf(TargetCommandSession session,
            CommandPlan.PlannedCommand... commands) {
        return batchOf(session, List.of(commands));
    }

    private static TargetBatchApplier.Batch batchOf(TargetCommandSession session,
            List<CommandPlan.PlannedCommand> commands) {
        return new TargetBatchApplier.SessionBatch(() -> session, commands);
    }

    /** An applier whose first session runs through the proxy and whose rebuilt ones go to the real endpoint. */
    private Proxied applierOver(TargetFaultProxy proxy, List<String> events) throws Exception {
        return applierOver(proxy.endpoint(), events, ignored -> endpoint);
    }

    /** An applier whose rebuilt sessions go to {@code route} (rebuild index → endpoint). */
    private Proxied applierOver(String firstEndpoint, List<String> events, IntFunction<String> route)
            throws Exception {
        return new Proxied(firstEndpoint, events, route);
    }

    private final class Proxied implements AutoCloseable {
        private final TargetCommandSession[] current = new TargetCommandSession[1];
        private final AtomicInteger rebuilds = new AtomicInteger();
        final TargetBatchApplier applier;

        Proxied(String firstEndpoint, List<String> events, IntFunction<String> route) throws Exception {
            current[0] = session(firstEndpoint);
            applier = new TargetBatchApplier(() -> {
                current[0].close();
                current[0] = session(route.apply(rebuilds.getAndIncrement()));
            }, events::add);
        }

        /** One batch through the session that is current at each stage of the protocol. */
        TargetCheckpoint apply(List<CommandPlan.PlannedCommand> commands, TargetCheckpoint next)
                throws IOException {
            return applier.apply(new TargetBatchApplier.SessionBatch(() -> current[0], commands), next, fence, guard);
        }

        @Override
        public void close() {
            current[0].close();
        }
    }

    @Test
    void staleCursorRequestIsAdoptedFromTheTargetWithoutWriting() throws Exception {
        publishDirectFence();
        var next = next();
        try (var session = session()) {
            var applier = quiet(session);
            applier.apply(batchOf(session, planned("INCR", key("counter"))), next, fence, guard);
            // The caller's offset is behind the cursor on the target: the cursor wins, nothing moves.
            var adopted = applier.apply(batchOf(session, planned("INCR", key("counter"))),
                    new TargetCheckpoint("epoch", 1, "repl", next.appliedOffset() - 40, 0, Instant.now()), fence,
                    guard);
            assertEquals(next.appliedOffset(), adopted.appliedOffset());
            assertEquals(next.generation(), adopted.generation());
        }
        assertEquals("1", counter());
    }
}
