package io.github.susongyan.redisops.worker.protocol;

import io.github.susongyan.redisops.sync.contract.SyncCommandPolicy;
import org.junit.jupiter.api.Test;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;
import static org.junit.jupiter.api.Assertions.*;

class CommandPlannerTest {
    @Test
    void xgroupUsesStreamKeyRatherThanSubcommandForFilteringAndSlot() {
        CommandPlanner planner = new CommandPlanner(new KeyFilter(List.of("order:*"), List.of()), true);
        CommandPlan plan = planner.plan(command("XGROUP", "CREATE", "order:events", "workers", "$"));
        assertEquals(CommandPlan.Disposition.APPLY, plan.disposition());
        assertEquals(RedisSlot.of("order:events".getBytes(StandardCharsets.UTF_8)), plan.commands().get(0).slot());
        assertEquals(CommandPlan.Disposition.SKIP,
                planner.plan(command("XGROUP", "CREATE", "other:events", "workers", "$")).disposition());
    }
    @Test
    void blocksUnknownCommands() {
        CommandPlanner planner = new CommandPlanner(new KeyFilter(List.of("*"), List.of()), false);
        assertEquals(CommandPlan.Disposition.BLOCK, planner.plan(command("FUTURECMD", "key")).disposition());
    }

    @Test
    void excludesEveryRedisOpsInternalNamespaceKey() {
        CommandPlanner planner = new CommandPlanner(new KeyFilter(List.of("*"), List.of()), false);

        for (String key : List.of("__redis_ops_sync_ckpt__:1", "__redis_ops_sync_fence__:1",
                "__redis_ops_sync_full_progress__:1:0", "__redis_ops_sync_hb__:another-task")) {
            CommandPlan plan = planner.plan(command("SET", key, "internal"));
            assertEquals(CommandPlan.Disposition.SKIP, plan.disposition(), key);
        }
    }

    @Test
    void legacyAllowFlagCannotEraseBatchConfirmationState() {
        CommandPlanner planner = new CommandPlanner(new KeyFilter(List.of("*"), List.of()), false,
                new SyncCommandPolicy(true, true, Set.of(), "v1"));

        for (String name : List.of("FLUSHALL", "FLUSHDB")) {
            CommandPlan plan = planner.plan(command(name));
            assertEquals(CommandPlan.Disposition.BLOCK, plan.disposition());
            assertEquals("BLOCKED_DESTRUCTIVE_BATCH_CONFIRMATION", plan.reason());
            assertTrue(plan.commands().isEmpty());
        }
    }

    @Test
    void strictPolicyBlocksDestructiveCommands() {
        CommandPlanner planner = new CommandPlanner(new KeyFilter(List.of("*"), List.of()), false);

        assertEquals(CommandPlan.Disposition.BLOCK, planner.plan(command("FLUSHDB")).disposition());
        assertEquals(CommandPlan.Disposition.BLOCK, planner.plan(command("FLUSHALL")).disposition());
    }

    @Test
    void taskPolicyCanDisableSafeSplittingAndAddBlocks() {
        CommandPlanner planner = new CommandPlanner(new KeyFilter(List.of("*"), List.of()), false,
                new SyncCommandPolicy(false, false, Set.of("SET"), "v1"));

        assertEquals(CommandPlan.Disposition.BLOCK, planner.plan(command("SET", "a", "1")).disposition());
        assertEquals(CommandPlan.Disposition.BLOCK, planner.plan(command("DEL", "a", "b")).disposition());
        assertEquals(CommandPlan.Disposition.APPLY, planner.plan(command("DEL", "a")).disposition());
    }

    @Test
    void blocksFlushAllForClusterUntilAllMasterOperationIsAvailable() {
        CommandPlanner planner = new CommandPlanner(new KeyFilter(List.of("*"), List.of()), true);

        assertEquals(CommandPlan.Disposition.BLOCK, planner.plan(command("FLUSHALL")).disposition());
        assertEquals(CommandPlan.Disposition.BLOCK, planner.plan(command("FLUSHDB")).disposition());
    }

    private static byte[] b(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
    private static ReplicationCommand command(String... arguments) {
        List<byte[]> encoded = java.util.Arrays.stream(arguments).map(CommandPlannerTest::b).toList();
        return new ReplicationCommand(arguments[0], encoded, 0, 1);
    }

    @Test
    void adr053EveryPlannedCommandCarriesTheSourceCommandsEndOffset() {
        CommandPlanner cluster = new CommandPlanner(new KeyFilter(List.of("*"), List.of()), true);
        CommandPlan single = cluster.plan(new ReplicationCommand("SET",
                List.of(b("SET"), b("k"), b("v"), b("EX"), b("30")), 10, 40));
        assertEquals(CommandPlan.Disposition.APPLY, single.disposition());
        assertEquals(40, single.commands().get(0).sourceEndOffset());
        // Every piece of a split shares the offset of the source command they all came from.
        CommandPlan del = cluster.plan(new ReplicationCommand("DEL",
                List.of(b("DEL"), b("a"), b("b"), b("c")), 100, 160));
        assertTrue(del.commands().size() >= 2);
        CommandPlan mset = cluster.plan(new ReplicationCommand("MSET",
                List.of(b("MSET"), b("a"), b("1"), b("b"), b("2")), 100, 160));
        assertTrue(mset.commands().size() >= 2);
        for (var plan : List.of(del, mset))
            for (var command : plan.commands())
                assertEquals(160, command.sourceEndOffset());
        CommandPlanner standalone = new CommandPlanner(new KeyFilter(List.of("*"), List.of()), false);
        assertEquals(77, standalone.plan(new ReplicationCommand("PUBLISH",
                List.of(b("PUBLISH"), b("ch"), b("m")), 50, 77)).commands().get(0).sourceEndOffset());
        // A command not planned from a replication command carries none.
        assertEquals(-1, new CommandPlan.PlannedCommand(-1, List.of()).sourceEndOffset());
    }
    @Test
    void splitsMsetByTargetSlotAndFilter() {
        var planner = new CommandPlanner(new KeyFilter(List.of("order:*"), List.of("order:debug:*")), true);
        var plan = planner.plan(new ReplicationCommand("MSET",
                List.of(b("MSET"), b("order:{1}:a"), b("a"), b("order:{2}:b"), b("b"), b("other"), b("c")), 0, 10));
        assertEquals(CommandPlan.Disposition.APPLY, plan.disposition());
        assertEquals(2, plan.commands().size());
    }
    @Test
    void blocksCrossModeSemanticCommand() {
        var planner = new CommandPlanner(new KeyFilter(List.of("*"), List.of()), true);
        assertEquals(CommandPlan.Disposition.BLOCK, planner.plan(new ReplicationCommand("MSETNX",
                List.of(b("MSETNX"), b("a"), b("1"), b("b"), b("2")), 0, 1)).disposition());
    }

    @Test
    void skipsEveryHeartbeatAWorkerWroteBeforeAdr043() {
        // A rolling upgrade: the stream still carries the heartbeats of the previous worker, in the
        // form either runner used to write. None of them reaches the target, whatever carries it.
        var planner = new CommandPlanner(new KeyFilter(List.of("*"), List.of()), false);
        for (String key : List.of("__redis_ops_sync_hb__:{task-1}:standalone", "__redis_ops_sync_hb__:1:standalone",
                "__redis_ops_sync_hb__:{rs1}:task-1:channel-a")) {
            for (List<String> arguments : List.of(List.of("SET", key, "1700000000000"),
                    List.of("PEXPIRE", key, "60000"), List.of("PEXPIREAT", key, "1700000060000"),
                    List.of("DEL", key))) {
                CommandPlan plan = planner.plan(command(arguments.toArray(String[]::new)));
                assertEquals(CommandPlan.Disposition.SKIP, plan.disposition(), arguments.toString());
            }
        }
        assertEquals(CommandPlan.Disposition.APPLY,
                planner.plan(command("SET", "order:1", "1")).disposition());
    }

    @Test
    void adr044SingleKeyAdditionsPlanDirectlyWithKeyFilterAndSlot() {
        var planner = new CommandPlanner(new KeyFilter(List.of("biz:*"), List.of()), true);
        for (List<String> args : List.of(
                List.of("SETRANGE", "biz:s", "0", "abc"),
                List.of("ZPOPMIN", "biz:z", "2"),
                List.of("ZPOPMAX", "biz:z"),
                List.of("LPUSHX", "biz:l", "v"),
                List.of("RPUSHX", "biz:l", "v"),
                List.of("XCLAIM", "biz:st", "g", "c", "0", "1-0", "FORCE", "JUSTID", "LASTID", "1-0"),
                List.of("HPEXPIREAT", "biz:h", "1799999999000", "FIELDS", "1", "f"),
                List.of("HPERSIST", "biz:h", "FIELDS", "1", "f"),
                List.of("HSETEX", "biz:h", "PXAT", "1799999999000", "FIELDS", "1", "f", "v"),
                List.of("XDELEX", "biz:st", "IDS", "1", "1-0"),
                List.of("XACKDEL", "biz:st", "g", "IDS", "1", "1-0"))) {
            CommandPlan plan = planner.plan(command(args.toArray(String[]::new)));
            assertEquals(CommandPlan.Disposition.APPLY, plan.disposition(), args.get(0));
            assertEquals(RedisSlot.of(args.get(1).getBytes(StandardCharsets.UTF_8)), plan.commands().get(0).slot());
            String[] outside = args.toArray(String[]::new);
            outside[1] = "other:k";
            assertEquals(CommandPlan.Disposition.SKIP, planner.plan(command(outside)).disposition(), args.get(0));
        }
    }

    @Test
    void adr044PublishForwardsOnStandaloneSkipsOnClusterAndHonorsPolicy() {
        var filter = new KeyFilter(List.of("only:*"), List.of());
        var v3 = new SyncCommandPolicy(false, true, Set.of(), "v3");

        var standalone = new CommandPlanner(filter, false, v3, 0, true);
        CommandPlan applied = standalone.plan(command("PUBLISH", "news", "hello"));
        assertEquals(CommandPlan.Disposition.APPLY, applied.disposition());
        assertEquals(-1, applied.commands().get(0).slot());
        assertEquals(List.of("PUBLISH", "news", "hello"), applied.commands().get(0).arguments().stream()
                .map(bytes -> new String(bytes, StandardCharsets.UTF_8)).toList());
        assertEquals("BLOCKED_COMMAND_ARGUMENTS", standalone.plan(command("PUBLISH", "news")).reason());

        var cluster = new CommandPlanner(filter, true, v3, 0, true);
        assertEquals(CommandPlan.Disposition.SKIP, cluster.plan(command("PUBLISH", "news", "hello")).disposition());

        var blockedPolicy = new SyncCommandPolicy(false, true, Set.of("PUBLISH"), "v3");
        assertEquals("BLOCKED_COMMAND_POLICY",
                new CommandPlanner(filter, false, blockedPolicy, 0, true).plan(command("PUBLISH", "news", "hi"))
                        .reason());
        assertEquals("BLOCKED_COMMAND_POLICY",
                new CommandPlanner(filter, true, blockedPolicy, 0, true).plan(command("PUBLISH", "news", "hi"))
                        .reason());
    }

    @Test
    void adr044FunctionLoadNormalizesReplaceBroadcastsOnClusterAndGatesTargetVersion() {
        var filter = new KeyFilter(List.of("only:*"), List.of());
        var v3 = new SyncCommandPolicy(false, true, Set.of(), "v3");
        String code = "#!lua name=mylib\nredis.register_function('f', function() return 1 end)";

        // Standalone 7.0+: inserts REPLACE for ADR-040 replay idempotency.
        var standalone = new CommandPlanner(filter, false, v3, 0, true);
        CommandPlan loaded = standalone.plan(command("FUNCTION", "LOAD", code));
        assertEquals(CommandPlan.Disposition.APPLY, loaded.disposition());
        assertEquals(-1, loaded.commands().get(0).slot());
        assertEquals(List.of("FUNCTION", "LOAD", "REPLACE", code), loaded.commands().get(0).arguments().stream()
                .map(bytes -> new String(bytes, StandardCharsets.UTF_8)).toList());

        // Cluster 7.0+: already having REPLACE stays normalized and targets ALL_MASTERS_SLOT.
        var cluster = new CommandPlanner(filter, true, v3, 0, true);
        CommandPlan clusterLoaded = cluster.plan(command("FUNCTION", "LOAD", "replace", code));
        assertEquals(CommandPlan.Disposition.APPLY, clusterLoaded.disposition());
        assertEquals(CommandPlan.ALL_MASTERS_SLOT, clusterLoaded.commands().get(0).slot());
        assertEquals(List.of("FUNCTION", "LOAD", "REPLACE", code), clusterLoaded.commands().get(0).arguments().stream()
                .map(bytes -> new String(bytes, StandardCharsets.UTF_8)).toList());

        // Target < 7.0 blocks in planner without leaking payload.
        var older = new CommandPlanner(filter, false, v3, 0, false);
        CommandPlan tooOld = older.plan(command("FUNCTION", "LOAD", code));
        assertEquals(CommandPlan.Disposition.BLOCK, tooOld.disposition());
        assertEquals("BLOCKED_UNSUPPORTED_REDIS_VERSION", tooOld.reason());

        // Policy block & malformed arguments & blocked subcommands (ADR-039: never leak payload).
        var blockFn = new CommandPlanner(filter, false, new SyncCommandPolicy(false, true, Set.of("FUNCTION"), "v3"),
                0, true);
        assertEquals("BLOCKED_COMMAND_POLICY", blockFn.plan(command("FUNCTION", "LOAD", code)).reason());
        assertEquals("BLOCKED_COMMAND_ARGUMENTS",
                standalone.plan(command("FUNCTION", "LOAD", "BADOPT", code)).reason());
        assertEquals("BLOCKED_COMMAND_ARGUMENTS", standalone.plan(command("FUNCTION", "LOAD")).reason());
        for (String sub : List.of("DELETE", "FLUSH", "RESTORE")) {
            CommandPlan blocked = standalone.plan(command("FUNCTION", sub, "secret-lib"));
            assertEquals(CommandPlan.Disposition.BLOCK, blocked.disposition(), sub);
            assertFalse(blocked.reason().contains("secret"), blocked.reason());
        }
        CommandPlan unknownSub = standalone.plan(command("FUNCTION", "SECRET_SUB", "secret-val"));
        assertEquals(CommandPlan.Disposition.BLOCK, unknownSub.disposition());
        assertFalse(unknownSub.reason().contains("SECRET"), unknownSub.reason());
    }

    @Test
    void adr044ScriptCacheMaintenanceIsSkippedOnEveryPolicyVersionAndTopology() {
        // The master puts SCRIPT LOAD / SCRIPT FLUSH into the stream verbatim (Redis 5+); the target
        // never depends on the script cache, so none of its subcommands is forwarded.
        for (String version : List.of("v1", "v2", "v3"))
            for (boolean cluster : new boolean[]{false, true}) {
                var planner = new CommandPlanner(new KeyFilter(List.of("*"), List.of()), cluster,
                        new SyncCommandPolicy(true, true, Set.of("SCRIPT"), version));
                for (String[] args : List.of(new String[]{"SCRIPT", "LOAD", "return 42"},
                        new String[]{"SCRIPT", "FLUSH"}, new String[]{"SCRIPT", "FLUSH", "ASYNC"},
                        new String[]{"SCRIPT", "EXISTS", "0"}, new String[]{"SCRIPT"})) {
                    CommandPlan plan = planner.plan(command(args));
                    assertEquals(CommandPlan.Disposition.SKIP, plan.disposition(), String.join(" ", args));
                    assertTrue(plan.commands().isEmpty());
                }
                assertEquals(CommandPlan.Disposition.APPLY, planner.plan(command("SET", "k", "v")).disposition());
                assertEquals(CommandPlan.Disposition.BLOCK,
                        planner.plan(command("EVAL", "return 42", "0")).disposition());
            }
    }

    @Test
    void adr044ExplicitRejectionsAndSflushAreBlocked() {
        var planner = new CommandPlanner(new KeyFilter(List.of("*"), List.of()), false,
                new SyncCommandPolicy(true, true, Set.of(), "v3"), 0, true);
        assertEquals("BLOCKED_DESTRUCTIVE_BATCH_CONFIRMATION", planner.plan(command("SFLUSH", "0", "1")).reason());
        for (String name : List.of("MOVE", "SWAPDB", "PFDEBUG", "RESTORE-ASKING", "MIGRATE", "MSETEX", "TRIMSLOTS")) {
            CommandPlan plan = planner.plan(command(name, "a", "b"));
            assertEquals(CommandPlan.Disposition.BLOCK, plan.disposition(), name);
        }
    }

    @Test
    void adr051ChunksSafeSplitDelUnlinkAndMsetBySlotSizeAndPreservesOrder() {
        // Standalone DEL/UNLINK: 1200 keys -> 512 + 512 + 176 (instead of 1200 single-key commands).
        var standalone = new CommandPlanner(new KeyFilter(List.of("*"), List.of()), false);
        for (String verb : List.of("DEL", "UNLINK")) {
            var args = new java.util.ArrayList<byte[]>(1201);
            args.add(b(verb));
            for (int i = 0; i < 1200; i++)
                args.add(b("k:" + i));
            CommandPlan plan = standalone.plan(new ReplicationCommand(verb, args, 0, 1));
            assertEquals(CommandPlan.Disposition.APPLY, plan.disposition());
            assertEquals(3, plan.commands().size());
            assertEquals(513, plan.commands().get(0).arguments().size());
            assertEquals(513, plan.commands().get(1).arguments().size());
            assertEquals(177, plan.commands().get(2).arguments().size());
            assertTrue(plan.commands().stream().allMatch(c -> c.slot() == -1 && verb.equals(c.commandName())));
        }

        // Cluster DEL: groups by slot, at most 512 keys per slot chunk.
        var cluster = new CommandPlanner(new KeyFilter(List.of("*"), List.of()), true);
        var clusterArgs = new java.util.ArrayList<byte[]>(1200);
        clusterArgs.add(b("DEL"));
        for (int i = 0; i < 600; i++)
            clusterArgs.add(b("{s1}:k" + i));
        for (int i = 0; i < 10; i++)
            clusterArgs.add(b("{s2}:k" + i));
        CommandPlan clusterPlan = cluster.plan(new ReplicationCommand("DEL", clusterArgs, 0, 1));
        assertEquals(CommandPlan.Disposition.APPLY, clusterPlan.disposition());
        assertEquals(3, clusterPlan.commands().size());
        int slot1 = RedisSlot.of(b("{s1}:k0"));
        int slot2 = RedisSlot.of(b("{s2}:k0"));
        assertEquals(513, clusterPlan.commands().get(0).arguments().size());
        assertEquals(slot1, clusterPlan.commands().get(0).slot());
        assertEquals(89, clusterPlan.commands().get(1).arguments().size());
        assertEquals(slot1, clusterPlan.commands().get(1).slot());
        assertEquals(11, clusterPlan.commands().get(2).arguments().size());
        assertEquals(slot2, clusterPlan.commands().get(2).slot());

        // MSET chunking by pair count (>512) and byte size (>4 MiB) while preserving duplicate-key order.
        var msetPairs = new java.util.ArrayList<byte[]>(1 + 600 * 2);
        msetPairs.add(b("MSET"));
        for (int i = 0; i < 600; i++) {
            msetPairs.add(b("dup"));
            msetPairs.add(b("v" + i));
        }
        CommandPlan msetCountPlan = standalone.plan(new ReplicationCommand("MSET", msetPairs, 0, 1));
        assertEquals(2, msetCountPlan.commands().size());
        assertEquals(1 + 512 * 2, msetCountPlan.commands().get(0).arguments().size());
        assertEquals("v511", new String(msetCountPlan.commands().get(0).arguments().get(1024), StandardCharsets.UTF_8));
        assertEquals(1 + 88 * 2, msetCountPlan.commands().get(1).arguments().size());
        assertEquals("v512", new String(msetCountPlan.commands().get(1).arguments().get(2), StandardCharsets.UTF_8));
        assertEquals("v599", new String(msetCountPlan.commands().get(1).arguments().get(176), StandardCharsets.UTF_8));

        byte[] threeMib = new byte[3 * 1024 * 1024];
        CommandPlan msetBytePlan = standalone.plan(new ReplicationCommand("MSET",
                List.of(b("MSET"), b("big1"), threeMib, b("big2"), threeMib), 0, 1));
        assertEquals(2, msetBytePlan.commands().size());
        assertEquals(3, msetBytePlan.commands().get(0).arguments().size());
        assertEquals(3, msetBytePlan.commands().get(1).arguments().size());
    }

    @Test
    void adr051StreamingWriteRespAndCrc32MatchRespCodecByteForByte() throws Exception {
        ReplicationCommand cmd = new ReplicationCommand("SET",
                List.of(b("SET"), b("k:\u0000\r\n"), new byte[]{0, 1, 2, (byte) 0xff, 13, 10}), 10, 40);
        var expectedOut = new java.io.ByteArrayOutputStream();
        var codec = new RespCodec(new java.io.ByteArrayInputStream(new byte[0]), expectedOut);
        codec.writeCommandBuffered(cmd.arguments().toArray(byte[][]::new));
        codec.flush();
        byte[] expected = expectedOut.toByteArray();

        var streamedOut = new java.io.ByteArrayOutputStream();
        cmd.writeResp(streamedOut);
        assertArrayEquals(expected, streamedOut.toByteArray());
        assertEquals(expected.length, cmd.encodedBytes());
        var crc = new java.util.zip.CRC32();
        crc.update(expected);
        assertEquals(crc.getValue(), cmd.respCrc32());

        var planned = new CommandPlan.PlannedCommand(-1, cmd.arguments());
        var plannedOut = new java.io.ByteArrayOutputStream();
        planned.writeResp(plannedOut);
        assertArrayEquals(expected, plannedOut.toByteArray());
        assertEquals(expected.length, planned.encodedBytes());
        assertEquals("SET", planned.commandName());
    }
}
