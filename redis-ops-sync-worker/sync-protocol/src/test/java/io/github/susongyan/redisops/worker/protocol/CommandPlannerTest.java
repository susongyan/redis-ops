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
}
