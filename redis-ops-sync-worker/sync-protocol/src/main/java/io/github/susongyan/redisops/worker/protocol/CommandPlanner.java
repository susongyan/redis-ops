package io.github.susongyan.redisops.worker.protocol;

import io.github.susongyan.redisops.sync.contract.SyncCommandCapabilities;
import io.github.susongyan.redisops.sync.contract.SyncCommandPolicy;

import java.nio.charset.StandardCharsets;
import java.util.*;

/**
 * Plans one replicated command for the target. A key in the platform's internal namespace
 * ({@code __redis_ops_sync_}) is always skipped, whatever command carries it: the reserved keys of
 * the target-side model, and the source heartbeats a worker before ADR-043 may still have in the
 * replication stream during a rolling upgrade.
 */
public final class CommandPlanner {
    private static final byte[] INTERNAL_NAMESPACE = "__redis_ops_sync_".getBytes(StandardCharsets.US_ASCII);
    static final int MAX_SPLIT_KEYS_PER_COMMAND = 512;
    static final int MAX_SPLIT_MSET_PAIRS = 512;
    static final long MAX_SPLIT_MSET_BYTES = 4L * 1024 * 1024;
    private final KeyFilter filter;
    private final boolean clusterTarget;
    private final SyncCommandPolicy policy;
    private final int sourceDatabase;
    private final boolean targetSupportsFunctions;

    public CommandPlanner(KeyFilter filter, boolean clusterTarget) {
        this(filter, clusterTarget, SyncCommandPolicy.strict());
    }
    public CommandPlanner(KeyFilter filter, boolean clusterTarget, SyncCommandPolicy policy) {
        this(filter, clusterTarget, policy, 0);
    }
    public CommandPlanner(KeyFilter filter, boolean clusterTarget, SyncCommandPolicy policy,
            int sourceDatabase) {
        this(filter, clusterTarget, policy, sourceDatabase, true);
    }
    public CommandPlanner(KeyFilter filter, boolean clusterTarget, SyncCommandPolicy policy,
            int sourceDatabase, boolean targetSupportsFunctions) {
        this.filter = filter;
        this.clusterTarget = clusterTarget;
        this.policy = Objects.requireNonNull(policy, "policy");
        this.sourceDatabase = sourceDatabase;
        this.targetSupportsFunctions = targetSupportsFunctions;
    }

    public CommandPlan plan(ReplicationCommand command) {
        List<byte[]> args = command.rawArguments();
        if (args.isEmpty())
            return CommandPlan.block("empty replication command");
        String name = command.name();
        long endOffset = command.endOffset();
        if (SyncCommandCapabilities.skipped(name))
            return CommandPlan.skip();
        if (name.equals("PUBLISH"))
            return planPublish(args, endOffset);
        if (name.equals("FUNCTION"))
            return planFunction(args, endOffset);
        if (policy.supportsMultiKey() && SyncCommandCapabilities.conditionalMultiKey(name)) {
            if (policy.additionallyBlocks(name))
                return CommandPlan.block("BLOCKED_COMMAND_POLICY");
            return multiKey(name, args, endOffset);
        }
        if (SyncCommandCapabilities.hardBlocked(name))
            return CommandPlan.block("command cannot be safely transformed: " + name);
        if (SyncCommandCapabilities.destructive(name))
            return CommandPlan.block("BLOCKED_DESTRUCTIVE_BATCH_CONFIRMATION");
        if (policy.additionallyBlocks(name))
            return CommandPlan.block("command blocked by task policy: " + name);
        if (name.equals("MSET")) {
            if (!policy.allowSafeSplit())
                return CommandPlan.block("safe command splitting is disabled by task policy: MSET");
            return splitMset(args, endOffset);
        }
        if ((name.equals("DEL") || name.equals("UNLINK")) && args.size() > 2 && !policy.allowSafeSplit())
            return CommandPlan.block("safe command splitting is disabled by task policy: " + name);
        if (name.equals("DEL") || name.equals("UNLINK"))
            return splitKeys(args, endOffset);
        if (SyncCommandCapabilities.singleKey(name)) {
            try {
                var description = CommandKeySemantics.describe(name, args).orElseThrow();
                return single(args, description.keys().get(0).index(), endOffset);
            } catch (IllegalArgumentException invalid) {
                return CommandPlan.block("invalid command key arguments: " + name);
            }
        }
        return CommandPlan.block("unsupported replication command: " + name);
    }

    private CommandPlan planPublish(List<byte[]> args, long endOffset) {
        if (policy.additionallyBlocks("PUBLISH"))
            return CommandPlan.block("BLOCKED_COMMAND_POLICY");
        if (args.size() != 3)
            return CommandPlan.block("BLOCKED_COMMAND_ARGUMENTS");
        if (clusterTarget)
            return CommandPlan.skip();
        return new CommandPlan(CommandPlan.Disposition.APPLY,
                List.of(new CommandPlan.PlannedCommand(-1, args, endOffset)), null);
    }

    private CommandPlan planFunction(List<byte[]> args, long endOffset) {
        if (args.size() < 2)
            return CommandPlan.block("BLOCKED_COMMAND_ARGUMENTS");
        String sub = new String(args.get(1), StandardCharsets.US_ASCII).toUpperCase(Locale.ROOT);
        if (sub.equals("LOAD")) {
            if (policy.additionallyBlocks("FUNCTION"))
                return CommandPlan.block("BLOCKED_COMMAND_POLICY");
            byte[] payload;
            if (args.size() == 3) {
                payload = args.get(2);
            } else if (args.size() == 4
                    && new String(args.get(2), StandardCharsets.US_ASCII).equalsIgnoreCase("REPLACE")) {
                payload = args.get(3);
            } else {
                return CommandPlan.block("BLOCKED_COMMAND_ARGUMENTS");
            }
            if (!targetSupportsFunctions)
                return CommandPlan.block("BLOCKED_UNSUPPORTED_REDIS_VERSION");
            List<byte[]> rewritten = List.of(args.get(0), args.get(1),
                    "REPLACE".getBytes(StandardCharsets.US_ASCII), payload);
            int slot = clusterTarget ? CommandPlan.ALL_MASTERS_SLOT : -1;
            return new CommandPlan(CommandPlan.Disposition.APPLY,
                    List.of(new CommandPlan.PlannedCommand(slot, rewritten, endOffset)), null);
        }
        String full = "FUNCTION " + sub;
        if (SyncCommandCapabilities.hardBlocked(full))
            return CommandPlan.block("command cannot be safely transformed: " + full);
        return CommandPlan.block("unsupported replication command: FUNCTION");
    }

    private CommandPlan multiKey(String name, List<byte[]> args, long endOffset) {
        final CommandKeySemantics.Description description;
        try {
            description = CommandKeySemantics.describe(name, args).orElseThrow();
        } catch (IllegalArgumentException invalid) {
            return CommandPlan.block("BLOCKED_COMMAND_ARGUMENTS");
        }
        if (description.destinationDatabase() != null && description.destinationDatabase() != sourceDatabase)
            return CommandPlan.block("BLOCKED_CROSS_DATABASE");
        boolean anyWriteInside = false, anyWriteOutside = false, anyReadOutside = false;
        int slot = -1;
        boolean crossSlot = false;
        for (var argument : description.keys()) {
            byte[] key = args.get(argument.index());
            if (internalKey(key))
                return CommandPlan.block("BLOCKED_RESERVED_NAMESPACE");
            boolean inside = filter.accepts(key);
            if (argument.role() != CommandKeySemantics.Role.READ) {
                anyWriteInside |= inside;
                anyWriteOutside |= !inside;
            }
            if (argument.role() != CommandKeySemantics.Role.WRITE)
                anyReadOutside |= !inside;
            int keySlot = RedisSlot.of(key);
            crossSlot |= slot >= 0 && slot != keySlot;
            if (slot < 0)
                slot = keySlot;
        }
        if (!anyWriteInside)
            return CommandPlan.skip();
        if (anyWriteOutside)
            return CommandPlan.block("BLOCKED_CROSS_SCOPE_WRITE");
        if (anyReadOutside)
            return CommandPlan.block("BLOCKED_OUTSIDE_INPUT_DEPENDENCY");
        if (clusterTarget && crossSlot)
            return CommandPlan.block("BLOCKED_CROSS_SLOT");
        if (name.equals("COPY") && description.destinationDatabase() != null) {
            // Same source DB may map to a different target DB; never forward the source DB number.
            var rewritten = new ArrayList<>(args.subList(0, 3));
            for (int i = 3; i < args.size(); i++) {
                if (new String(args.get(i), StandardCharsets.US_ASCII).equalsIgnoreCase("DB"))
                    i++;
                else
                    rewritten.add(args.get(i));
            }
            return apply(rewritten, slot, endOffset);
        }
        return apply(args, slot, endOffset);
    }

    private CommandPlan single(List<byte[]> args, int keyIndex, long endOffset) {
        if (args.size() <= keyIndex)
            return CommandPlan.block("command has no key");
        byte[] key = args.get(keyIndex);
        if (internalKey(key) || !filter.accepts(key))
            return CommandPlan.skip();
        return apply(args, RedisSlot.of(key), endOffset);
    }
    private CommandPlan splitKeys(List<byte[]> args, long endOffset) {
        if (args.size() < 2)
            return CommandPlan.skip();
        List<CommandPlan.PlannedCommand> result = new ArrayList<>();
        Map<Integer, List<byte[]>> groups = new LinkedHashMap<>();
        byte[] verb = args.get(0);
        for (int i = 1; i < args.size(); i++) {
            byte[] key = args.get(i);
            if (!filter.accepts(key) || internalKey(key))
                continue;
            int slot = clusterTarget ? RedisSlot.of(key) : -1;
            List<byte[]> group = groups.computeIfAbsent(slot, x -> {
                var list = new ArrayList<byte[]>(16);
                list.add(verb);
                return list;
            });
            group.add(key);
            if (group.size() - 1 >= MAX_SPLIT_KEYS_PER_COMMAND) {
                result.add(new CommandPlan.PlannedCommand(slot, group, endOffset));
                groups.remove(slot);
            }
        }
        for (var entry : groups.entrySet())
            result.add(new CommandPlan.PlannedCommand(entry.getKey(), entry.getValue(), endOffset));
        return result.isEmpty() ? CommandPlan.skip() : new CommandPlan(CommandPlan.Disposition.APPLY, result, null);
    }
    private CommandPlan splitMset(List<byte[]> args, long endOffset) {
        if (args.size() < 3 || args.size() % 2 == 0)
            return CommandPlan.block("invalid MSET argument count");
        List<CommandPlan.PlannedCommand> result = new ArrayList<>();
        Map<Integer, MsetChunk> groups = new LinkedHashMap<>();
        byte[] verb = args.get(0);
        // Upper bound of the array header plus the verb's bulk header and bytes.
        long verbBytes = 8L + 5L + ReplicationCommand.asciiDigits(verb.length) + verb.length;
        for (int i = 1; i < args.size(); i += 2) {
            byte[] key = args.get(i);
            if (!filter.accepts(key) || internalKey(key))
                continue;
            byte[] value = args.get(i + 1);
            int slot = clusterTarget ? RedisSlot.of(key) : -1;
            long pairBytes = (5L + ReplicationCommand.asciiDigits(key.length) + key.length)
                    + (5L + ReplicationCommand.asciiDigits(value.length) + value.length);
            MsetChunk chunk = groups.get(slot);
            // A chunk always takes at least one pair, even a pair larger than the byte budget.
            if (chunk != null && chunk.bytes + pairBytes > MAX_SPLIT_MSET_BYTES) {
                result.add(new CommandPlan.PlannedCommand(slot, chunk.args, endOffset));
                groups.remove(slot);
                chunk = null;
            }
            if (chunk == null) {
                chunk = new MsetChunk(verb, verbBytes);
                groups.put(slot, chunk);
            }
            chunk.add(key, value, pairBytes);
            if (chunk.pairs >= MAX_SPLIT_MSET_PAIRS) {
                result.add(new CommandPlan.PlannedCommand(slot, chunk.args, endOffset));
                groups.remove(slot);
            }
        }
        for (var entry : groups.entrySet())
            result.add(new CommandPlan.PlannedCommand(entry.getKey(), entry.getValue().args, endOffset));
        return result.isEmpty() ? CommandPlan.skip() : new CommandPlan(CommandPlan.Disposition.APPLY, result, null);
    }
    private static final class MsetChunk {
        final List<byte[]> args = new ArrayList<>(16);
        int pairs;
        long bytes;

        MsetChunk(byte[] verb, long verbBytes) {
            args.add(verb);
            this.bytes = verbBytes;
        }

        void add(byte[] key, byte[] value, long pairBytes) {
            args.add(key);
            args.add(value);
            pairs++;
            bytes += pairBytes;
        }
    }
    private CommandPlan apply(List<byte[]> args, int slot, long endOffset) {
        return new CommandPlan(CommandPlan.Disposition.APPLY,
                List.of(new CommandPlan.PlannedCommand(clusterTarget ? slot : -1, args, endOffset)), null);
    }
    private static boolean internalKey(byte[] key) {
        return startsWith(key, INTERNAL_NAMESPACE);
    }
    private static boolean startsWith(byte[] key, byte[] prefix) {
        if (key.length < prefix.length)
            return false;
        for (int i = 0; i < prefix.length; i++)
            if (key[i] != prefix[i])
                return false;
        return true;
    }
}
