package io.github.susongyan.redisops.sync.contract;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public final class SyncCommandCapabilities {
    private static final Set<String> SINGLE_KEY = Set.of("SET", "SETEX", "PSETEX", "SETNX", "APPEND", "GETSET",
            "SETRANGE", "INCR", "DECR", "INCRBY", "DECRBY", "INCRBYFLOAT", "HSET", "HMSET", "HSETNX", "HDEL",
            "HINCRBY", "HINCRBYFLOAT", "HPEXPIREAT", "HPERSIST", "HSETEX", "LPUSH", "RPUSH", "LPUSHX", "RPUSHX",
            "LPOP", "RPOP", "LSET", "LTRIM", "LREM", "LINSERT", "SADD", "SREM", "ZADD", "ZREM", "ZINCRBY",
            "ZPOPMIN", "ZPOPMAX", "ZREMRANGEBYRANK", "ZREMRANGEBYSCORE", "ZREMRANGEBYLEX", "EXPIRE", "PEXPIRE",
            "EXPIREAT", "PEXPIREAT", "PERSIST", "SETBIT", "BITFIELD", "PFADD", "XADD", "XACK", "XDEL", "XTRIM",
            "XSETID", "XGROUP", "XCLAIM", "XDELEX", "XACKDEL", "RESTORE");
    private static final Set<String> SAFE_SPLIT = Set.of("MSET", "DEL", "UNLINK");
    private static final Set<String> HARD_BLOCKED = Set.of("MSETNX", "RENAME", "RENAMENX", "BITOP",
            "SUNIONSTORE", "SINTERSTORE", "SDIFFSTORE", "ZUNIONSTORE", "ZINTERSTORE", "ZDIFFSTORE", "ZRANGESTORE",
            "GEOSEARCHSTORE", "GEORADIUS", "GEORADIUSBYMEMBER", "SMOVE", "LMOVE", "RPOPLPUSH", "BRPOPLPUSH", "COPY",
            "SORT", "EVAL", "EVALSHA", "FCALL", "FCALL_RO", "MULTI", "EXEC", "DISCARD", "MOVE", "SWAPDB", "PFDEBUG",
            "RESTORE-ASKING", "MIGRATE", "MSETEX", "TRIMSLOTS", "FUNCTION DELETE", "FUNCTION FLUSH",
            "FUNCTION RESTORE");
    private static final Set<String> DESTRUCTIVE = Set.of("FLUSHDB", "FLUSHALL", "SFLUSH");
    private static final Set<String> CONDITIONAL_MULTI_KEY = Set.of("MSETNX", "RENAME", "RENAMENX", "BITOP",
            "SUNIONSTORE", "SINTERSTORE", "SDIFFSTORE", "ZUNIONSTORE", "ZINTERSTORE", "ZDIFFSTORE", "ZRANGESTORE",
            "GEOSEARCHSTORE", "GEORADIUS", "GEORADIUSBYMEMBER", "SMOVE", "LMOVE", "RPOPLPUSH", "COPY", "PFMERGE");
    private static final Set<String> KEYLESS_FORWARD = Set.of("PUBLISH", "FUNCTION LOAD");
    private static final Set<String> SKIPPED = Set.of("SELECT", "PING", "REPLCONF", "SCRIPT");

    private SyncCommandCapabilities() {
    }

    public static boolean singleKey(String command) {
        return SINGLE_KEY.contains(command);
    }

    public static boolean safeSplit(String command) {
        return SAFE_SPLIT.contains(command);
    }

    public static boolean hardBlocked(String command) {
        return HARD_BLOCKED.contains(command);
    }
    public static boolean conditionalMultiKey(String command) {
        return CONDITIONAL_MULTI_KEY.contains(command);
    }

    public static boolean keylessForward(String command) {
        return KEYLESS_FORWARD.contains(command);
    }

    public static boolean destructive(String command) {
        return DESTRUCTIVE.contains(command);
    }

    public static boolean skipped(String command) {
        return SKIPPED.contains(command);
    }

    /**
     * ADR-044 §8: {@code SCRIPT} itself and the {@code SCRIPT <subcommand>} names the history
     * records. A master propagates {@code SCRIPT LOAD} / {@code SCRIPT FLUSH} verbatim, but they
     * only maintain the script cache, which the target never depends on (a script with writes
     * replicates as its effects; a verbatim {@code EVAL} / {@code EVALSHA} stays blocked), so
     * they are neither data nor a risk.
     */
    public static boolean script(String command) {
        return "SCRIPT".equals(command) || command.startsWith("SCRIPT ");
    }

    public static SyncCommandCapability classify(String command, boolean clusterTarget, SyncCommandPolicy policy) {
        if (policy.supportsTransactions() && Set.of("MULTI", "EXEC").contains(command)) {
            boolean blocked = policy.additionallyBlocks("MULTI") || policy.additionallyBlocks("EXEC");
            return new SyncCommandCapability(command, blocked ? "POLICY_BLOCKED" : "CONDITIONAL",
                    "仅复制流完整事务；整组同范围、Cluster 同 Slot；最多 10000 条 / 16 MiB", true, blocked);
        }
        if ("PUBLISH".equals(command)) {
            if (policy.additionallyBlocks("PUBLISH"))
                return new SyncCommandCapability(command, "POLICY_BLOCKED", "任务策略显式屏蔽", true, true);
            if (clusterTarget)
                return new SyncCommandCapability(command, "IGNORED", "无键命令，仅单机目标原样转发；Cluster 目标跳过", true, false);
            return new SyncCommandCapability(command, "CONDITIONAL",
                    "无键命令，仅单机目标原样转发；不经 Key 过滤，受任务策略屏蔽控制", true, false);
        }
        if ("FUNCTION LOAD".equals(command)) {
            if (policy.additionallyBlocks("FUNCTION"))
                return new SyncCommandCapability(command, "POLICY_BLOCKED", "任务策略显式屏蔽（屏蔽 FUNCTION）", true, true);
            return new SyncCommandCapability(command, "CONDITIONAL",
                    "无键命令，要求目标 Redis 7.0+；按 FUNCTION LOAD REPLACE 转发，Cluster 广播至全部主节点", true, false);
        }
        if (policy.supportsMultiKey() && conditionalMultiKey(command)) {
            if (policy.additionallyBlocks(command))
                return new SyncCommandCapability(command, "POLICY_BLOCKED", "任务策略显式屏蔽", true, true);
            return new SyncCommandCapability(command, "CONDITIONAL",
                    (policy.supportsTransactions() ? "Redis 5.0/6.2/7.x（须支持该命令）" : "Redis 6.2/7.x")
                            + "；读写范围完整；Cluster 必须同 Slot；COPY 不跨 DB；不拆分",
                    false, false);
        }
        if ("FCALL".equals(command))
            return new SyncCommandCapability(command, "HARD_BLOCKED", "仅传播函数内写入效果，按内部命令校验；若原样出现仍阻塞", false, true);
        if (hardBlocked(command))
            return new SyncCommandCapability(command, "HARD_BLOCKED", "无法保证等价转换或原子性", false, true);
        if (destructive(command))
            return new SyncCommandCapability(command, "HARD_BLOCKED", "增量清空会删除同步恢复状态，始终阻塞", false, true);
        if (script(command))
            return new SyncCommandCapability(command, "IGNORED",
                    "脚本缓存维护命令（SCRIPT LOAD / FLUSH），不改数据；脚本写入按效果复制，目标端不依赖脚本缓存，不写入目标",
                    false, false);
        if (skipped(command))
            return new SyncCommandCapability(command, "IGNORED", "复制协议控制命令，不写入目标", false, false);
        if (policy.additionallyBlocks(command))
            return new SyncCommandCapability(command, "POLICY_BLOCKED", "任务策略显式屏蔽", true, true);
        if (safeSplit(command)) {
            boolean blocked = !policy.allowSafeSplit();
            return new SyncCommandCapability(command, blocked ? "POLICY_BLOCKED" : "TRANSFORMABLE",
                    "可按 Key/Slot 安全拆分，但不保留跨 Key 原子性", true, blocked);
        }
        if (singleKey(command))
            return new SyncCommandCapability(command, "SUPPORTED", "直接同步", false, false);
        return new SyncCommandCapability(command, "UNKNOWN_BLOCKED", "未知命令采用失败关闭策略", false, true);
    }

    public static List<SyncCommandCapability> all(boolean clusterTarget, SyncCommandPolicy policy) {
        Set<String> known = new HashSet<>();
        known.addAll(SINGLE_KEY);
        known.addAll(SAFE_SPLIT);
        known.addAll(HARD_BLOCKED);
        known.addAll(CONDITIONAL_MULTI_KEY);
        known.addAll(KEYLESS_FORWARD);
        known.addAll(DESTRUCTIVE);
        known.addAll(SKIPPED);
        known.addAll(policy.additionalBlockedCommands());
        List<SyncCommandCapability> result = new ArrayList<>();
        for (String command : known)
            result.add(classify(command, clusterTarget, policy));
        result.sort(
                Comparator.comparing(SyncCommandCapability::category).thenComparing(SyncCommandCapability::command));
        return List.copyOf(result);
    }
}
