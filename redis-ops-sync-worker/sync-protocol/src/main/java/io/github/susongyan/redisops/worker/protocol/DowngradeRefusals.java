package io.github.susongyan.redisops.worker.protocol;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * The writes a master of a newer Redis puts on the replication stream in a form a target below a
 * version refuses even after ADR-045 Class A rewriting (ADR-042 §2, ADR-045). What arrives at the
 * target follows the source's release, not what the application sent: since 7.0 an {@code LMPOP}
 * travels as {@code LPOP k n}, since 6.0 an {@code INCRBYFLOAT} as {@code SET k <new value> KEEPTTL}.
 * Pure syntax / payload-encoding Class A forms ({@code SET k v PXAT/EXAT}, {@code XADD NOMKSTREAM},
 * {@code LMOVE RIGHT LEFT} and compatible {@code RESTORE} payloads) are rewritten automatically by
 * {@link TargetDialectRewriter} on downgrade migrations and are therefore excluded or narrowed here.
 * For every remaining form, the worker replays the command as is so the target's refusal blocks the
 * task; this table names the commands in the source's {@code INFO commandstats} that can lead there.
 * It cannot see the arguments, so a name is listed whenever one of its non-rewritten forms is
 * refused. An {@code EXPIRE … NX} of 7.0 is among them: it travels as
 * {@code PEXPIREAT key <ms> NX}, the condition stays, and a target below 7.0 refuses it for the
 * argument count. So are a stream's consumer groups: a master since 6.2 propagates
 * {@code XGROUP CREATECONSUMER} for an {@code XREADGROUP … NOACK} that meets a new consumer, and
 * since 7.0 {@code XGROUP SETID key group id ENTRIESREAD n} whenever such a read delivers a new
 * entry — which is why {@code XREADGROUP} and {@code XCLAIM} are named beside {@code XGROUP},
 * although the worker replays neither. Since 7.0 {@code INFO commandstats} reports a container
 * command by subcommand ({@code cmdstat_xgroup|create}, turned into {@code XGROUP CREATE} by the
 * reader) instead of bare {@code XGROUP}, while 6.2 still reports {@code XGROUP}; both forms are
 * listed so 7.0+ sources match {@code XGROUP CREATE}, {@code XGROUP SETID} and
 * {@code XGROUP CREATECONSUMER} specifically and leave {@code XGROUP DELCONSUMER} /
 * {@code DESTROY} out.
 *
 * <p>
 * A row applies to a pair of versions when the source is at least {@code sourceAtLeast} and the
 * target below {@code targetBelow}. The thresholds were read from 5.0.7, 6.0.20, 6.2.24, 7.0.10,
 * 7.2.17, 7.4.12 and 8.2.12 ({@code t_string.c}, {@code t_list.c}, {@code t_stream.c},
 * {@code expire.c}, {@code server.c}).
 */
public final class DowngradeRefusals {

    /** A command name from the source's history and every form of it the target refuses. */
    public record Form(String command, String reason) {
    }

    private record Row(String[] historyCommands, int[] sourceAtLeast, int[] targetBelow, String reason) {
    }

    private static final List<Row> ROWS = List.of(
            new Row(new String[]{"INCRBYFLOAT"}, v(6, 0), v(6, 0),
                    "传播成 SET k <新值> KEEPTTL（KEEPTTL 6.0 起）"),
            new Row(new String[]{"SET"}, v(6, 0), v(6, 0),
                    "带 KEEPTTL 的 SET k v KEEPTTL 原样传播（KEEPTTL 6.0 起）"),
            new Row(new String[]{"ZADD"}, v(6, 2), v(6, 2), "带 GT / LT 的原样传播（6.2 起）"),
            new Row(new String[]{"LPOP", "RPOP"}, v(6, 2), v(6, 2), "带个数的 LPOP k n（6.2 起）"),
            new Row(new String[]{"LMPOP", "BLMPOP"}, v(7, 0), v(6, 2),
                    "传播成 LPOP k n（6.2 起的形式）"),
            new Row(new String[]{"LMOVE", "BLMOVE"}, v(6, 2), v(6, 2),
                    "仅 RIGHT LEFT 自动改写成 RPOPLPUSH；其余三种方向仍原样传播（LMOVE 6.2 起）"),
            new Row(new String[]{"COPY"}, v(6, 2), v(6, 2), "COPY 原样传播（6.2 起）"),
            new Row(new String[]{"ZRANGESTORE"}, v(6, 2), v(6, 2), "ZRANGESTORE 原样传播（6.2 起）"),
            new Row(new String[]{"GEOSEARCHSTORE"}, v(6, 2), v(6, 2), "GEOSEARCHSTORE 原样传播（6.2 起）"),
            new Row(new String[]{"XADD", "XTRIM"}, v(6, 2), v(6, 2), "带 MINID / LIMIT 的原样传播（6.2 起）"),
            new Row(new String[]{"EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT"}, v(7, 0), v(7, 0),
                    "带 NX / XX / GT / LT 的传播成 PEXPIREAT k <毫秒> <条件>（条件 7.0 起）"),
            new Row(new String[]{"XGROUP", "XGROUP CREATECONSUMER", "XREADGROUP"}, v(6, 2), v(6, 2),
                    "XGROUP CREATECONSUMER 原样传播（6.2 起；带 NOACK 的 XREADGROUP 遇到新消费者，或应用直接写），"
                            + "目标端回 unknown subcommand"),
            new Row(new String[]{"XGROUP", "XGROUP CREATE", "XGROUP SETID", "XREADGROUP", "XCLAIM"}, v(7, 0), v(7, 0),
                    "CREATE / SETID 带 ENTRIESREAD 的原样传播（7.0 起；带 NOACK 的 XREADGROUP 读到新条目、带 LASTID "
                            + "的 XCLAIM 没认领到条目时源端自己传播，或应用直接写），目标端回 unknown subcommand"),
            new Row(new String[]{"XSETID"}, v(7, 0), v(7, 0), "带 ENTRIESADDED / MAXDELETEDID 的原样传播（7.0 起），参数个数错误"),
            new Row(new String[]{"FUNCTION LOAD"}, v(7, 0), v(7, 0),
                    "FUNCTION LOAD 原样传播（7.0 起），目标端不支持 Redis Functions"),
            new Row(new String[]{"HPEXPIREAT", "HEXPIRE", "HEXPIREAT", "HPEXPIRE", "HGETEX"}, v(7, 4), v(7, 4),
                    "Hash 字段过期传播成 HPEXPIREAT（7.4 起）"),
            new Row(new String[]{"HPERSIST"}, v(7, 4), v(7, 4), "Hash 字段去过期 HPERSIST 原样传播（7.4 起）"),
            new Row(new String[]{"HSETEX"}, v(8, 0), v(8, 0), "HSETEX 原样传播（8.0 起）"),
            new Row(new String[]{"XDELEX", "XACKDEL"}, v(8, 2), v(8, 2), "Stream 删除/确认并删除命令原样传播（8.2 起）"),
            new Row(new String[]{"XADD", "XTRIM"}, v(8, 2), v(8, 2), "带 KEEPREF / DELREF / ACKED 的原样传播（8.2 起）"),
            new Row(new String[]{"SET"}, v(8, 4), v(8, 4), "带 IFEQ / IFNE / IFDEQ / IFDNE 的原样传播（8.4 起）"));

    private DowngradeRefusals() {
    }

    /**
     * Every command of the history that can reach the target in a refused form, by name; one form
     * per command, listing each refused form of it. {@code RESTORE} is among them when the source's
     * RDB version is above the target's: its payload carries the version in the footer. Commands
     * the table does not name are left to the command policy's own report.
     *
     * @param history
     *            calls per command name, upper case as {@code INFO commandstats} reports them
     * @param highestSource
     *            the highest {@code redis_version} among the source's masters
     * @param lowestTarget
     *            the lowest {@code redis_version} among the target's masters
     */
    public static List<Form> refused(Map<String, Long> history, String highestSource, String lowestTarget) {
        RdbTarget source = RdbTarget.of(highestSource), target = RdbTarget.of(lowestTarget);
        List<Form> forms = new ArrayList<>();
        history.forEach((command, calls) -> {
            if (calls == null || calls <= 0)
                return;
            String reason = ROWS.stream().filter(row -> Arrays.asList(row.historyCommands()).contains(command))
                    .filter(row -> atLeast(source, row.sourceAtLeast()) && below(target, row.targetBelow()))
                    .map(Row::reason).collect(Collectors.joining("；"));
            if (!reason.isEmpty())
                forms.add(new Form(command, reason));
        });
        if (history.getOrDefault("RESTORE", 0L) > 0 && source.rdbVersion() > target.rdbVersion())
            forms.add(new Form("RESTORE", "负载含目标端无法重编码的高版本值类型（如高版本 stream、带字段过期的 hash）时会阻塞（源端 RDB "
                    + source.rdbVersion() + "、目标端 " + target.rdbVersion() + "；兼容类型与尾部版本号已自动重编码）"));
        forms.sort(Comparator.comparing(Form::command));
        return forms;
    }

    /**
     * Since which release the arguments a target below it refuses exist, by the command name as
     * the target saw it — the form the source propagated, not what the application wrote
     * (ADR-042 §4). It goes into the record of a refusal with an {@code ERR}, so that the reader
     * need not look up whether the {@code SET} refused came from an {@code INCRBYFLOAT}. Empty for
     * a command without such a form.
     */
    public static String parameterVersions(String command) {
        if (command == null)
            return "";
        return PARAMETER_VERSIONS.getOrDefault(command.toUpperCase(Locale.ROOT), "");
    }

    private static final Map<String, String> PARAMETER_VERSIONS = Map.ofEntries(
            Map.entry("SET", "KEEPTTL 6.0 起（INCRBYFLOAT 传播成 SET k <新值> KEEPTTL）；PXAT / EXAT 6.2 起"
                    + "（纯 5 参形式已自动改写，其余组合仍原样转发）；IFEQ / IFNE / IFDEQ / IFDNE 8.4 起"),
            Map.entry("ZADD", "GT / LT 6.2 起"),
            Map.entry("LPOP", "个数参数 6.2 起（7.0 起的源端把带 LEFT 的 LMPOP / BLMPOP 传播成 LPOP k n）"),
            Map.entry("RPOP", "个数参数 6.2 起（7.0 起的源端把带 RIGHT 的 LMPOP / BLMPOP 传播成 RPOP k n）"),
            Map.entry("LMOVE", "LMOVE 6.2 起（BLMOVE 传播成它；仅 RIGHT LEFT 已自动改写成 RPOPLPUSH，其余方向仍原样转发）"),
            Map.entry("COPY", "COPY 6.2 起"),
            Map.entry("ZRANGESTORE", "ZRANGESTORE 6.2 起"),
            Map.entry("GEOSEARCHSTORE", "GEOSEARCHSTORE 6.2 起"),
            Map.entry("XADD", "MINID / LIMIT 6.2 起（NOMKSTREAM 已自动剥离）；KEEPREF / DELREF / ACKED 8.2 起"),
            Map.entry("XTRIM", "MINID / LIMIT 6.2 起；KEEPREF / DELREF / ACKED 8.2 起"),
            Map.entry("PEXPIREAT", "条件参数 NX / XX / GT / LT 7.0 起（7.0 起的源端把 EXPIRE / PEXPIRE / EXPIREAT "
                    + "改写成 PEXPIREAT 再传播，条件原样保留）"),
            Map.entry("XGROUP", "CREATECONSUMER 6.2 起；CREATE / SETID 的 ENTRIESREAD 7.0 起"),
            Map.entry("XSETID", "ENTRIESADDED / MAXDELETEDID 7.0 起"),
            Map.entry("FUNCTION", "FUNCTION LOAD 7.0 起"),
            Map.entry("HPEXPIREAT", "HPEXPIREAT 7.4 起（HEXPIRE / HEXPIREAT / HPEXPIRE / HGETEX 均传播为它）"),
            Map.entry("HPERSIST", "HPERSIST 7.4 起"),
            Map.entry("HSETEX", "HSETEX 8.0 起"),
            Map.entry("XDELEX", "XDELEX 8.2 起"),
            Map.entry("XACKDEL", "XACKDEL 8.2 起"),
            Map.entry("RESTORE", "负载里的 RDB 值类型无法重编码为目标端版本（兼容类型与尾部版本号已自动重编码）"));

    private static int[] v(int major, int minor) {
        return new int[]{major, minor};
    }

    private static boolean atLeast(RdbTarget version, int[] floor) {
        return version.major() > floor[0] || version.major() == floor[0] && version.minor() >= floor[1];
    }

    private static boolean below(RdbTarget version, int[] ceiling) {
        return version.major() < ceiling[0] || version.major() == ceiling[0] && version.minor() < ceiling[1];
    }
}
