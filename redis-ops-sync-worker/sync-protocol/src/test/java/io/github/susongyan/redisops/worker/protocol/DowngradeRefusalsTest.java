package io.github.susongyan.redisops.worker.protocol;

import static org.junit.jupiter.api.Assertions.*;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The history command → refused form table of {@link DowngradeRefusals}. */
class DowngradeRefusalsTest {
    private static final String[] EVERY_COMMAND = {"SETEX", "PSETEX", "SET", "INCRBYFLOAT", "ZADD", "LPOP", "RPOP",
            "LMPOP", "BLMPOP", "LMOVE", "BLMOVE", "COPY", "XADD", "XTRIM", "EXPIRE", "RESTORE", "XGROUP",
            "XREADGROUP", "XCLAIM", "XSETID"};

    private static Map<String, Long> history(String... commands) {
        Map<String, Long> calls = new LinkedHashMap<>();
        for (String command : commands)
            calls.put(command, 1L);
        return calls;
    }

    private static List<String> names(Map<String, Long> history, String source, String target) {
        return DowngradeRefusals.refused(history, source, target).stream()
                .map(DowngradeRefusals.Form::command).toList();
    }

    @Test
    void a70SourceToA50TargetRefusesEveryRow() {
        // 5.0.7 reads neither the 6.2 nor the 7.0 forms, and its RDB version is the lower.
        assertEquals(List.of("BLMOVE", "BLMPOP", "COPY", "EXPIRE", "INCRBYFLOAT", "LMOVE", "LMPOP", "LPOP",
                "PSETEX", "RESTORE", "RPOP", "SET", "SETEX", "XADD", "XCLAIM", "XGROUP", "XREADGROUP", "XSETID",
                "XTRIM", "ZADD"), names(history(EVERY_COMMAND), "7.0.10", "5.0.7"));
    }

    @Test
    void aConditionalExpireKeepsItsConditionSoTargetsBelow70RefuseIt() {
        // 7.0 propagates EXPIRE k n NX as PEXPIREAT k <ms> NX: the name and the time are rewritten,
        // the option stays (expire.c of 7.0.10, 7.2.17, 7.4.12, 8.2.12); PEXPIREAT below 7.0 takes
        // exactly three arguments.
        String reason = "带 NX / XX / GT / LT 的传播成 PEXPIREAT k <毫秒> <条件>（条件 7.0 起）";
        Map<String, Long> expire = history("EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT");
        List<DowngradeRefusals.Form> forms = List.of(new DowngradeRefusals.Form("EXPIRE", reason),
                new DowngradeRefusals.Form("EXPIREAT", reason), new DowngradeRefusals.Form("PEXPIRE", reason),
                new DowngradeRefusals.Form("PEXPIREAT", reason));
        for (String[] pair : new String[][]{{"7.0.10", "5.0.7"}, {"7.0.10", "6.2.24"}, {"7.2.17", "6.0.20"}})
            assertEquals(forms, DowngradeRefusals.refused(expire, pair[0], pair[1]), pair[0] + " -> " + pair[1]);
        // A 6.2 source has no such option to leave in the stream, and a 7.0 target reads it.
        assertTrue(DowngradeRefusals.refused(expire, "6.2.24", "5.0.7").isEmpty());
        assertTrue(DowngradeRefusals.refused(expire, "7.2.17", "7.0.10").isEmpty());
        assertTrue(DowngradeRefusals.refused(history("EXPIRE"), "7.2.17", "7.0.10").isEmpty());
    }

    @Test
    void theVersionsPickTheRows() {
        Map<String, Long> all = history(EVERY_COMMAND);
        List<String> toA50 = names(all, "7.0.10", "5.0.7");
        assertEquals(toA50, names(all, "7.0.10", "5.0.14"));
        // 6.0 and 6.1 read KEEPTTL; what a 6.2 target reads on top is left below.
        List<String> below62 = List.of("BLMOVE", "BLMPOP", "COPY", "EXPIRE", "LMOVE", "LMPOP", "LPOP", "PSETEX",
                "RESTORE", "RPOP", "SET", "SETEX", "XADD", "XCLAIM", "XGROUP", "XREADGROUP", "XSETID", "XTRIM",
                "ZADD");
        assertEquals(below62, names(all, "7.0.10", "6.0.20"));
        assertEquals(below62, names(all, "7.0.10", "6.1.0"));
        // 6.2 reads every 6.2 form; EXPIRE's option, the 7.0 stream forms and RESTORE's RDB version are left.
        assertEquals(List.of("EXPIRE", "RESTORE", "XCLAIM", "XGROUP", "XREADGROUP", "XSETID"),
                names(all, "7.0.10", "6.2.24"));
        assertEquals(List.of("EXPIRE", "RESTORE", "XCLAIM", "XGROUP", "XREADGROUP", "XSETID"),
                names(all, "7.2.17", "6.2.24"));
        assertEquals(List.of("RESTORE"), names(all, "7.4.12", "7.2.17"));
        assertTrue(names(all, "7.0.10", "7.0.10").isEmpty());
        assertTrue(names(all, "8.0.3", "7.4.12").isEmpty());
        // A 6.2 source has neither the SETEX nor the LMPOP rewrite; XGROUP CREATECONSUMER is 6.2.
        assertEquals(List.of("BLMOVE", "COPY", "INCRBYFLOAT", "LMOVE", "LPOP", "RPOP", "SET", "XADD", "XGROUP",
                "XREADGROUP", "XTRIM", "ZADD"), names(all, "6.2.24", "5.0.14"));
        // 6.0 and earlier only KEEPTTL.
        assertEquals(List.of("INCRBYFLOAT", "SET"), names(all, "6.0.20", "5.0.14"));
        assertTrue(names(all, "5.0.14", "5.0.7").isEmpty());
    }

    @Test
    void setListsEveryFormTheTargetRefusesOnce() {
        String pxat = "带过期的传播成 SET k v PXAT <毫秒>（PXAT 6.2 起；6.2 源端只有应用直接写 EXAT / PXAT 才这样，"
                + "7.0 起 EX / PX 也改写成它）";
        String keepttl = "带 KEEPTTL 的 SET k v KEEPTTL 原样传播（KEEPTTL 6.0 起）";
        Map<String, Long> set = history("SET");
        assertEquals(List.of(new DowngradeRefusals.Form("SET", pxat + "；" + keepttl)),
                DowngradeRefusals.refused(set, "7.0.10", "5.0.7"));
        assertEquals(List.of(new DowngradeRefusals.Form("SET", pxat)),
                DowngradeRefusals.refused(set, "7.0.10", "6.0.20"));
        assertEquals(List.of(new DowngradeRefusals.Form("SET", keepttl)),
                DowngradeRefusals.refused(set, "6.0.20", "5.0.14"));
        // SETEX travels as is before 7.0, and every target reads it.
        assertTrue(DowngradeRefusals.refused(history("SETEX", "PSETEX"), "6.2.24", "5.0.14").isEmpty());
    }

    @Test
    void namesWithoutARowAreNotListed() {
        // Left to the command policy's own report: the worker does not replay them, and no row names them.
        assertTrue(DowngradeRefusals
                .refused(history("SETRANGE", "GETDEL", "ZPOPMIN", "EVAL", "PUBLISH", "ZMPOP"), "7.0.10", "5.0.7")
                .isEmpty());
        // A name nobody called is no risk.
        assertTrue(DowngradeRefusals.refused(Map.of("SET", 0L, "RESTORE", 0L), "7.0.10", "5.0.7").isEmpty());
        assertTrue(DowngradeRefusals.refused(Map.of(), "7.0.10", "5.0.7").isEmpty());
    }

    @Test
    void aStreamConsumerGroupIsARiskFromTheReadsThatPropagateIt() {
        // Since 6.2 a master propagates XGROUP CREATECONSUMER for an XREADGROUP ... NOACK that meets a new
        // consumer; since 7.0 XGROUP SETID key group id ENTRIESREAD n when such a read delivers a new entry, or
        // when an XCLAIM ... LASTID <greater id> claims nothing (t_stream.c of 7.0.10 and 6.2.24). 5.0.7 takes
        // neither; XSETID below 7.0 takes exactly three arguments. So the reads are listed beside XGROUP,
        // although the worker replays neither: the history cannot tell NOACK from the plain form.
        String createConsumer = "XGROUP CREATECONSUMER 原样传播（6.2 起；带 NOACK 的 XREADGROUP 遇到新消费者，或应用直接写），"
                + "目标端回 unknown subcommand";
        String entriesRead = "CREATE / SETID 带 ENTRIESREAD 的原样传播（7.0 起；带 NOACK 的 XREADGROUP 读到新条目、带 LASTID "
                + "的 XCLAIM 没认领到条目时源端自己传播，或应用直接写），目标端回 unknown subcommand";
        String xsetid = "带 ENTRIESADDED / MAXDELETEDID 的原样传播（7.0 起），参数个数错误";
        Map<String, Long> stream = history("XGROUP", "XREADGROUP", "XCLAIM", "XSETID");
        assertEquals(List.of(new DowngradeRefusals.Form("XCLAIM", entriesRead),
                new DowngradeRefusals.Form("XGROUP", createConsumer + "；" + entriesRead),
                new DowngradeRefusals.Form("XREADGROUP", createConsumer + "；" + entriesRead),
                new DowngradeRefusals.Form("XSETID", xsetid)), DowngradeRefusals.refused(stream, "7.0.10", "5.0.7"));
        // 6.2 has CREATECONSUMER but no ENTRIESREAD: its streamPropagateGroupID has five arguments.
        assertEquals(List.of(new DowngradeRefusals.Form("XGROUP", createConsumer),
                new DowngradeRefusals.Form("XREADGROUP", createConsumer)),
                DowngradeRefusals.refused(stream, "6.2.24", "5.0.7"));
        assertEquals(List.of(new DowngradeRefusals.Form("XGROUP", createConsumer),
                new DowngradeRefusals.Form("XREADGROUP", createConsumer)),
                DowngradeRefusals.refused(stream, "6.2.24", "6.0.20"));
        // 6.0 propagates XCLAIM alone for a read; DELCONSUMER is 5.0.
        assertTrue(DowngradeRefusals.refused(stream, "6.0.20", "5.0.7").isEmpty());
        assertEquals(List.of(new DowngradeRefusals.Form("XCLAIM", entriesRead),
                new DowngradeRefusals.Form("XGROUP", entriesRead),
                new DowngradeRefusals.Form("XREADGROUP", entriesRead),
                new DowngradeRefusals.Form("XSETID", xsetid)), DowngradeRefusals.refused(stream, "7.0.10", "6.2.24"));
        assertTrue(DowngradeRefusals.refused(stream, "7.0.10", "7.0.10").isEmpty());
        assertTrue(DowngradeRefusals.refused(stream, "8.2.12", "7.4.12").isEmpty());
        // Since 7.0 INFO commandstats reports container commands per subcommand (cmdstat_xgroup|create
        // -> "XGROUP CREATE"), never as bare "XGROUP" (server.c, genRedisInfoStringCommandStats). Each
        // subcommand matches only its own row, and DELCONSUMER / DESTROY / HELP stay out.
        Map<String, Long> sevenSubcommands = history("XGROUP CREATE", "XGROUP SETID", "XGROUP CREATECONSUMER",
                "XGROUP DELCONSUMER", "XGROUP DESTROY", "XGROUP HELP");
        assertEquals(List.of(new DowngradeRefusals.Form("XGROUP CREATE", entriesRead),
                new DowngradeRefusals.Form("XGROUP CREATECONSUMER", createConsumer),
                new DowngradeRefusals.Form("XGROUP SETID", entriesRead)),
                DowngradeRefusals.refused(sevenSubcommands, "7.0.10", "5.0.7"));
        assertEquals(List.of(new DowngradeRefusals.Form("XGROUP CREATE", entriesRead),
                new DowngradeRefusals.Form("XGROUP SETID", entriesRead)),
                DowngradeRefusals.refused(sevenSubcommands, "7.0.10", "6.2.24"));
        assertTrue(DowngradeRefusals.refused(sevenSubcommands, "7.0.10", "7.0.10").isEmpty());
    }

    @Test
    void restoreFollowsTheRdbVersions() {
        assertEquals(List.of(new DowngradeRefusals.Form("RESTORE", "负载尾部的 RDB 版本（源端 10、目标端 9）或值类型目标端拒绝")),
                DowngradeRefusals.refused(Map.of("RESTORE", 2L), "7.0.10", "6.2.24"));
        assertTrue(DowngradeRefusals.refused(Map.of("RESTORE", 2L), "6.2.24", "5.0.14").isEmpty());
        assertTrue(DowngradeRefusals.refused(Map.of("RESTORE", 2L), "8.4.1", "7.4.12").isEmpty());
        assertFalse(DowngradeRefusals.refused(Map.of("RESTORE", 2L), "7.4.12", "7.2.17").isEmpty());
    }

    @Test
    void parameterVersionsFollowTheNameTheTargetSaw() {
        assertEquals("KEEPTTL 6.0 起；PXAT / EXAT 6.2 起（7.0 起的源端把 SETEX、SET … EX/PX "
                + "改写成 PXAT 再传播）", DowngradeRefusals.parameterVersions("SET"));
        assertEquals("个数参数 6.2 起（7.0 起的源端把带 LEFT 的 LMPOP / BLMPOP 传播成 LPOP k n）",
                DowngradeRefusals.parameterVersions("lpop"));
        // Every form a target refuses (the table above) has its versions, by the name the target saw.
        for (String seen : List.of("SET", "ZADD", "LPOP", "RPOP", "LMOVE", "COPY", "XADD", "XTRIM", "PEXPIREAT",
                "RESTORE", "XGROUP", "XSETID"))
            assertFalse(DowngradeRefusals.parameterVersions(seen).isEmpty(), seen);
        // What the application wrote is not what the target saw: nothing under those names.
        for (String written : List.of("SETEX", "PSETEX", "INCRBYFLOAT", "LMPOP", "BLMPOP", "BLMOVE", "EXPIRE",
                "XREADGROUP", "XCLAIM"))
            assertEquals("", DowngradeRefusals.parameterVersions(written), written);
        assertEquals("条件参数 NX / XX / GT / LT 7.0 起（7.0 起的源端把 EXPIRE / PEXPIRE / EXPIREAT 改写成 "
                + "PEXPIREAT 再传播，条件原样保留）", DowngradeRefusals.parameterVersions("pexpireat"));
        assertEquals("CREATECONSUMER 6.2 起；CREATE / SETID 的 ENTRIESREAD 7.0 起",
                DowngradeRefusals.parameterVersions("xgroup"));
        assertEquals("ENTRIESADDED / MAXDELETEDID 7.0 起", DowngradeRefusals.parameterVersions("XSETID"));
        assertEquals("", DowngradeRefusals.parameterVersions("INCR"));
        assertEquals("", DowngradeRefusals.parameterVersions("?"));
        assertEquals("", DowngradeRefusals.parameterVersions(null));
    }

    @Test
    void versionsOutsideTheCertifiedRangeAreRefused() {
        assertThrows(IllegalArgumentException.class, () -> DowngradeRefusals.refused(Map.of(), "9.0.0", "5.0.7"));
        assertThrows(IllegalArgumentException.class, () -> DowngradeRefusals.refused(Map.of(), "7.0.10", "4.0.14"));
    }
}
