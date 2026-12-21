package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.CommandPlan;
import io.github.susongyan.redisops.worker.protocol.RespValue;
import io.github.susongyan.redisops.worker.protocol.TargetErrorClass;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class TargetCommandRejectedExceptionTest {
    @Test
    void reportsTheFirstKeyOfMultiKeyCommandsAndNothingForKeylessOnes() {
        assertEquals("a", key("MSET", "a", "1", "b", "2"));
        assertEquals("dest", key("BITOP", "XOR", "dest", "a", "b"));
        assertEquals("a", key("RENAME", "a", "b"));
        assertEquals("dst", key("ZRANGESTORE", "dst", "src", "0", "-1"));
        assertEquals("dst", key("GEORADIUS", "src", "13.3", "38.1", "10", "km", "STORE", "dst"));
        assertEquals("news", key("PUBLISH", "news", "secret-message"));
        assertEquals("", key("FUNCTION", "LOAD", "REPLACE", "#!lua name=secret\nreturn 1"));
        assertEquals("", key("INCR"));
        assertEquals("k", key("SET", "k", "v"));
        var fnErr = TargetCommandRejectedException.execTime(0,
                command("FUNCTION", "LOAD", "REPLACE", "#!lua name=secret\nreturn 1"),
                new RespValue.Error("ERR Error compiling function"));
        assertFalse(fnErr.eventLine().contains("secret"), fnErr.eventLine());
        assertFalse(fnErr.getMessage().contains("secret"), fnErr.getMessage());
        var pubErr = TargetCommandRejectedException.execTime(0,
                command("PUBLISH", "news", "secret-body"),
                new RespValue.Error("ERR failed"));
        assertFalse(pubErr.eventLine().contains("secret-body"), pubErr.eventLine());
        assertFalse(pubErr.getMessage().contains("secret-body"), pubErr.getMessage());
    }

    @Test
    void eventLineCarriesKeyWordIndexAndCountButNoServerText() {
        var wrongtype = TargetCommandRejectedException.execTime(1, command("INCR", "counter"),
                new RespValue.Error("WRONGTYPE Operation against a key holding the wrong kind of value"));
        assertEquals("TARGET_COMMAND_REJECTED key=counter command=INCR error=WRONGTYPE index=1 rejected=1",
                wrongtype.eventLine());
        assertTrue(wrongtype.partial());
        assertEquals(TargetErrorClass.PERMANENT, wrongtype.errorClass());
        assertFalse(wrongtype.getMessage().contains("wrong kind"), wrongtype.getMessage());
        assertEquals("TARGET_COMMAND_REJECTED key=counter command=INCR error=WRONGTYPE index=1 rejected=3",
                wrongtype.withRejected(3).eventLine());
    }

    @Test
    void queueTimeRejectionsAreNeverPartialAndTransientCodesStayTransient() {
        var readonly = TargetCommandRejectedException.queueTime(0, command("INCR", "counter"),
                new RespValue.Error("READONLY You can't write against a read only replica."));
        assertFalse(readonly.partial());
        assertEquals(TargetErrorClass.TRANSIENT, readonly.errorClass());
        assertEquals("target rejected INCR at index 0 (READONLY, nothing applied)", readonly.getMessage());
        // An error code the table has never seen fails closed as permanent.
        var unknown = TargetCommandRejectedException.execTime(0, command("SET", "k", "v"),
                new RespValue.Error("SOMETHINGNEW no table knows this"));
        assertEquals("SOMETHINGNEW", unknown.errorWord());
        assertEquals(TargetErrorClass.PERMANENT, unknown.errorClass());
    }

    @Test
    void messageAndEventNameTheCommandAsTheSourcePropagatedItAndTheNodeThatAnswered() {
        // A 7.0 source turns SETEX into SET ... PXAT; an older target's refusal names SET, the one
        // clue that the form, not the data, is what the target does not know (ADR-040 §6).
        var pxat = TargetCommandRejectedException.execTime(0, command("SET", "k", "v", "PXAT", "1796627543135"),
                new RespValue.Error("ERR syntax error"));
        // An ERR adds the releases the arguments arrived with (ADR-042 §4), behind whatever else
        // the record names: the node, or how much of the batch took effect.
        String versions = "；参数版本：" + TargetCommandRejectedException.parameterVersions("SET", "ERR");
        assertEquals("；参数版本：KEEPTTL 6.0 起（INCRBYFLOAT 传播成 SET k <新值> KEEPTTL）；PXAT / EXAT 6.2 起"
                + "（纯 5 参形式已自动改写，其余组合仍原样转发）；IFEQ / IFNE / IFDEQ / IFDNE 8.4 起", versions);
        assertEquals("SET", pxat.command());
        assertEquals("target rejected SET at index 0 (ERR, after other commands took effect)" + versions,
                pxat.getMessage());
        assertEquals("TARGET_COMMAND_REJECTED key=k command=SET error=ERR index=0 rejected=1 参数版本："
                + TargetCommandRejectedException.parameterVersions("SET", "ERR"), pxat.eventLine());
        // A Cluster node pipeline attributes the refusal to its node: in the event and in the message.
        var onNode = pxat.onNode("127.0.0.1:7511");
        assertEquals("target rejected SET at index 0 (ERR, after other commands took effect, node 127.0.0.1:7511)"
                + versions, onNode.getMessage());
        assertEquals("TARGET_COMMAND_REJECTED key=k command=SET error=ERR index=0 rejected=1"
                + " node=127.0.0.1:7511 参数版本：" + TargetCommandRejectedException.parameterVersions("SET", "ERR"),
                onNode.eventLine());
        assertEquals("SET", pxat.atIndex(4).withRejected(2).command());
        // Beside commands that went through it is partial; alone, or where every command of the
        // batch was refused, nothing took effect.
        assertFalse(pxat.beside(0).partial());
        assertEquals("target rejected SET at index 0 (ERR, nothing applied)" + versions,
                pxat.beside(0).getMessage());
        assertTrue(pxat.beside(1).partial());
        assertEquals("target rejected SET at index 0 (ERR, after other commands took effect)" + versions,
                pxat.beside(2).getMessage());
        // Lower case as some sources propagate Lua effects: kept, it is what the stream said.
        assertEquals("set", TargetCommandRejectedException.execTime(0, command("set", "k", "v"),
                new RespValue.Error("ERR x")).command());
    }

    @Test
    void anErrNamesTheVersionsOfTheArgumentsOnlyWhereAFormHasSome() {
        // Every form the table of ADR-042 §2 lists, under the name the target saw.
        for (String command : List.of("SET", "ZADD", "LPOP", "RPOP", "LMOVE", "COPY", "ZRANGESTORE", "GEOSEARCHSTORE",
                "XADD", "XTRIM", "PEXPIREAT", "RESTORE", "XGROUP", "XSETID", "FUNCTION", "HPEXPIREAT", "HPERSIST",
                "HSETEX", "XDELEX", "XACKDEL"))
            assertFalse(TargetCommandRejectedException.parameterVersions(command, "ERR").isEmpty(), command);
        // 7.0 keeps the condition when it propagates an EXPIRE as PEXPIREAT; a target below 7.0
        // refuses it for the argument count, an ERR, and the record names the option's release.
        var conditional = TargetCommandRejectedException.execTime(0,
                command("PEXPIREAT", "k", "1796709002970", "NX"),
                new RespValue.Error("ERR wrong number of arguments for 'pexpireat' command")).beside(0);
        assertEquals("target rejected PEXPIREAT at index 0 (ERR, nothing applied)；参数版本：条件参数 NX / XX / GT / LT "
                + "7.0 起（7.0 起的源端把 EXPIRE / PEXPIRE / EXPIREAT 改写成 PEXPIREAT 再传播，条件原样保留）",
                conditional.getMessage());
        assertEquals("TARGET_COMMAND_REJECTED key=k command=PEXPIREAT error=ERR index=0 rejected=1 参数版本："
                + "条件参数 NX / XX / GT / LT 7.0 起（7.0 起的源端把 EXPIRE / PEXPIRE / EXPIREAT 改写成 PEXPIREAT "
                + "再传播，条件原样保留）", conditional.eventLine());
        assertEquals(TargetCommandRejectedException.parameterVersions("LPOP", "ERR"),
                TargetCommandRejectedException.parameterVersions("lpop", "ERR"), "the source's case is not relied on");
        // A 7.0 master serves an XREADGROUP ... NOACK that meets a new consumer as one transaction,
        // XGROUP CREATECONSUMER and XGROUP SETID ... ENTRIESREAD; a target before 6.2 refuses both at
        // EXEC. The first is named, both are counted, nothing took effect, and the record names what
        // each argument is.
        var xgroup = TargetCommandRejectedException.execTime(0,
                command("XGROUP", "CREATECONSUMER", "k", "g", "c"),
                new RespValue.Error(
                        "ERR Unknown subcommand or wrong number of arguments for 'CREATECONSUMER'. Try XGROUP HELP."))
                .beside(0).withRejected(2);
        assertEquals("target rejected XGROUP at index 0 (ERR, nothing applied)；参数版本：CREATECONSUMER 6.2 起；"
                + "CREATE / SETID 的 ENTRIESREAD 7.0 起", xgroup.getMessage());
        assertEquals("TARGET_COMMAND_REJECTED key=k command=XGROUP error=ERR index=0 rejected=2"
                + " 参数版本：CREATECONSUMER 6.2 起；CREATE / SETID 的 ENTRIESREAD 7.0 起", xgroup.eventLine());
        assertEquals("ENTRIESADDED / MAXDELETEDID 7.0 起",
                TargetCommandRejectedException.parameterVersions("XSETID", "ERR"));
        // No other error class: OOM, LOADING and the like are not about the arguments.
        assertEquals("", TargetCommandRejectedException.parameterVersions("SET", "OOM"));
        assertEquals("", TargetCommandRejectedException.parameterVersions("SET", "WRONGTYPE"));
        assertEquals("", TargetCommandRejectedException.parameterVersions("SET", ""));
        // A command with no such form.
        assertEquals("", TargetCommandRejectedException.parameterVersions("INCR", "ERR"));
        assertEquals("", TargetCommandRejectedException.parameterVersions("?", "ERR"));
        assertEquals("", TargetCommandRejectedException.parameterVersions(null, "ERR"));
        // The records of a wrong-type poison pill stay as bare as before.
        var wrongtype = TargetCommandRejectedException.execTime(1, command("SET", "k", "v"),
                new RespValue.Error("WRONGTYPE Operation against a key holding the wrong kind of value"));
        assertEquals("target rejected SET at index 1 (WRONGTYPE, after other commands took effect)",
                wrongtype.getMessage());
        assertEquals("TARGET_COMMAND_REJECTED key=k command=SET error=WRONGTYPE index=1 rejected=1",
                wrongtype.eventLine());
    }

    @Test
    void aCommandNameThatIsNotAPlainWordIsReportedAsAQuestionMark() {
        // Only the name goes into records, never arguments: anything that is not a short printable
        // word (binary, a blank, a very long first argument) is not repeated.
        assertEquals("?", name("x".repeat(33), "k"));
        assertEquals("?", name("SET k v", "k"));
        assertEquals("?", name("SET\u0000", "k"));
        assertEquals("?", name("命令", "k"));
        assertEquals("?", name(""));
        assertEquals("HINCRBYFLOAT", name("HINCRBYFLOAT", "k"));
        var odd = TargetCommandRejectedException.execTime(0,
                command(new String(new byte[]{(byte) 0xC3, (byte) 0xA9}, StandardCharsets.UTF_8), "k"),
                new RespValue.Error("ERR x"));
        assertEquals("target rejected ? at index 0 (ERR, after other commands took effect)", odd.getMessage());
        assertEquals("TARGET_COMMAND_REJECTED key=k command=? error=ERR index=0 rejected=1", odd.eventLine());
    }

    @Test
    void longKeyNamesAreTruncatedForTheEvent() {
        String longKey = "k".repeat(300);
        String reported = key("SET", longKey, "v");
        assertEquals(201, reported.length());
        assertTrue(reported.endsWith("…"));
    }

    private static String name(String... args) {
        return TargetCommandRejectedException.execTime(0, command(args), new RespValue.Error("ERR x"))
                .command();
    }

    private static String key(String... args) {
        return TargetCommandRejectedException.execTime(0, command(args), new RespValue.Error("ERR x")).key();
    }

    private static CommandPlan.PlannedCommand command(String... args) {
        return new CommandPlan.PlannedCommand(-1,
                List.of(args).stream().map(arg -> arg.getBytes(StandardCharsets.UTF_8)).toList());
    }
}
