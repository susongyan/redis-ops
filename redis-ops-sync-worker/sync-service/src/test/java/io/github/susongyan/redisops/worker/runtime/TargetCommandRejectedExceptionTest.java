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
        assertEquals("", key("INCR"));
        assertEquals("k", key("SET", "k", "v"));
    }

    @Test
    void eventLineCarriesKeyWordIndexAndCountButNoServerText() {
        var wrongtype = TargetCommandRejectedException.execTime(1, command("INCR", "counter"),
                new RespValue.Error("WRONGTYPE Operation against a key holding the wrong kind of value"));
        assertEquals("TARGET_COMMAND_REJECTED key=counter error=WRONGTYPE index=1 rejected=1",
                wrongtype.eventLine());
        assertTrue(wrongtype.partial());
        assertEquals(TargetErrorClass.PERMANENT, wrongtype.errorClass());
        assertFalse(wrongtype.getMessage().contains("wrong kind"), wrongtype.getMessage());
        assertEquals("TARGET_COMMAND_REJECTED key=counter error=WRONGTYPE index=1 rejected=3",
                wrongtype.withRejected(3).eventLine());
    }

    @Test
    void queueTimeRejectionsAreNeverPartialAndTransientCodesStayTransient() {
        var readonly = TargetCommandRejectedException.queueTime(0, command("INCR", "counter"),
                new RespValue.Error("READONLY You can't write against a read only replica."));
        assertFalse(readonly.partial());
        assertEquals(TargetErrorClass.TRANSIENT, readonly.errorClass());
        assertEquals("target rejected command at index 0 (READONLY, nothing applied)", readonly.getMessage());
        // An error code the table has never seen fails closed as permanent.
        var unknown = TargetCommandRejectedException.execTime(0, command("SET", "k", "v"),
                new RespValue.Error("SOMETHINGNEW no table knows this"));
        assertEquals("SOMETHINGNEW", unknown.errorWord());
        assertEquals(TargetErrorClass.PERMANENT, unknown.errorClass());
    }

    @Test
    void longKeyNamesAreTruncatedForTheEvent() {
        String longKey = "k".repeat(300);
        String reported = key("SET", longKey, "v");
        assertEquals(201, reported.length());
        assertTrue(reported.endsWith("…"));
    }

    private static String key(String... args) {
        return TargetCommandRejectedException.execTime(0, command(args), new RespValue.Error("ERR x")).key();
    }

    private static CommandPlan.PlannedCommand command(String... args) {
        return new CommandPlan.PlannedCommand(-1,
                List.of(args).stream().map(arg -> arg.getBytes(StandardCharsets.UTF_8)).toList());
    }
}
