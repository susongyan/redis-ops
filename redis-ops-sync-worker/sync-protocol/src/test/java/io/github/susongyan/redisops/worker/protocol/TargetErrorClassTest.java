package io.github.susongyan.redisops.worker.protocol;

import org.junit.jupiter.api.Test;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class TargetErrorClassTest {
    @Test
    void transientCodesCoverFailoverMemoryAndTopology() {
        for (String code : List.of("OOM", "READONLY", "CLUSTERDOWN", "MISCONF", "NOREPLICAS", "MASTERDOWN",
                "LOADING", "MOVED", "ASK", "TRYAGAIN", "BUSY"))
            assertEquals(TargetErrorClass.TRANSIENT, TargetErrorClass.of(code), code);
    }

    @Test
    void permanentCodesCoverDataAndSyntaxProblems() {
        for (String code : List.of("WRONGTYPE", "ERR", "EXECABORT", "NOAUTH", "NOPERM", "NOSCRIPT", "CROSSSLOT",
                "BUSYKEY", "SYNTAX", "UNKNOWN_COMMAND", "SOMETHINGNEW"))
            assertEquals(TargetErrorClass.PERMANENT, TargetErrorClass.of(code), code);
    }

    @Test
    void classifiesByTheFirstWordOfTheWholeErrorText() {
        assertEquals(TargetErrorClass.TRANSIENT,
                TargetErrorClass.of("OOM command not allowed when used memory > 'maxmemory'."));
        assertEquals(TargetErrorClass.PERMANENT,
                TargetErrorClass.of("WRONGTYPE Operation against a key holding the wrong kind of value"));
        assertEquals(TargetErrorClass.PERMANENT, TargetErrorClass.of("ERR Bad data format"));
        assertEquals(TargetErrorClass.PERMANENT, TargetErrorClass.of(""));
    }

    @Test
    void classificationIgnoresCaseAndSurroundingSpace() {
        assertEquals(TargetErrorClass.TRANSIENT,
                TargetErrorClass.of("  readonly You can't write against a read only replica. "));
    }

    @Test
    void errorWordIsExtractedOnlyFromErrorReplies() {
        assertEquals("WRONGTYPE", TargetErrorClass
                .errorWord(new RespValue.Error("WRONGTYPE Operation against a key holding the wrong kind of value"))
                .orElseThrow());
        assertEquals("MOVED",
                TargetErrorClass.errorWord(new RespValue.Error("MOVED 3999 127.0.0.1:6391")).orElseThrow());
        assertTrue(TargetErrorClass.errorWord(new RespValue.Simple("OK")).isEmpty());
        assertTrue(TargetErrorClass.errorWord(new RespValue.IntegerValue(1)).isEmpty());
        assertTrue(TargetErrorClass.errorWord(RespValue.NullValue.INSTANCE).isEmpty());
        assertTrue(TargetErrorClass.errorWord(new RespValue.Error("   ")).isEmpty());
    }

    @Test
    void replyClassificationMatchesItsWordAndNonErrorsArePermanent() {
        assertEquals(TargetErrorClass.TRANSIENT, TargetErrorClass.of(new RespValue.Error("CLUSTERDOWN")));
        assertEquals(TargetErrorClass.PERMANENT, TargetErrorClass.of(new RespValue.Error("ERR unknown command")));
        assertEquals(TargetErrorClass.PERMANENT, TargetErrorClass.of(new RespValue.Simple("OK")));
    }
}
