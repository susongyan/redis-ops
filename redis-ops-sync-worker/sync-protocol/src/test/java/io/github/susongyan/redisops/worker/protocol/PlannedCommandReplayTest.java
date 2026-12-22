package io.github.susongyan.redisops.worker.protocol;

import io.github.susongyan.redisops.worker.protocol.CommandPlan.PlannedCommand;
import io.github.susongyan.redisops.worker.protocol.CommandPlan.PlannedCommand.ReplayFamily;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

import static io.github.susongyan.redisops.worker.protocol.CommandPlan.PlannedCommand.ReplayFamily.*;
import static org.junit.jupiter.api.Assertions.*;

class PlannedCommandReplayTest {
    @Test
    void classifiesOneKeyWritesByTheTypeTheyCanRecreate() {
        expect(STRING, "SET k v", "set k v exat 1700000000", "SET k v PXAT 1700000000123");
        expect(HASH, "HSET k f v", "HMSET k f v g w", "hdel k f g");
        expect(SET, "SADD k a b", "SREM k a");
        expect(ZSET, "ZADD k 1 m", "zadd k -1.5e3 x +inf y -inf z", "ZADD k .25 NX", "ZREM k a b");
        expect(GENERIC, "DEL k", "unlink k", "PERSIST k");
        assertTrue(command("SET k v").isPlainSet());
        assertFalse(command("SET k v EXAT 1700000000").isPlainSet());
    }

    @Test
    void conditionalRelativeAndOrderSensitiveFormsStayOnTheOrdinaryBatchPath() {
        expect(NONE, "SET k v EX 30", "SET k v PX 5", "SET k v NX", "SET k v XX PXAT 1700000000123",
                "SET k v KEEPTTL", "SET k v GET", "SET k v XX GET", "SETEX k 1 v", "PEXPIRE k 100",
                "ZADD k NX 1 m", "ZADD k XX INCR 1 m", "ZADD k GT CH 1 m", "ZADD k LT 1 m",
                "HSETNX k f v", "HINCRBY k f 1", "INCR k", "LPUSH k v", "APPEND k v", "ZINCRBY k 1 m",
                "DEL k j", "UNLINK k j", "MSET k v", "MULTI", "EXEC", "FUNCTION LOAD body");
        var set = command("SET k v");
        for (int slot : List.of(-1, CommandPlan.ALL_MASTERS_SLOT))
            assertEquals(NONE, set.withArguments(slot, set.arguments()).replayFamily());
    }

    @Test
    void standaloneDeadlinesCannotBeReplayedPastAPersistOrAnExtension() {
        // Once the earlier deadline passes, replaying it would erase the value before PERSIST.
        expect(NONE, "EXPIREAT k 1700000000", "PEXPIREAT k 1700000000123", "EXPIREAT k 1700000000 GT");
        var plan = new CommandPlan(CommandPlan.Disposition.APPLY, List.of(command("SET k v EX 30")), null);
        var modern = new RelativeExpiryRewriter(true, true).rewrite(plan, 1_700_000_000_000L).plan();
        assertEquals(List.of(STRING), modern.commands().stream().map(PlannedCommand::replayFamily).toList());
        var split = new RelativeExpiryRewriter(true, false).rewrite(plan, 1_700_000_000_000L).plan();
        assertEquals(List.of(STRING, NONE), split.commands().stream().map(PlannedCommand::replayFamily).toList());
    }

    @Test
    void malformedArgumentsDoNotOpenAWindow() {
        expect(NONE, "SET k", "SET k v EXAT -1", "SET k v PXAT 0", "SET k v EXAT 9223372036854775807",
                "SET k v PXAT 9223372036854775808", "SET k v EXAT invalid", "HSET k f", "HMSET k f v g",
                "HDEL k", "SADD k", "SREM k", "ZADD k 1", "ZADD k 1 m NaN n", "ZREM k", "PERSIST k j");
    }

    private static void expect(ReplayFamily family, String... forms) {
        for (String form : forms)
            assertEquals(family, command(form).replayFamily(), form);
    }

    private static PlannedCommand command(String form) {
        return new PlannedCommand(12, Arrays.stream(form.split(" "))
                .map(token -> token.getBytes(StandardCharsets.US_ASCII)).toList(), 123);
    }
}
