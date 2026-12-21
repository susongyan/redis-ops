package io.github.susongyan.redisops.worker.protocol;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The record of a command the worker refused to plan names the argument count, not the arguments (ADR-042 §4). */
class ReplicationCommandTest {

    private static ReplicationCommand command(String... arguments) {
        return new ReplicationCommand(arguments[0],
                List.of(arguments).stream().map(arg -> arg.getBytes(StandardCharsets.UTF_8)).toList(), 10, 20);
    }

    @Test
    void theArgumentCountDoesNotCountTheName() {
        assertEquals(" (3 arguments)", command("SETRANGE", "k", "0", "v").argumentCountLabel());
        assertEquals(" (1 argument)", command("PUBLISH", "channel").argumentCountLabel());
        // The name alone, or nothing at all.
        assertEquals(" (0 arguments)", command("FLUSHALL").argumentCountLabel());
        assertEquals(" (0 arguments)", new ReplicationCommand("PING", List.of(), 0, 1).argumentCountLabel());
    }

    @Test
    void theLabelCarriesNoArgument() {
        var blocked = command("SETRANGE", "secret-key", "0", "secret-value");
        assertEquals(" (3 arguments)", blocked.argumentCountLabel());
        assertFalse(blocked.argumentCountLabel().contains("secret"));
        assertFalse(blocked.argumentCountLabel().contains("key"));
    }
}
