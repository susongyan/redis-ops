package io.github.susongyan.redisops.worker.runtime;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

class TargetCheckpointTest {
    @Test
    void roundTripsBinarySafeCheckpointFields() {
        var checkpoint = new TargetCheckpoint("epoch-1", 8, "repl-id", 1234, 2,
                Instant.ofEpochMilli(5678));
        assertEquals(checkpoint, TargetCheckpoint.decode(checkpoint.encode()));
    }

    @Test
    void rejectsForeignReservedKeyContent() {
        // ADR-040 §2: a value this worker cannot decode blocks on the reserved namespace, so the
        // keys survive for an operator instead of being purged by a FAILED cleanup.
        var blocked = assertThrows(SyncBlockedException.class,
                () -> TargetCheckpoint.decode("business".getBytes()));
        assertEquals("BLOCKED_RESERVED_NAMESPACE", blocked.reason());
    }
}
