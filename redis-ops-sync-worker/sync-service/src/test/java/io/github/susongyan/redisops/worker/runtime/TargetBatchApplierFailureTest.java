package io.github.susongyan.redisops.worker.runtime;

import static org.junit.jupiter.api.Assertions.*;

import io.github.susongyan.redisops.worker.protocol.CommandPlan;
import io.github.susongyan.redisops.worker.protocol.RespValue;
import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** What an incremental batch records when the target fails it (ADR-041 §2), the waits recorded. */
class TargetBatchApplierFailureTest {
    private static final TargetFence FENCE = new TargetFence("epoch", 1, "runtime-1", "worker-1", Instant.EPOCH);
    private static final TargetCheckpoint NEXT = new TargetCheckpoint("epoch", 1, "repl", 5, 0, Instant.EPOCH);
    private static final TargetCommandSession.ControlState NO_CURSOR = new TargetCommandSession.ControlState(
            Optional.of(FENCE), Optional.empty());

    private final List<Duration> waits = new ArrayList<>();
    private final List<String> events = new ArrayList<>();
    private final LeaseGuard leaseGuard = new LeaseGuard(Duration.ZERO);

    TargetBatchApplierFailureTest() {
        leaseGuard.grant(Duration.ofMinutes(5));
    }

    @Test
    void aSessionThatStaysLostAfterEveryRebuildBlocksWithTheLastFailureAsItsCause() {
        IOException lost = new IOException("Connection reset", new SocketException("Broken pipe"));
        AtomicInteger reconnects = new AtomicInteger();
        // The session reopens, and the batch loses it again: until the budget of rebuilds is spent.
        TargetBatchApplier applier = applier(reconnects::incrementAndGet);
        SyncBlockedException blocked = assertThrows(SyncBlockedException.class,
                () -> applier.apply(failing(lost), NEXT, FENCE, leaseGuard));
        assertEquals("BLOCKED_TARGET_UNREACHABLE", blocked.reason());
        assertEquals(TargetBatchApplier.MAX_REBUILDS, reconnects.get());
        assertSame(lost, blocked.getCause());
        assertEquals("INCR_SYNCING: the target could not be reached and the outcome of the batch stays "
                + "unconfirmed <- IOException: Connection reset <- SocketException: Broken pipe",
                FailureDetail.lastError("INCR_SYNCING", blocked));
    }

    @Test
    void aSessionThatCannotBeReopenedBlocksWithTheReconnectFailureAsItsCause() {
        AtomicInteger reconnects = new AtomicInteger();
        TargetBatchApplier applier = applier(() -> {
            reconnects.incrementAndGet();
            throw new ConnectException("Connection refused");
        });
        SyncBlockedException blocked = assertThrows(SyncBlockedException.class,
                () -> applier.apply(failing(new IOException("Connection reset")), NEXT, FENCE, leaseGuard));
        assertEquals("BLOCKED_TARGET_UNREACHABLE", blocked.reason());
        assertEquals(TargetBatchApplier.MAX_REBUILDS, reconnects.get());
        assertInstanceOf(ConnectException.class, blocked.getCause());
        assertEquals("the target session could not be reopened after a lost batch <- ConnectException: "
                + blocked.getCause().getMessage(), FailureDetail.describe(blocked));
        assertFalse(waits.isEmpty());
    }

    @Test
    void aPermanentRefusalBlocksWithTheRefusalAsItsMessageAndTheKeyOnlyInTheEvent() {
        // ADR-040 §6: the key and the server's text belong to the poison event, not to last_error.
        var refused = TargetCommandRejectedException.queueTime(0,
                new CommandPlan.PlannedCommand(-1, List.of("INCR".getBytes(StandardCharsets.US_ASCII),
                        "counter".getBytes(StandardCharsets.US_ASCII))),
                new RespValue.Error("WRONGTYPE Operation against a key holding the wrong kind of value"));
        TargetBatchApplier.Batch batch = new TargetBatchApplier.Batch() {
            @Override
            public int pendingCommands() {
                return 1;
            }

            @Override
            public TargetCommandSession.ControlState readControlState(LeaseGuard leaseGuard) {
                return NO_CURSOR;
            }

            @Override
            public void send(TargetFence fence, LeaseGuard leaseGuard) {
                throw refused;
            }

            @Override
            public void writeCursor(TargetCheckpoint next, LeaseGuard leaseGuard) {
            }
        };
        SyncBlockedException blocked = assertThrows(SyncBlockedException.class,
                () -> applier(() -> {
                }).apply(batch, NEXT, FENCE, leaseGuard));
        assertEquals("BLOCKED_TARGET_COMMAND_REJECTED", blocked.reason());
        assertEquals("the target kept refusing a command of the batch: target rejected INCR at index 0 "
                + "(WRONGTYPE, nothing applied)", FailureDetail.describe(blocked));
        assertFalse(blocked.getMessage().contains("counter"), blocked.getMessage());
        assertFalse(blocked.getMessage().contains("wrong kind"), blocked.getMessage());
        assertEquals(List.of("TARGET_COMMAND_REJECTED key=counter command=INCR error=WRONGTYPE index=0 "
                + "rejected=1"), events);
        assertTrue(waits.isEmpty(), "a permanent refusal is not waited out");
    }

    private TargetBatchApplier applier(TargetBatchApplier.Reconnect reconnect) {
        return new TargetBatchApplier(reconnect, events::add, (duration, guard) -> waits.add(duration));
    }

    /** A batch whose first step — reading the target's control state — fails with {@code error}. */
    private static TargetBatchApplier.Batch failing(IOException error) {
        return new TargetBatchApplier.Batch() {
            @Override
            public int pendingCommands() {
                return 1;
            }

            @Override
            public TargetCommandSession.ControlState readControlState(LeaseGuard leaseGuard) throws IOException {
                throw error;
            }

            @Override
            public void send(TargetFence fence, LeaseGuard leaseGuard) {
            }

            @Override
            public void writeCursor(TargetCheckpoint next, LeaseGuard leaseGuard) {
            }
        };
    }
}
