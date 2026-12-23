package io.github.susongyan.redisops.platform.application.sync;

import io.github.susongyan.redisops.platform.domain.sync.SyncDispatchRepository;
import io.github.susongyan.redisops.platform.domain.sync.SyncDispatchRepository.Request;
import io.github.susongyan.redisops.platform.domain.sync.SyncDispatchRepository.Worker;
import io.github.susongyan.redisops.platform.domain.sync.SyncRepository;
import io.github.susongyan.redisops.platform.domain.sync.SyncTaskEvent;
import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class SyncDispatchServiceTest {
    private final SyncDispatchRepository store = mock(SyncDispatchRepository.class);
    private final SyncRepository tasks = mock(SyncRepository.class);
    private final SyncDispatchService service = new SyncDispatchService(store, tasks, 60, 30);
    private static final Instant BEAT = Instant.parse("2026-01-01T00:00:00Z");
    private final Worker a = new Worker("a", "a-process", 2, 1, 1, BEAT);
    private final Worker b = new Worker("b", "b-process", 1, 1, 0, BEAT);
    private final Map<Long, String> sent = new LinkedHashMap<>();

    private void run(List<Worker> workers, Request... pending) {
        when(store.lockDispatcher()).thenReturn(Optional.of(1));
        when(store.workers(60)).thenReturn(workers);
        when(store.pending(60)).thenReturn(List.of(pending));
        when(store.assign(any(), any(Worker.class), eq(30L), eq(60L))).thenAnswer(call -> {
            Request item = call.getArgument(0);
            sent.put(item.taskId(), call.getArgument(1, Worker.class).owner());
            return 1;
        });
        assertEquals(service.dispatch(), sent.size());
    }

    private static Request request(long id, String action, String manual, String runtime, boolean live) {
        return new Request(id, 0, action.equals("RECOVER") ? null : id, action, false, manual, runtime,
                live, live, null, null, null, false, BEAT.minusSeconds(1));
    }

    @Test
    void waitingReasonIsVisibleOnceUntilItChanges() {
        Request waiting = request(7, "SYNC_PRECHECK", null, null, false);
        run(List.of(), waiting);
        String reason = "SYNC_DISPATCH_WAIT action=SYNC_PRECHECK jobId=7 没有上报有效心跳及容量的 Worker";
        when(tasks.findEvents(7, 0, 1))
                .thenReturn(List.of(new SyncTaskEvent(1L, 7, null, null, "sync:platform", reason, null)));
        run(List.of(), waiting);
        verify(tasks).appendTaskEvent(7L, "sync:platform", reason);
        run(List.of(a), request(1, "SYNC_PRECHECK", null, null, false), waiting);
        verify(tasks).appendTaskEvent(eq(7L), eq("sync:platform"), contains("等待空闲预检槽位"));
    }

    @Test
    void anotherPlatformOwnsThisTick() {
        when(store.lockDispatcher()).thenReturn(Optional.empty());
        assertEquals(0, service.dispatch());
        verify(store).lockDispatcher();
        verifyNoMoreInteractions(store);
    }

    @Test
    void accountsForRunningAndAlreadyReservedTasksBeforeChoosingByUtilization() {
        run(List.of(a, b), request(1, "SYNC_START", null, null, false), request(2, "SYNC_START", null, null, false),
                new Request(3, 1, 3L, "SYNC_START", false, null, null, false, false, a.owner(), "CONTROL", 3L, true,
                        null),
                request(4, "SYNC_PRECHECK", null, null, false), request(5, "SYNC_PRECHECK", null, null, false),
                request(6, "SYNC_PRECHECK", null, null, false));
        assertEquals(Map.of(1L, b.owner(), 4L, a.owner(), 5L, b.owner()), sent);
    }

    @Test
    void liveControlKeepsItsSlotEvenWhenTheReservationExpires() {
        run(List.of(a, b),
                new Request(1, 1, 10L, "SYNC_PRECHECK", true, null, null, false, false, a.owner(), "CONTROL", 10L,
                        false, null),
                request(2, "SYNC_PRECHECK", "a", null, false), request(3, "SYNC_START", "a", null, false),
                request(4, "SYNC_PRECHECK", null, null, false));
        assertEquals(Map.of(3L, a.owner(), 4L, b.owner()), sent);
    }

    @Test
    void distinctJobsOnOneTaskCannotReuseEachOthersReservations() {
        run(List.of(a, b),
                new Request(1, 1, 10L, "SYNC_START", false, null, null, false, false, a.owner(), "CONTROL", 9L, true,
                        null),
                new Request(2, 1, null, "RECOVER", false, null, a.owner(), false, false, a.owner(), "CONTROL", 8L,
                        false, BEAT.minusSeconds(1)));
        assertEquals(Map.of(1L, b.owner(), 2L, a.owner()), sent);
    }

    @Test
    void expiredOwnerWithoutLaterHeartbeatIsOnlyAFallback() {
        var quiet = new Worker(a.name(), a.owner(), 2, 1, 0, BEAT.minusSeconds(1));
        run(List.of(quiet, b), request(1, "RECOVER", null, a.owner(), false),
                request(2, "RECOVER", null, a.owner(), false));
        assertEquals(Map.of(1L, b.owner(), 2L, quiet.owner()), sent);
    }

    @Test
    void recoveryFavorsRestartedInstanceWithRoomAndFallsBackOnceItFills() {
        String old = "a-" + UUID.randomUUID();
        run(List.of(a, b), request(1, "RECOVER", null, old, false), request(2, "RECOVER", null, old, false));
        assertEquals(Map.of(1L, a.owner(), 2L, b.owner()), sent);
    }

    @Test
    void expiredOrDeadProcessGrantDoesNotStrandTheJob() {
        run(List.of(a, b),
                new Request(1, 1, 11L, "SYNC_START", false, null, null, false, false, b.owner(), "CONTROL", 11L, false,
                        null),
                new Request(2, 1, 12L, "SYNC_START", false, null, null, false, false, "dead", "CONTROL", 12L, true,
                        null));
        assertEquals(Map.of(1L, a.owner(), 2L, b.owner()), sent);
    }

    @ParameterizedTest
    @ValueSource(strings = {"SYNC_RATE_LIMIT", "SYNC_PAUSE", "SYNC_CANCEL", "SYNC_FINISH", "SYNC_RESUME",
            "SYNC_RESTART_FULL"})
    void runtimeControlsGoToTheirOwnerAtCapacity(String action) {
        var full = new Worker(a.name(), a.owner(), 1, 1, 1, BEAT);
        run(List.of(full, b), request(1, action, "b", a.owner(), true), request(2, action, null, "still-leased", true));
        assertEquals(Map.of(1L, a.owner()), sent);
    }

    @Test
    void controlDoesNotConsumeAnotherTaskSlotAndManualSelectionIsNotBypassed() {
        run(List.of(a, b), request(1, "SYNC_PAUSE", null, a.owner(), true), request(2, "SYNC_START", "a", null, false),
                request(3, "SYNC_START", "a", null, false), request(4, "SYNC_START", null, null, false));
        assertEquals(Map.of(1L, a.owner(), 2L, a.owner(), 4L, b.owner()), sent);
    }

    @Test
    void saturationDoesNotBlockControlOfAnExpiredRuntime() {
        run(List.of(new Worker("a", a.owner(), 1, 1, 1, BEAT)), request(1, "SYNC_START", null, null, false),
                request(2, "SYNC_CANCEL", null, "expired", false), request(3, "SYNC_PRECHECK", null, null, false));
        assertEquals(Map.of(2L, a.owner(), 3L, a.owner()), sent);
    }
}
