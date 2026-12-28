package io.github.susongyan.redisops.worker.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncExecutionPort;
import io.github.susongyan.redisops.worker.protocol.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.springframework.test.util.ReflectionTestUtils;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ClusterTransactionExecutionTest {
    @Test
    void pauseWaitsForTheLastRdbCheckpointBeforeDecidingToDetach(@TempDir Path directory) throws Exception {
        try (var fixture = new Fixture(directory);
                var threads = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            fixture.registerChannel();
            var active = (java.util.concurrent.atomic.AtomicInteger) ReflectionTestUtils.getField(fixture.runner,
                    "activeApplies");
            active.incrementAndGet();
            var pause = threads.submit(fixture.runner::pause);
            try {
                long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                while (!"PAUSING".equals(fixture.runner.phase()) && System.nanoTime() < deadline)
                    Thread.sleep(10);
                assertEquals("PAUSING", fixture.runner.phase());
                ReflectionTestUtils.setField(fixture.channel, "incremental", true);
                ReflectionTestUtils.setField(fixture.channel, "persisted", 42L);
                ((java.util.concurrent.atomic.AtomicLong) ReflectionTestUtils.getField(fixture.channel, "applied"))
                        .set(42);
                ReflectionTestUtils.setField(fixture.channel, "pipeline",
                        java.util.concurrent.CompletableFuture.completedFuture(null));
            } finally {
                active.decrementAndGet();
            }
            pause.get(5, java.util.concurrent.TimeUnit.SECONDS);
            assertFalse(fixture.runner.pausedDuringFull());
            assertEquals(true, ReflectionTestUtils.getField(fixture.channel, "disconnecting"));
        }
    }

    @Test
    void mixedStagePauseCannotConfirmAnUnknownIncrementalWrite(@TempDir Path directory) throws Exception {
        try (var full = new Fixture(directory); var incremental = new Fixture(directory)) {
            full.registerChannel();
            full.channels().add(incremental.channel);
            ReflectionTestUtils.setField(incremental.channel, "incremental", true);
            ReflectionTestUtils.setField(ReflectionTestUtils.getField(incremental.channel, "outage"),
                    "unconfirmed", true);
            var failed = assertThrows(SyncBlockedException.class, full.runner::pause);
            assertEquals("BLOCKED_PAUSE_UNCONFIRMED", failed.reason());
            assertNotEquals("PAUSED", full.runner.phase());
        }
    }

    @Test
    void sourceTransactionAcrossBatchesIsOneRoutedCommit(@TempDir Path directory) throws Exception {
        try (var fixture = new Fixture(directory)) {
            fixture.apply(command(1, "MULTI"), command(2, "INCR", "{biz}:a"));
            verifyNoInteractions(fixture.target);
            fixture.apply(command(3, "INCR", "{biz}:b"), command(4, "EXEC"));
            var checkpoint = ArgumentCaptor.forClass(TargetCheckpoint.class);
            verify(fixture.target).apply(argThat(commands -> commands.size() == 2
                    && commands.stream().allMatch(c -> c.slot() == RedisSlot.of("{biz}:a"))), checkpoint.capture(),
                    any(), any());
            assertEquals(4, checkpoint.getValue().appliedOffset());
        }
    }
    @Test
    void sourcePingDefersTheCursorUntilFlushed(@TempDir Path directory) throws Exception {
        try (var fixture = new Fixture(directory)) {
            // A batch without a target command (the source's idle PING) advances in memory only.
            fixture.apply(command(7, "PING"));
            verifyNoInteractions(fixture.target);
            var applied = (java.util.concurrent.atomic.AtomicLong) ReflectionTestUtils.getField(fixture.channel,
                    "applied");
            assertEquals(7, applied.get());
            assertEquals(-1L, ((Long) ReflectionTestUtils.getField(fixture.channel, "persisted")).longValue());
            // The spool is pruned only through the persisted offset: nothing has been persisted.
            verify(fixture.spool).pruneCommandsThrough(-1L);

            // The flush is one cursor-only apply at the deferred offset, and the spool is pruned to it.
            ReflectionTestUtils.invokeMethod(fixture.channel, "flushDeferredCursor");
            var checkpoint = ArgumentCaptor.forClass(TargetCheckpoint.class);
            verify(fixture.target).apply(argThat(List::isEmpty), checkpoint.capture(), any(), any());
            assertEquals(7, checkpoint.getValue().appliedOffset());
            assertEquals(7L, ((Long) ReflectionTestUtils.getField(fixture.channel, "persisted")).longValue());
            verify(fixture.spool).pruneCommandsThrough(7L);
            verifyNoMoreInteractions(fixture.spool);
        }
    }

    @Test
    void crossSlotTransactionIsBlockedBeforeAnyRouting(@TempDir Path directory) throws Exception {
        try (var fixture = new Fixture(directory)) {
            var blocked = assertThrows(SyncBlockedException.class, () -> fixture.apply(command(1, "MULTI"),
                    command(2, "INCR", "{a}:x"), command(3, "INCR", "{b}:x"), command(4, "EXEC")));
            assertEquals("BLOCKED_TRANSACTION_CROSS_SLOT", blocked.reason());
            verifyNoInteractions(fixture.target);
        }
    }

    @Test
    void ordinaryBatchUsesPipelineCountAcrossLargeValuesAndPreservesSelectDatabase(@TempDir Path directory)
            throws Exception {
        try (var fixture = new Fixture(directory, ReplicationLimits.defaults(), 100)) {
            String medium = "m".repeat(1024 * 1024);
            String huge = "h".repeat(1280 * 1024);
            fixture.apply(
                    command(1, "SET", "{s}:a", medium),
                    command(2, "SET", "{s}:b", medium),
                    command(3, "SELECT", "1"),
                    command(4, "SET", "{s}:db1", medium),
                    command(5, "SELECT", "0"),
                    command(6, "SET", "{s}:c", medium),
                    command(7, "SET", "{s}:big", huge),
                    command(8, "SELECT", "2"),
                    command(9, "SET", "{s}:db2", "ignored"));
            assertEquals(2, ((Integer) ReflectionTestUtils.getField(fixture.channel, "sourceDatabase")).intValue());
            fixture.apply(command(10, "SET", "{s}:still-db2", "ignored"));

            // Exercise expanded-count sub-batching with a 4-slot DEL (> maxCommands=3).
            when(fixture.task.incrementalApplyPipelineSize()).thenReturn(3);
            List<String> distinctSlotKeys = distinctSlotKeys(4);
            fixture.apply(
                    command(11, "SELECT", "0"),
                    command(12, "SET", "{s}:pre", "1"),
                    command(13, "DEL", distinctSlotKeys.get(0), distinctSlotKeys.get(1), distinctSlotKeys.get(2),
                            distinctSlotKeys.get(3)),
                    command(14, "SET", "{s}:post", "2"));

            @SuppressWarnings("unchecked")
            ArgumentCaptor<List<CommandPlan.PlannedCommand>> batches = ArgumentCaptor.forClass(List.class);
            var checkpoints = ArgumentCaptor.forClass(TargetCheckpoint.class);
            verify(fixture.target, times(4)).apply(batches.capture(), checkpoints.capture(), any(), any());

            assertEquals(List.of(4, 1, 4, 1),
                    batches.getAllValues().stream().map(List::size).toList());
            assertEquals(List.of(9L, 12L, 13L, 14L),
                    checkpoints.getAllValues().stream().map(TargetCheckpoint::appliedOffset).toList());
            assertEquals(List.of(2, 0, 0, 0),
                    checkpoints.getAllValues().stream().map(TargetCheckpoint::sourceDatabase).toList());
        }
    }

    @Test
    void transactionLimitAssemblyExceptionMapsToBlockedReasonWithSafeDetail(@TempDir Path directory) throws Exception {
        ReplicationLimits strictTxn = new ReplicationLimits(128 * 1024 * 1024, 1_048_576, 2, 1024L);
        try (var fixture = new Fixture(directory, strictTxn, 100)) {
            var blocked = assertThrows(SyncBlockedException.class, () -> fixture.apply(
                    command(1, "MULTI"),
                    command(2, "INCR", "{biz}:secret1"),
                    command(3, "INCR", "{biz}:secret2"),
                    command(4, "INCR", "{biz}:secret3"),
                    command(5, "EXEC")));
            assertEquals("BLOCKED_TRANSACTION_LIMIT", blocked.reason());
            assertTrue(blocked.getMessage().contains("command=INCR"), blocked.getMessage());
            assertTrue(blocked.getMessage().contains("transactionMaxCommands=2"), blocked.getMessage());
            assertTrue(blocked.getMessage().contains("offset=4"), blocked.getMessage());
            assertFalse(blocked.getMessage().contains("secret"), blocked.getMessage());
            verifyNoInteractions(fixture.target);
        }
    }

    private static List<String> distinctSlotKeys(int count) {
        List<String> keys = new ArrayList<>(count);
        Set<Integer> slots = new HashSet<>();
        for (int i = 0; keys.size() < count; i++) {
            String key = "k:" + i;
            if (slots.add(RedisSlot.of(key)))
                keys.add(key);
        }
        return keys;
    }

    private ReplicationCommand command(long offset, String... args) {
        return new ReplicationCommand(args[0],
                Arrays.stream(args).map(s -> s.getBytes(StandardCharsets.UTF_8)).toList(), offset, offset);
    }
    private static final class Fixture implements AutoCloseable {
        final ClusterTargetRouter target = mock(ClusterTargetRouter.class,
                withSettings().mockMaker("mock-maker-inline"));
        final EncryptedSpool spool = mock(EncryptedSpool.class, withSettings().mockMaker("mock-maker-inline"));
        final WorkerSyncTask task = mock(WorkerSyncTask.class, withSettings().mockMaker("mock-maker-inline"));
        final ClusterSyncTaskRunner runner;
        final Object channel;
        Fixture(Path directory) throws Exception {
            this(directory, ReplicationLimits.defaults(), 100);
        }
        Fixture(Path directory, ReplicationLimits replicationLimits, int incrementalBatchSize) throws Exception {
            when(task.id()).thenReturn(17L);
            when(task.spoolIncremental()).thenReturn(true);
            when(task.fullSyncEpoch()).thenReturn("test-epoch");
            when(task.commandPolicyJson()).thenReturn("{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}");
            when(task.incrementalApplyPipelineSize()).thenReturn(incrementalBatchSize);
            var keys = mock(SpoolKeyProvider.class);
            when(keys.taskKey(17)).thenReturn(new byte[32]);
            when(keys.encryption()).thenReturn(SpoolEncryption.AES_GCM);
            runner = new ClusterSyncTaskRunner(task, false, null, mock(WorkerSyncExecutionPort.class),
                    mock(SyncRunnerStateReporter.class), keys, null, new ObjectMapper(), directory, 1024,
                    Duration.ofSeconds(1), Duration.ofSeconds(10), 1, 1, 1, 100, 1024, 64 * 1024 * 1024L, Duration.ZERO,
                    Duration.ofSeconds(1), new SplitKeySettings(0, 64 * 1024, 128, 0, false),
                    new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
            runner.configureReplicationLimits(replicationLimits);
            var profile = new WorkerRedisConnectionProfile(1, WorkerClusterMode.CLUSTER, List.of("127.0.0.1:6379"),
                    null, null, "NONE", null);
            ReflectionTestUtils.setField(runner, "sourceProfile", profile);
            ReflectionTestUtils.setField(runner, "targetProfile", profile);
            ((LeaseGuard) ReflectionTestUtils.getField(runner, "leaseGuard")).grant(Duration.ofMinutes(1));
            Class<?> specClass = Class.forName(ClusterSyncTaskRunner.class.getName() + "$SourceSpec");
            var specConstructor = specClass.getDeclaredConstructors()[0];
            specConstructor.setAccessible(true);
            var slots = new BitSet(16384);
            slots.set(0, 16384);
            Object spec = specConstructor.newInstance("test", new RedisEndpoint("127.0.0.1", 6379), slots);
            Class<?> channelClass = Class.forName(ClusterSyncTaskRunner.class.getName() + "$Channel");
            var constructor = channelClass.getDeclaredConstructors()[0];
            constructor.setAccessible(true);
            channel = constructor.newInstance(runner, spec, new KeyFilter(List.of(), List.of()), 1024L * 1024, 1, 1,
                    64 * 1024 * 1024L);
            ReflectionTestUtils.setField(channel, "routedTarget", target);
            ReflectionTestUtils.setField(channel, "spool", spool);
            // The applier confirms with the checkpoint it was asked to write.
            when(target.apply(anyList(), any(), any(), any())).thenAnswer(call -> call.getArgument(1));
        }
        void apply(ReplicationCommand... commands) {
            ReflectionTestUtils.invokeMethod(channel, "applyBatch", List.of(commands));
        }
        @SuppressWarnings("unchecked")
        List<Object> channels() {
            return (List<Object>) ReflectionTestUtils.getField(runner, "channels");
        }
        void registerChannel() {
            channels().add(channel);
        }
        public void close() {
            ReflectionTestUtils.invokeMethod(channel, "close");
        }
    }
}
