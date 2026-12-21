package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncStatePort;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

class SpoolRetentionWorkerTest {
    @TempDir
    Path dataDir;

    @Test
    void deletesFlaggedOrExpiredDirectoriesAndReports() throws IOException {
        WorkerSyncStatePort state = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        Path task7 = spool(7, 128);
        when(state.findSpoolPurgeTaskIds(anyCollection(), eq(3600L))).thenReturn(List.of(7L));

        new SpoolRetentionWorker(state, runners, dataDir, 3600).sweep();

        assertFalse(Files.exists(task7));
        verify(state).zeroRuntimeSpoolBytes(7);
        verify(state).appendEngineEvent(eq(7L), contains("bytes=128"), eq("sync:spool-retention"));
    }

    @Test
    void keepsTasksNotSelectedByThePurgeQuery() throws IOException {
        WorkerSyncStatePort state = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        Path task8 = spool(8, 64);
        when(state.findSpoolPurgeTaskIds(anyCollection(), eq(3600L))).thenReturn(List.of());

        new SpoolRetentionWorker(state, runners, dataDir, 3600).sweep();

        assertTrue(Files.exists(task8));
        verify(state, never()).zeroRuntimeSpoolBytes(anyLong());
        verify(runners).isManaged(8);
    }

    @Test
    void neverQueriesManagedTasksOrNonNumericEntries() throws IOException {
        WorkerSyncStatePort state = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        spool(9, 32);
        Files.createDirectories(dataDir.resolve("not-a-task"));
        when(runners.isManaged(9)).thenReturn(true);

        new SpoolRetentionWorker(state, runners, dataDir, 3600).sweep();

        // Only the managed task was on disk, so no purge query happens at all.
        verifyNoInteractions(state);
        assertTrue(Files.isDirectory(dataDir.resolve("not-a-task")));
        assertTrue(Files.isDirectory(dataDir.resolve("9")));
    }

    @Test
    void missingDataDirectorySkipsTheQueryEntirely() {
        WorkerSyncStatePort state = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);

        new SpoolRetentionWorker(state, runners, dataDir.resolve("absent"), 3600).sweep();

        verifyNoInteractions(state);
        verifyNoInteractions(runners);
    }

    // ---- Superseded full sync epochs (ADR-047) ----

    @Test
    void purgesEpochDirectoriesTheTaskHasLeft() throws IOException {
        WorkerSyncStatePort state = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        Path superseded = epoch(5, "e1", 100);
        Path current = epoch(5, "e2", 200);
        age(superseded);
        WorkerSyncTask row = task(5, "e2");
        when(state.findTasks(List.of(5L))).thenReturn(List.of(row));

        new SpoolRetentionWorker(state, runners, dataDir, 3600).sweep();

        assertFalse(Files.exists(superseded));
        assertTrue(Files.isDirectory(current));
        verify(state).appendEngineEvent(eq(5L), contains("SPOOL_EPOCH_PURGED current=e2 bytes=100"),
                eq("sync:spool-retention"));
        verify(state, never()).appendEngineEvent(anyLong(), contains("SPOOL_PURGED"), anyString());
        verify(state, never()).zeroRuntimeSpoolBytes(anyLong());
    }

    @Test
    void purgesLegacyLayoutEntriesOnceAnEpochDirectoryExists() throws IOException {
        WorkerSyncStatePort state = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        // Task 6: the files a standalone task used to keep in the task directory itself.
        Path standaloneTask = Files.createDirectories(dataDir.resolve("6"));
        Path[] standaloneLeftovers = {
                Files.write(standaloneTask.resolve("commands-00000000.pseg"), new byte[30]),
                Files.write(standaloneTask.resolve("full.meta"), new byte[10]),
                Files.createFile(standaloneTask.resolve(".owner.lock"))};
        Path standaloneEpoch = epoch(6, "e2", 50);
        // Task 7: the channel directories a cluster task used to keep there.
        Path clusterTask = Files.createDirectories(dataDir.resolve("7"));
        channel(clusterTask.resolve("master-1-6379"), 40, true);
        channel(clusterTask.resolve("source"), 20, false);
        Path[] clusterLeftovers = {clusterTask.resolve("master-1-6379"), clusterTask.resolve("source")};
        Path clusterEpoch = epoch(7, "e9", 70);
        for (Path leftover : standaloneLeftovers)
            age(leftover);
        for (Path leftover : clusterLeftovers)
            age(leftover);
        // Stubs are set up before the when(): a mock stubbed inside one leaves it unfinished.
        WorkerSyncTask row6 = task(6, "e2");
        WorkerSyncTask row7 = task(7, "e9");
        when(state.findTasks(anyCollection())).thenReturn(List.of(row6, row7));

        new SpoolRetentionWorker(state, runners, dataDir, 3600).sweep();

        for (Path leftover : standaloneLeftovers)
            assertFalse(Files.exists(leftover));
        for (Path leftover : clusterLeftovers)
            assertFalse(Files.exists(leftover));
        assertTrue(Files.isDirectory(standaloneEpoch));
        assertTrue(Files.isDirectory(clusterEpoch));
        verify(state).appendEngineEvent(eq(6L), contains("SPOOL_EPOCH_PURGED current=e2 bytes=40"),
                eq("sync:spool-retention"));
        verify(state).appendEngineEvent(eq(7L), contains("SPOOL_EPOCH_PURGED current=e9 bytes=60"),
                eq("sync:spool-retention"));
    }

    @Test
    void keepsALegacyLayoutThatHasNoEpochDirectoryBesideIt() throws IOException {
        WorkerSyncStatePort state = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        Path task8 = spool(8, 64);
        age(task8);
        // Would answer, were it asked: without an epoch directory the sweep must not look at the row.
        WorkerSyncTask row = task(8, "e1");
        when(state.findTasks(anyCollection())).thenReturn(List.of(row));

        new SpoolRetentionWorker(state, runners, dataDir, 3600).sweep();

        assertTrue(Files.exists(task8.resolve("master-1-6379").resolve("commands-00000000.pseg")));
        verify(state, never()).findTasks(anyCollection());
        verify(state, never()).appendEngineEvent(anyLong(), anyString(), anyString());
    }

    @Test
    void keepsEverythingWhenTheTaskRowIsMissingOrItsEpochBlank() throws IOException {
        WorkerSyncStatePort state = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        Path[] kept = {epoch(9, "e1", 10), epoch(9, "e2", 20), epoch(10, "e1", 10), epoch(10, "e2", 20)};
        for (Path directory : kept)
            age(directory);
        // Task 9 has no row any more; task 10 has one with a blank epoch.
        WorkerSyncTask row = task(10, " ");
        when(state.findTasks(anyCollection())).thenReturn(List.of(row));

        new SpoolRetentionWorker(state, runners, dataDir, 3600).sweep();

        for (Path directory : kept)
            assertTrue(Files.isDirectory(directory));
        verify(state, never()).appendEngineEvent(anyLong(), anyString(), anyString());
    }

    @Test
    void purgesSupersededEpochsOfManagedTasksToo() throws IOException {
        WorkerSyncStatePort state = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        Path superseded = epoch(11, "e1", 10);
        Path current = epoch(11, "e2", 20);
        age(superseded);
        when(runners.isManaged(11)).thenReturn(true);
        WorkerSyncTask row = task(11, "e2");
        when(state.findTasks(List.of(11L))).thenReturn(List.of(row));

        new SpoolRetentionWorker(state, runners, dataDir, 3600).sweep();

        assertFalse(Files.exists(superseded));
        assertTrue(Files.isDirectory(current));
        // The whole-directory rule still leaves managed tasks alone.
        verify(state, never()).findSpoolPurgeTaskIds(anyCollection(), anyLong());
        verify(state).appendEngineEvent(eq(11L), contains("SPOOL_EPOCH_PURGED current=e2 bytes=10"),
                eq("sync:spool-retention"));
    }

    @Test
    void leavesAnEpochDirectoryWhoseLockIsHeld() throws Exception {
        WorkerSyncStatePort state = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        Path superseded = epoch(12, "e1", 10);
        Path current = epoch(12, "e2", 20);
        age(superseded);
        WorkerSyncTask row = task(12, "e2");
        when(state.findTasks(List.of(12L))).thenReturn(List.of(row));
        SpoolRetentionWorker worker = new SpoolRetentionWorker(state, runners, dataDir, 3600);
        FileChannel channel = FileChannel.open(superseded.resolve(".owner.lock"), StandardOpenOption.WRITE);
        FileLock lock = channel.tryLock();
        try {
            worker.sweep();
            assertTrue(Files.isDirectory(superseded));
            verify(state, never()).appendEngineEvent(anyLong(), anyString(), anyString());
        } finally {
            lock.release();
            channel.close();
        }

        worker.sweep();

        assertFalse(Files.exists(superseded));
        assertTrue(Files.isDirectory(current));
    }

    @Test
    void leavesAWholeClusterEpochDirectoryWhenOneChannelLockIsHeld() throws Exception {
        WorkerSyncStatePort state = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        Path superseded = clusterEpoch(13, "e1", 10);
        Path current = clusterEpoch(13, "e2", 20);
        age(superseded);
        WorkerSyncTask row = task(13, "e2");
        when(state.findTasks(List.of(13L))).thenReturn(List.of(row));
        SpoolRetentionWorker worker = new SpoolRetentionWorker(state, runners, dataDir, 3600);
        FileChannel channel = FileChannel.open(superseded.resolve("master-2-6379").resolve(".owner.lock"),
                StandardOpenOption.WRITE);
        FileLock lock = channel.tryLock();
        try {
            worker.sweep();
            assertTrue(Files.isDirectory(superseded));
            assertTrue(Files.exists(superseded.resolve("master-1-6379").resolve("commands-00000000.pseg")));
            assertTrue(Files.isDirectory(current));
            verify(state, never()).appendEngineEvent(anyLong(), anyString(), anyString());
        } finally {
            lock.release();
            channel.close();
        }

        worker.sweep();

        assertFalse(Files.exists(superseded));
        assertTrue(Files.isDirectory(current));
    }

    @Test
    void leavesAnEpochDirectoryThatChangedJustNow() throws IOException {
        WorkerSyncStatePort state = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        Path superseded = epoch(15, "e1", 10);
        Path current = epoch(15, "e2", 20);
        WorkerSyncTask row = task(15, "e2");
        when(state.findTasks(List.of(15L))).thenReturn(List.of(row));
        SpoolRetentionWorker worker = new SpoolRetentionWorker(state, runners, dataDir, 3600);

        worker.sweep();
        assertTrue(Files.isDirectory(superseded));

        age(superseded);
        worker.sweep();
        assertFalse(Files.exists(superseded));
        assertTrue(Files.isDirectory(current));
    }

    private Path spool(long taskId, int bytes) throws IOException {
        Path channel = Files.createDirectories(dataDir.resolve(String.valueOf(taskId)).resolve("master-1-6379"));
        Files.write(channel.resolve("commands-00000000.pseg"), new byte[bytes]);
        return channel.getParent();
    }

    /** A standalone spool directory of the epoch layout, holding a segment and its lock file. */
    private Path epoch(long taskId, String name, int bytes) throws IOException {
        Path directory = Files.createDirectories(
                dataDir.resolve(String.valueOf(taskId)).resolve(EncryptedSpool.EPOCH_DIRECTORY_PREFIX + name));
        channel(directory, bytes, true);
        return directory;
    }

    /** A cluster spool directory of the epoch layout: two channel directories, {@code bytes} each. */
    private Path clusterEpoch(long taskId, String name, int bytes) throws IOException {
        Path directory = Files.createDirectories(
                dataDir.resolve(String.valueOf(taskId)).resolve(EncryptedSpool.EPOCH_DIRECTORY_PREFIX + name));
        for (String master : List.of("master-1-6379", "master-2-6379"))
            channel(directory.resolve(master), bytes, true);
        return directory;
    }

    /** A channel directory with a segment of {@code bytes} and, optionally, its lock file. */
    private Path channel(Path directory, int bytes, boolean withLockFile) throws IOException {
        Files.createDirectories(directory);
        Files.write(directory.resolve("commands-00000000.pseg"), new byte[bytes]);
        if (withLockFile)
            Files.createFile(directory.resolve(".owner.lock"));
        return directory;
    }

    /** Makes the path and everything under it look untouched for five minutes. */
    private static void age(Path root) throws IOException {
        FileTime old = FileTime.from(Instant.now().minus(Duration.ofMinutes(5)));
        try (var paths = Files.walk(root)) {
            for (Path path : paths.toList())
                Files.setLastModifiedTime(path, old);
        }
    }

    private static WorkerSyncTask task(long taskId, String epoch) {
        WorkerSyncTask task = mock(WorkerSyncTask.class, withSettings().mockMaker("mock-maker-inline"));
        when(task.id()).thenReturn(taskId);
        when(task.fullSyncEpoch()).thenReturn(epoch);
        return task;
    }

    private static String contains(String text) {
        return org.mockito.ArgumentMatchers.contains(text);
    }
}
