package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncStatePort;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.FileChannel;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * Reclaims this worker's local spool directories ({@code <data-dir>/<taskId>/}). Both rules only ever
 * touch directories on the worker's own disk, so no cross-instance coordination is needed: each
 * instance reclaims the copies it happens to hold.
 *
 * <p>
 * 1. The whole directory of tasks that no longer need a spool: terminal tasks
 * (FINISHED/CANCELLED/FAILED) whose last task-row update is older than
 * {@code sync.engine.spool-retention-seconds}, or that the platform explicitly flagged through
 * {@code sync_task.spool_cleanup_requested_at} (manual "clean up spool" button). The flag stays set
 * harmlessly once no directory is left anywhere. Tasks currently managed by a live runner are never
 * touched by this rule.
 *
 * <p>
 * 2. The directories of full sync epochs the task has left (ADR-047), together with the
 * legacy-layout entries that predate the first epoch directory. Managed tasks included: a restart-full
 * on this worker would otherwise keep the previous epoch until the task ends. Only a directory that
 * no runner holds the lock of, and in which nothing changed during the last 60 seconds, is deleted;
 * a superseded epoch is normally gone one or two sweeps after the epoch changed.
 */
@Component
@ConditionalOnProperty(name = "sync.engine.enabled", havingValue = "true", matchIfMissing = true)
public class SpoolRetentionWorker {
    private static final Logger log = LoggerFactory.getLogger(SpoolRetentionWorker.class);
    private static final String LOCK_FILE = ".owner.lock";
    private static final String PURGE_SOURCE = "sync:spool-retention";
    /**
     * Nothing younger than this is deleted by the epoch rule. A runner that has created its directory
     * but not yet taken its lock holds nothing the sweep could see; its directory is still fresh.
     */
    private static final long QUIET_PERIOD_SECONDS = 60;
    private final WorkerSyncStatePort state;
    private final NativeSyncRunnerManager runners;
    private final Path dataDirectory;
    private final long retentionSeconds;

    public SpoolRetentionWorker(WorkerSyncStatePort state, NativeSyncRunnerManager runners,
            @Value("${sync.engine.data-dir:./data/sync}") Path dataDirectory,
            @Value("${sync.engine.spool-retention-seconds:86400}") long retentionSeconds) {
        this.state = state;
        this.runners = runners;
        this.dataDirectory = dataDirectory;
        this.retentionSeconds = retentionSeconds;
    }

    @Scheduled(initialDelayString = "${sync.engine.spool-sweep-initial-delay-ms:60000}", fixedDelayString = "${sync.engine.spool-sweep-interval-ms:30000}")
    public void sweep() {
        List<Long> localTasks = localTaskIds();
        if (localTasks.isEmpty())
            return;
        List<Long> unmanaged = new ArrayList<>();
        for (long taskId : localTasks)
            if (!runners.isManaged(taskId))
                unmanaged.add(taskId);
        if (!unmanaged.isEmpty())
            purgeWholeDirectories(unmanaged);
        purgeSupersededEpochs(localTasks);
    }

    /**
     * Every numeric directory of the data dir, managed tasks included: the terminal rule filters
     * them out itself, the epoch rule looks at all of them.
     */
    private List<Long> localTaskIds() {
        List<Long> ids = new ArrayList<>();
        if (!Files.isDirectory(dataDirectory))
            return ids;
        try (var entries = Files.list(dataDirectory)) {
            entries.forEach(entry -> {
                String name = entry.getFileName().toString();
                if (!Files.isDirectory(entry) || !name.chars().allMatch(Character::isDigit))
                    return;
                ids.add(Long.parseLong(name));
            });
        } catch (IOException | UncheckedIOException error) {
            log.warn("cannot list spool directory {}: {}", dataDirectory, error.getMessage());
        }
        return ids;
    }

    /** Rule 1: the whole directory of tasks the platform no longer needs a spool for. */
    private void purgeWholeDirectories(List<Long> candidates) {
        for (long taskId : state.findSpoolPurgeTaskIds(candidates, retentionSeconds)) {
            Path directory = dataDirectory.resolve(String.valueOf(taskId));
            long freed = deleteDirectory(directory);
            state.zeroRuntimeSpoolBytes(taskId);
            // Report only when something actually happened: a directory stuck half-deleted (e.g.
            // undeletable file) must not emit a "bytes=0" event on every sweep.
            if (freed > 0 || !Files.exists(directory))
                state.appendEngineEvent(taskId, "SPOOL_PURGED bytes=" + freed, PURGE_SOURCE);
            log.info("purged local spool of sync task {} ({} bytes freed)", taskId, freed);
        }
    }

    /**
     * Rule 2, for every task that owns an epoch directory on this disk. A task whose row is missing,
     * or whose epoch is blank, keeps everything: nothing here could tell which directory is current,
     * and the lookup simply happens again on the next sweep.
     */
    private void purgeSupersededEpochs(List<Long> localTasks) {
        List<Long> withEpochs = new ArrayList<>();
        for (long taskId : localTasks)
            if (hasEpochDirectory(dataDirectory.resolve(String.valueOf(taskId))))
                withEpochs.add(taskId);
        if (withEpochs.isEmpty())
            return;
        Map<Long, String> currentEpochs = new HashMap<>();
        try {
            for (WorkerSyncTask task : state.findTasks(withEpochs))
                if (task.id() != null && task.fullSyncEpoch() != null && !task.fullSyncEpoch().isBlank())
                    currentEpochs.put(task.id(), task.fullSyncEpoch());
        } catch (RuntimeException error) {
            log.warn("cannot look up the current sync epochs of tasks {}; superseded spool epochs stay "
                    + "until the next sweep: {}", withEpochs, error.toString());
            return;
        }
        for (long taskId : withEpochs) {
            String currentEpoch = currentEpochs.get(taskId);
            if (currentEpoch == null)
                continue;
            try {
                purgeSupersededEpochs(taskId, currentEpoch);
            } catch (RuntimeException error) {
                log.warn("cannot sweep superseded spool epochs of sync task {}: {}", taskId,
                        error.toString());
            }
        }
    }

    /**
     * Deletes the epoch directories of the task that are not the current one, then its legacy-layout
     * entries (everything that is not an {@code epoch-*} directory: the files of a standalone task,
     * the channel directories of a cluster task). The legacy entries are dead because an epoch
     * directory exists, which makes them older than every epoch.
     */
    private void purgeSupersededEpochs(long taskId, String currentEpoch) {
        Path taskDirectory = dataDirectory.resolve(String.valueOf(taskId));
        String currentDirectory = EncryptedSpool.EPOCH_DIRECTORY_PREFIX + currentEpoch;
        long freed = 0;
        List<Path> legacyEntries = new ArrayList<>();
        try {
            try (var entries = Files.list(taskDirectory)) {
                for (Path entry : entries.sorted().toList()) {
                    if (!EncryptedSpool.isEpochDirectory(entry)) {
                        legacyEntries.add(entry);
                        continue;
                    }
                    // Every epoch directory is a group of its own: one may be locked, another not.
                    if (entry.getFileName().toString().equals(currentDirectory))
                        continue;
                    freed += deleteIfUnused(List.of(entry), epochLockDirectories(entry));
                }
            }
            if (!legacyEntries.isEmpty())
                freed += deleteIfUnused(legacyEntries,
                        legacyLockDirectories(taskDirectory, legacyEntries));
        } catch (IOException | UncheckedIOException error) {
            log.warn("cannot sweep superseded spool epochs of sync task {}: {}", taskId, error.getMessage());
            return;
        }
        if (freed > 0) {
            state.appendEngineEvent(taskId, "SPOOL_EPOCH_PURGED current=" + currentEpoch + " bytes=" + freed,
                    PURGE_SOURCE);
            log.info("purged superseded spool epochs of sync task {} (current epoch {}, {} bytes freed)", taskId,
                    currentEpoch, freed);
        }
    }

    private boolean hasEpochDirectory(Path taskDirectory) {
        if (!Files.isDirectory(taskDirectory))
            return false;
        try (var entries = Files.list(taskDirectory)) {
            return entries.anyMatch(EncryptedSpool::isEpochDirectory);
        } catch (IOException | UncheckedIOException error) {
            log.warn("cannot list spool directory {}: {}", taskDirectory, error.getMessage());
            return false;
        }
    }

    /**
     * An epoch directory is guarded by its own lock (a standalone task writes straight into it) or
     * by the locks of the channel directories directly under it (a cluster task).
     */
    private List<Path> epochLockDirectories(Path epochDirectory) throws IOException {
        List<Path> directories = new ArrayList<>();
        directories.add(epochDirectory);
        try (Stream<Path> children = Files.list(epochDirectory)) {
            for (Path child : children.filter(Files::isDirectory).toList())
                directories.add(child);
        }
        return directories;
    }

    /**
     * The legacy entries are guarded by the lock in the task directory itself (a standalone task's
     * spool directory) and by the locks of the channel directories among them (a cluster task's).
     */
    private List<Path> legacyLockDirectories(Path taskDirectory, List<Path> legacyEntries) {
        List<Path> directories = new ArrayList<>();
        directories.add(taskDirectory);
        for (Path entry : legacyEntries)
            if (Files.isDirectory(entry))
                directories.add(entry);
        return directories;
    }

    /**
     * Deletes the paths once nothing holds them and they have stopped changing; returns the bytes
     * reclaimed, 0 when the group is left for a later sweep.
     */
    private long deleteIfUnused(List<Path> paths, List<Path> lockDirectories) {
        for (Path path : paths)
            if (!isQuiet(path))
                return 0;
        List<FileChannel> channels = new ArrayList<>();
        try {
            for (Path lockFile : ownerLocks(lockDirectories)) {
                FileChannel channel = FileChannel.open(lockFile, StandardOpenOption.WRITE);
                channels.add(channel);
                // null: held by another process. An exception: held by a runner of this JVM.
                if (channel.tryLock() == null)
                    return 0;
            }
            long freed = 0;
            for (Path path : paths)
                freed += deleteDirectory(path);
            return freed;
        } catch (IOException | OverlappingFileLockException error) {
            log.debug("spool directories {} are in use, left for the next sweep: {}", lockDirectories,
                    error.getMessage());
            return 0;
        } finally {
            release(channels);
        }
    }

    /** The existing {@code .owner.lock} of each directory; a missing one belongs to nobody. */
    private List<Path> ownerLocks(List<Path> directories) {
        List<Path> lockFiles = new ArrayList<>();
        for (Path directory : directories) {
            Path lockFile = directory.resolve(LOCK_FILE);
            if (Files.isRegularFile(lockFile))
                lockFiles.add(lockFile);
        }
        return lockFiles;
    }

    private void release(List<FileChannel> channels) {
        for (FileChannel channel : channels) {
            try {
                channel.close();
            } catch (IOException error) {
                log.warn("cannot release spool owner lock: {}", error.getMessage());
            }
        }
    }

    /**
     * True when neither the path nor anything under it changed during the quiet period. Anything
     * that cannot be examined counts as still in use.
     */
    private boolean isQuiet(Path path) {
        FileTime threshold = FileTime.from(Instant.now().minusSeconds(QUIET_PERIOD_SECONDS));
        try (var paths = Files.walk(path)) {
            for (Path entry : paths.toList())
                if (Files.getLastModifiedTime(entry).compareTo(threshold) > 0)
                    return false;
        } catch (IOException | UncheckedIOException error) {
            log.warn("cannot tell whether spool path {} is still in use: {}", path, error.getMessage());
            return false;
        }
        return true;
    }

    /**
     * Recursively deletes the directory and returns the bytes reclaimed; a partial failure keeps
     * the remainder for the next sweep (the task stays in the purge set while anything is left).
     */
    private long deleteDirectory(Path directory) {
        if (!Files.exists(directory))
            return 0;
        long freed = 0;
        try (var paths = Files.walk(directory)) {
            List<Path> ordered = paths.sorted(Comparator.reverseOrder()).toList();
            for (Path path : ordered) {
                try {
                    if (Files.isRegularFile(path))
                        freed += Files.size(path);
                    Files.delete(path);
                } catch (IOException error) {
                    log.warn("cannot delete spool file {}: {}", path, error.getMessage());
                }
            }
        } catch (IOException error) {
            log.warn("cannot walk spool directory {}: {}", directory, error.getMessage());
        }
        return freed;
    }
}
