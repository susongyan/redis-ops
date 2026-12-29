package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.RdbTransferReader;
import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;
import io.github.susongyan.redisops.worker.protocol.ReplicationCommandReader;
import io.github.susongyan.redisops.worker.protocol.RespCodec;
import io.github.susongyan.redisops.worker.protocol.RespProtocolException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.crypto.Cipher;
import javax.crypto.CipherInputStream;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.io.*;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.nio.charset.StandardCharsets;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.*;
import java.security.SecureRandom;
import java.util.*;
import java.util.concurrent.Semaphore;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.TimeUnit;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;
import java.util.zip.CRC32;
import java.util.zip.CheckedInputStream;

public final class EncryptedSpool implements AutoCloseable {
    // SunJCE's AES/GCM Cipher.update() buffers all input and emits nothing until doFinal, and its
    // internal buffer is copied on every append — Cipher{Input,Output}Stream over GCM therefore
    // degrades quadratically (20MB ≈ 55s, 237MB ≈ hours). The RDB stream is framed instead: each
    // chunk is sealed with its own GCM doFinal so the cipher never buffers across chunks.
    private static final byte[] RDB_MAGIC = {'R', 'S', 'P', '1'};
    private static final byte[] RDB_MAGIC_V2 = {'R', 'S', 'P', '2'};
    private static final byte[] RDB_MAGIC_PLAIN = {'R', 'S', 'P', '3'};
    /** The reader's chunk is the largest plain record the spool ever has to validate. */
    private static final int RDB_CHUNK_PLAIN = RdbTransferReader.CHUNK_BYTES;
    private static final long LEGACY_RDB_ONESHOT_LIMIT = 1024L * 1024 * 1024;
    private static final int IV_BYTES = 12;
    private static final int TAG_BITS = 128;
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final String RDB_ENCRYPTED_FILE = "full.rdb.enc";
    private static final String RDB_PLAIN_FILE = "full.rdb.plain";
    /** Directory name prefix of the epoch layout: {@code <taskId>/epoch-<fullSyncEpoch>/} (ADR-047). */
    static final String EPOCH_DIRECTORY_PREFIX = "epoch-";
    /** Left behind by a close behind a complete flush: the next start then needs no tail check (ADR-048 §3). */
    private static final String CLEAN_CLOSE_MARKER = ".clean";
    /**
     * Files of this prefix in the epoch directory are sidecars of the stream, written with
     * {@link #writeSidecar}: the receive-time index of ADR-053. Outside the spool's limit, and
     * invisible to a worker of an earlier release. The index is written behind each flush of the
     * timer ({@link #onTimerFlush}), so that it is never much behind the records the timer made
     * durable: what a kill -9 loses of it is a stretch of one flush, and that stretch is dated by
     * {@link #lastAppendMillis()} at the next start.
     */
    static final String SIDECAR_PREFIX = "receive-times.";
    /** [startOffset][endOffset][crc32][respLen] ahead of the RESP bytes of a plain record. */
    private static final int PLAIN_HEADER_BYTES = 28;
    private static final int TAG_BYTES = 16;
    /** Worst-case per-record framing overhead across plain and AES-GCM segments (28 + 12 + 16). */
    public static final long MAX_RECORD_OVERHEAD_BYTES = (long) PLAIN_HEADER_BYTES + IV_BYTES + TAG_BYTES;
    private static final int CIPHER_STREAM_CHUNK_BYTES = 64 * 1024;
    private static final int READ_BUFFER_BYTES = 256 * 1024;
    public static final long DEFAULT_FSYNC_INTERVAL_MILLIS = 200;
    /** Wake the per-spool flusher at this much outstanding data. This is not a cap (ADR-080). */
    public static final long DEFAULT_FSYNC_BATCH_BYTES = 64L * 1024 * 1024;
    private static final long PRUNE_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(1);
    private static final Logger log = LoggerFactory.getLogger(EncryptedSpool.class);

    private Path directory;
    /** The full sync epoch the spool belongs to; null is the pre-epoch (legacy) layout. */
    private final String fullSyncEpoch;
    /** True when this start continues the epoch (resume / takeover) instead of beginning it. */
    private final boolean recovery;
    private final Path dataDirectory;
    private final String channel;
    /** Set by prepare() when a recovery falls back to the legacy layout. */
    private boolean legacyLayout;
    private final long taskId;
    private final byte[] key;
    private final SpoolEncryption encryption;
    private final long segmentBytes;
    private final long limitBytes;
    private long commandRecordReadLimit = Long.MAX_VALUE;
    private int commandMaxArguments = ReplicationCommandReader.HARD_MAX_ARGUMENTS;
    private DataOutputStream commandOutput;
    private FileOutputStream commandFile;
    private int segment;
    private int activeSegment = -1;
    private Path activeSegmentPath;
    private long segmentSize;
    private volatile long bytes;
    private SyncFlowMetrics metrics;
    private FileChannel lockChannel;
    private FileLock directoryLock;
    private boolean prepared;
    /** An interrupted append must leave the next owner to verify the tail, even if close succeeds. */
    private boolean incompleteAppend;
    /** Set by close(): the key is zeroed from then on, so a sidecar sealed later opens for no one. */
    private volatile boolean closed;
    /** When an appended record is made durable (ADR-048 §2): 0 = with every record. */
    private long fsyncIntervalMillis = DEFAULT_FSYNC_INTERVAL_MILLIS;
    private long fsyncBatchBytes = DEFAULT_FSYNC_BATCH_BYTES;
    // Wake a sleeping timer on close without interrupting an in-flight FileChannel.force.
    private final Semaphore wakeFlush = new Semaphore(0);
    private final ReentrantLock flushLock = new ReentrantLock();
    private final NavigableMap<Integer, FlushPoint> sealed = new TreeMap<>();
    private volatile int pendingSegments;
    private long requestedThrough;
    private long pruneThrough = -1;
    private int pinnedSegment = -1;
    private volatile Runnable durableListener;
    private volatile IOException flushFailure;

    void checkFlush() {
        var failure = flushFailure;
        if (failure != null)
            throw new SyncBlockedException("BLOCKED_SOURCE_READER_EXITED", "background spool flush failed", failure);
    }

    private record FlushPoint(int segment, Path path, long bytes, long offset) {
    }

    void onDurable(Runnable listener) {
        durableListener = listener;
    }

    int pendingSegments() {
        return pendingSegments;
    }

    private void durableChanged() {
        var listener = durableListener;
        if (listener != null)
            listener.run();
    }

    // Called under the append lock. Only a byte position and one wakeup survive coalescing.
    private void requestFlush() {
        requestedThrough = appendedBytes;
        if (wakeFlush.availablePermits() == 0)
            wakeFlush.release();
    }

    /**
     * Run on the timer's thread behind each of its flushes (ADR-053): the receive-time index writes
     * itself there, so that it is as fresh as the records the timer made durable, and the last notes
     * of an idle tail do not wait for a command that may not come.
     */
    private volatile Runnable timerFlushListener;
    /** End offset of the last record appended, and of the last one known to be on disk: -1 until one is. */
    private long appendedEndOffset = -1;
    private volatile long durableEndOffset = -1;
    /**
     * When the previous owner of this directory appended its last record, in the local clock's
     * milliseconds: the newest modification time of the segments it left, read at {@link #prepare()}
     * before the tail check touches them. -1 when it left none. After a kill -9 that is the page
     * cache's time, exact to the kernel's clock granularity; behind an fdatasync it is the disk's,
     * for the size it changes goes with the inode. A directory copied or restored without its times
     * has a later one, which is harmless: whoever dates by it never goes past the source's clock now.
     */
    private long lastAppendMillis = -1;
    /** Bytes appended and bytes of those fdatasync-ed so far, over every segment of this process. */
    private volatile long appendedBytes;
    private volatile long syncedBytes;
    /** Closed or validated segments, oldest first so pressure relief only visits the confirmed prefix. */
    private final Map<Integer, SegmentTail> segmentTails = new TreeMap<>();
    /**
     * Where the record every {@value #POSITION_MARK_BYTES} of a segment this process appended starts in
     * the segment, and where it ends in the stream, by segment number: a replay standing far behind
     * starts at the last one known to end no further behind than the offset it looks for, instead of
     * reading the offsets of all that lies before it.
     */
    private static final long POSITION_MARK_BYTES = 1024 * 1024;
    private final Map<Integer, List<PositionMark>> positionMarks = new HashMap<>();
    /** How often a replay began at a mark ahead of where its cursor stood; read by the tests. */
    long markJumps;
    /** Full directory snapshots taken by live replay and reclamation; read by the tests. */
    long replayDirectoryScans;
    long pruneDirectoryScans;
    /** Segment forces done under the append lock, read by the tests. */
    long lockedSegmentForces;
    private long activeTailEnd = -1;
    private long activeRecordBytes;
    private long pruneNotBefore = Long.MIN_VALUE;
    /** The clock of the prune throttle; replaced by the tests. */
    LongSupplier nanoTime = System::nanoTime;
    private volatile long flushFailureLoggedNanos = System.nanoTime() - TimeUnit.SECONDS.toNanos(10);

    public EncryptedSpool(Path dataDirectory, long taskId, byte[] key, long segmentBytes, long limitBytes) {
        this(dataDirectory, taskId, null, key, SpoolEncryption.AES_GCM, segmentBytes, limitBytes);
    }

    public EncryptedSpool(Path dataDirectory, long taskId, String channel, byte[] key, long segmentBytes,
            long limitBytes) {
        this(dataDirectory, taskId, channel, key, SpoolEncryption.AES_GCM, segmentBytes, limitBytes);
    }

    public EncryptedSpool(Path dataDirectory, long taskId, byte[] key, SpoolEncryption encryption,
            long segmentBytes, long limitBytes) {
        this(dataDirectory, taskId, null, key, encryption, segmentBytes, limitBytes);
    }

    public EncryptedSpool(Path dataDirectory, long taskId, String channel, byte[] key, SpoolEncryption encryption,
            long segmentBytes, long limitBytes) {
        this(dataDirectory, taskId, channel, null, false, key, encryption, segmentBytes, limitBytes);
    }

    /**
     * {@code fullSyncEpoch} null is the legacy layout, {@code <data-dir>/<taskId>/[channel]}. Non-null it
     * is the epoch layout of ADR-047, {@code <data-dir>/<taskId>/epoch-<fullSyncEpoch>/[channel]}, whose
     * directory is picked by {@link #prepare()} (the constructor does no I/O): a start that begins the
     * epoch ({@code recovery} false) only ever uses, and wipes, its own directory; a recovery continues
     * it, and falls back to the legacy layout only while no epoch directory has ever been created for
     * the task.
     */
    public EncryptedSpool(Path dataDirectory, long taskId, String channel, String fullSyncEpoch, boolean recovery,
            byte[] key, SpoolEncryption encryption, long segmentBytes, long limitBytes) {
        if (segmentBytes < 1024)
            throw new IllegalArgumentException("segmentBytes must be at least 1024");
        if (encryption == null)
            throw new IllegalArgumentException("spool encryption mode is required");
        if (key == null && encryption == SpoolEncryption.AES_GCM)
            throw new IllegalArgumentException("AES_GCM spool requires a key");
        if (channel != null && (channel.isBlank() || !channel.matches("[A-Za-z0-9._-]+")))
            throw new IllegalArgumentException("invalid spool channel");
        if (fullSyncEpoch != null && !fullSyncEpoch.matches("[A-Za-z0-9._-]+"))
            throw new IllegalArgumentException("invalid spool epoch");
        Path taskDirectory = dataDirectory.resolve(Long.toString(taskId));
        if (fullSyncEpoch == null)
            this.directory = channel == null ? taskDirectory : taskDirectory.resolve(channel);
        else
            this.directory = null;
        this.fullSyncEpoch = fullSyncEpoch;
        this.recovery = recovery;
        this.dataDirectory = dataDirectory;
        this.channel = channel;
        this.taskId = taskId;
        this.key = key == null ? null : key.clone();
        this.encryption = encryption;
        this.segmentBytes = segmentBytes;
        this.limitBytes = limitBytes;
    }

    private boolean runtimeOnly;

    /** ADR-086. Never open or clear the files of a previous incarnation, even within one epoch. */
    EncryptedSpool runtimeOnly() {
        if (fullSyncEpoch == null || recovery || prepared)
            throw new IllegalStateException("runtime buffer requires a fresh epoch directory");
        runtimeOnly = true;
        return this;
    }

    public void prepare() throws IOException {
        if (fullSyncEpoch != null)
            directory = resolveEpochDirectory();
        createDirectoriesPinned(directory);
        if (runtimeOnly) {
            directory = Files.createDirectory(directory.resolve("run-" + java.util.UUID.randomUUID()));
        }
        lockChannel = FileChannel.open(directory.resolve(".owner.lock"),
                StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        try {
            directoryLock = lockChannel.tryLock();
        } catch (OverlappingFileLockException error) {
            closeLock();
            throw new SpoolLockedException("sync spool is already owned by another process", error);
        }
        if (directoryLock == null) {
            closeLock();
            throw new SpoolLockedException("sync spool is already owned by another process");
        }
        try {
            if (!runtimeOnly)
                wipeFreshEpochDirectory();
            // Before the tail check: a truncate and the force behind it stamp the last segment with now.
            lastAppendMillis = lastAppendMillis(existingSegments());
            Path marker = directory.resolve(CLEAN_CLOSE_MARKER);
            if (Files.exists(marker)) {
                durableEndOffset = cleanCloseEnd(marker);
                // Gone before anything is appended: left in place it would vouch for the tail this run leaves.
                Files.deleteIfExists(marker);
                fsyncDirectory();
            } else {
                durableEndOffset = truncateTornTail();
            }
            bytes = directoryBytes();
            if (bytes > limitBytes)
                throw new IllegalStateException("sync spool already exceeds configured limit");
            segment = existingSegments().stream().mapToInt(this::segmentNumber).max().orElse(-1) + 1;
            prepared = true;
            if (fsyncIntervalMillis > 0)
                Thread.ofVirtual().name("sync-spool-fsync-" + taskId + (channel == null ? "" : "-" + channel))
                        .start(this::runFlushTimer);
        } catch (IOException | RuntimeException failure) {
            closeLock();
            throw failure;
        }
    }

    /**
     * True while the spool lives in the legacy layout, {@code <data-dir>/<taskId>/[channel]}: always
     * for the legacy constructors, and for a recovery that found no epoch directory.
     */
    public boolean legacyLayout() {
        return fullSyncEpoch == null || legacyLayout;
    }

    /** True for a directory of the epoch layout, i.e. one named {@code epoch-*} (ADR-047). */
    static boolean isEpochDirectory(Path path) {
        return path != null && Files.isDirectory(path)
                && path.getFileName().toString().startsWith(EPOCH_DIRECTORY_PREFIX);
    }

    /**
     * Picks the directory of this start (ADR-047). A start that begins the epoch only ever uses its
     * own directory. A recovery continues its own epoch's directory when there is one, and falls back
     * to the legacy layout only while no epoch directory has ever existed for the task on this disk:
     * once one has, whatever is left in the legacy layout is older than every epoch.
     */
    private Path resolveEpochDirectory() throws IOException {
        Path taskDirectory = dataDirectory.resolve(Long.toString(taskId));
        Path epochDirectory = withChannel(taskDirectory.resolve(EPOCH_DIRECTORY_PREFIX + fullSyncEpoch));
        if (!recovery || Files.isDirectory(epochDirectory))
            return epochDirectory;
        Path legacyDirectory = withChannel(taskDirectory);
        if (Files.isDirectory(legacyDirectory) && !hasEpochDirectory(taskDirectory)) {
            legacyLayout = true;
            log.info("sync spool of task {} continues epoch {} in the legacy layout directory {}", taskId,
                    fullSyncEpoch, legacyDirectory);
            return legacyDirectory;
        }
        return epochDirectory;
    }

    private Path withChannel(Path path) {
        return channel == null ? path : path.resolve(channel);
    }

    private boolean hasEpochDirectory(Path taskDirectory) throws IOException {
        if (!Files.isDirectory(taskDirectory))
            return false;
        try (var entries = Files.list(taskDirectory)) {
            return entries.anyMatch(EncryptedSpool::isEpochDirectory);
        }
    }

    /**
     * A start that begins an epoch leaves nothing of the previous attempt in its own directory: the
     * same epoch is retried after a start that died half-way, and its RDB, metadata, segments and
     * .tmp files all belong to that attempt. Runs with the lock held - a live owner would still be
     * writing - and before the byte count and segment number, which must not see the leftovers. A
     * file that cannot be deleted fails the start.
     */
    private void wipeFreshEpochDirectory() throws IOException {
        if (fullSyncEpoch == null || recovery)
            return;
        long wiped = 0;
        try (var entries = Files.list(directory)) {
            for (Path entry : entries.filter(entry -> !".owner.lock".equals(entry.getFileName().toString()))
                    .toList()) {
                try (var contents = Files.walk(entry)) {
                    for (Path path : contents.sorted(Comparator.reverseOrder()).toList()) {
                        Files.delete(path);
                        wiped++;
                    }
                }
            }
        }
        if (wiped > 0)
            fsyncDirectory();
    }

    public long writeRdb(InputStream source, long length, String eofMarker) throws IOException {
        return writeRdb(source, length, eofMarker, ignored -> {
        });
    }

    public long writeRdb(InputStream source, long length, String eofMarker, LongConsumer progress)
            throws IOException {
        boolean plain = encryption == SpoolEncryption.NONE;
        Path target = directory.resolve(plain ? RDB_PLAIN_FILE : RDB_ENCRYPTED_FILE);
        Path temporary = directory.resolve((plain ? RDB_PLAIN_FILE : RDB_ENCRYPTED_FILE) + ".tmp");
        long plainBytes;
        try (FileOutputStream file = new FileOutputStream(temporary.toFile());
                DataOutputStream out = new DataOutputStream(new BufferedOutputStream(file, 64 * 1024))) {
            out.write(plain ? RDB_MAGIC_PLAIN : RDB_MAGIC_V2);
            if (length >= 0)
                plainBytes = writeChunkedFixed(source, out, length, progress);
            else
                plainBytes = writeChunkedUntilMarker(source, out,
                        Objects.requireNonNull(eofMarker), progress);
            if (plain) {
                out.writeInt(0);
            } else {
                byte[] endIv = randomIv();
                out.writeInt(0);
                out.write(endIv);
                out.write(seal(endIv, aad("rdb2:end"), new byte[0]));
            }
            out.flush();
            file.getChannel().force(true);
        }
        Files.move(temporary, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        // The rename is the commit of the full sync: behind it the RDB stands in for everything the
        // source streamed, so its name has to survive a power loss as surely as its bytes (ADR-048 §4).
        fsyncDirectory();
        bytes = directoryBytes();
        ensureLimit();
        return plainBytes;
    }

    /**
     * The wire length of the spooled RDB, 0 when there is none: the length a full sync received
     * in an earlier attempt reports for the attempt that re-applies it from the disk (ADR-052).
     * It is read off the chunk framing of the file, so it is the number the receive path
     * reported, whichever format the spool was written in.
     */
    public long rdbBytes() throws IOException {
        Path plainFile = directory.resolve(RDB_PLAIN_FILE);
        boolean plain = Files.exists(plainFile);
        Path file = plain ? plainFile : directory.resolve(RDB_ENCRYPTED_FILE);
        if (!Files.exists(file))
            return 0;
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.READ)) {
            ByteBuffer buffer = ByteBuffer.allocate(4);
            if (channel.read(buffer) < 4)
                throw new EOFException("truncated RDB spool header");
            byte[] magic = buffer.array();
            if (!plain && Arrays.equals(magic, RDB_MAGIC))
                return Files.size(file) - RDB_MAGIC.length - IV_BYTES - TAG_BYTES;
            if (!Arrays.equals(magic, plain ? RDB_MAGIC_PLAIN : RDB_MAGIC_V2))
                throw new RespProtocolException("invalid RDB spool header");
            long wire = 0;
            while (true) {
                buffer.clear();
                int read = 0;
                while (buffer.hasRemaining()) {
                    int count = channel.read(buffer);
                    if (count < 0)
                        break;
                    read += count;
                }
                if (read < 4)
                    throw new EOFException("truncated RDB spool: end marker missing");
                int chunk = buffer.getInt(0);
                if (chunk == 0)
                    return wire;
                if (chunk < (plain ? 1 : TAG_BYTES) || chunk > RDB_CHUNK_PLAIN + (plain ? 0 : TAG_BYTES))
                    throw new RespProtocolException("invalid RDB spool chunk length");
                wire += plain ? chunk : chunk - TAG_BYTES;
                channel.position(channel.position() + (plain ? chunk : IV_BYTES + chunk));
            }
        }
    }

    /**
     * Opens the spooled RDB, detecting the on-disk format from the file itself: a plaintext spool
     * wins when present, otherwise the encrypted one is read (and authenticated) regardless of the
     * configured write mode, so recovery after a mode switch keeps working.
     */
    public InputStream openRdb() throws IOException {
        // Length-prefixed chunk framing reads directly off the channel stream; a BufferedInputStream
        // would only add a 64KB hop per 256KB chunk.
        Path plainFile = directory.resolve(RDB_PLAIN_FILE);
        if (Files.exists(plainFile)) {
            DataInputStream input = new DataInputStream(Files.newInputStream(plainFile));
            byte[] magic = input.readNBytes(RDB_MAGIC_PLAIN.length);
            if (!Arrays.equals(magic, RDB_MAGIC_PLAIN)) {
                input.close();
                throw new RespProtocolException("invalid plaintext RDB spool header");
            }
            return new ChunkedPlainInputStream(input);
        }
        DataInputStream input = new DataInputStream(Files.newInputStream(directory.resolve(RDB_ENCRYPTED_FILE)));
        byte[] magic = input.readNBytes(RDB_MAGIC_V2.length);
        if (Arrays.equals(magic, RDB_MAGIC_V2))
            return new ChunkedGcmInputStream(input);
        if (Arrays.equals(magic, RDB_MAGIC))
            return legacyOpenRdb(input);
        input.close();
        throw new RespProtocolException("invalid encrypted RDB spool header");
    }

    /** Pre-V2 spool: CipherInputStream degrades quadratically, so seal small files in one doFinal. */
    private InputStream legacyOpenRdb(DataInputStream input) throws IOException {
        byte[] iv = input.readNBytes(IV_BYTES);
        if (iv.length != IV_BYTES)
            throw new EOFException("truncated encrypted RDB spool header");
        Cipher cipher = cipher(Cipher.DECRYPT_MODE, iv, aad("rdb"));
        long size = Files.size(directory.resolve("full.rdb.enc")) - IV_BYTES - RDB_MAGIC.length;
        if (size > LEGACY_RDB_ONESHOT_LIMIT)
            return new CipherInputStream(input, cipher);
        byte[] encrypted = input.readAllBytes();
        try {
            return new ByteArrayInputStream(cipher.doFinal(encrypted));
        } catch (GeneralSecurityException error) {
            throw new IOException("sync spool authentication failed", error);
        }
    }

    public void saveFullMetadata(String replicationId, long baseOffset) throws IOException {
        Properties metadata = new Properties();
        metadata.setProperty("replicationId", replicationId);
        metadata.setProperty("baseOffset", Long.toString(baseOffset));
        Path temporary = directory.resolve("full.meta.tmp");
        try (OutputStream output = Files.newOutputStream(temporary)) {
            metadata.store(output, "Redis Ops sync spool metadata");
        }
        // The metadata is the commit record of the RDB behind it (ADR-048 §4): it goes to disk only
        // behind the RDB, and its own bytes are pinned before its name is.
        try (FileChannel channel = FileChannel.open(temporary, StandardOpenOption.WRITE)) {
            channel.force(true);
        }
        Files.move(temporary, directory.resolve("full.meta"), StandardCopyOption.REPLACE_EXISTING,
                StandardCopyOption.ATOMIC_MOVE);
        fsyncDirectory();
        bytes = directoryBytes();
    }

    public Optional<FullMetadata> fullMetadata() throws IOException {
        Path path = directory.resolve("full.meta");
        if (!Files.exists(path))
            return Optional.empty();
        Properties metadata = new Properties();
        try (InputStream input = Files.newInputStream(path)) {
            metadata.load(input);
        }
        String replicationId = metadata.getProperty("replicationId");
        String offset = metadata.getProperty("baseOffset");
        if (replicationId == null || offset == null)
            throw new RespProtocolException("invalid full sync spool metadata");
        try {
            return Optional.of(new FullMetadata(replicationId, Long.parseLong(offset)));
        } catch (NumberFormatException error) {
            throw new RespProtocolException("invalid full sync spool metadata", error);
        }
    }

    /**
     * Appends one record and returns as soon as it is in the file. The record is on disk - and may be
     * acknowledged to the source - no earlier than the next flush (ADR-048 §2): by the timer every
     * {@code fsync interval}, by the batch rule once {@code fsync batch bytes} are appended without
     * one, or with every record when the interval is 0.
     *
     * <p>
     * Streams the header and RESP payload directly into the segment (or through chunked AES-GCM
     * encryption) so large commands never allocate full-frame temporary byte arrays (ADR-051).
     */
    public void append(ReplicationCommand command) throws IOException {
        long encodedLen = command.encodedBytes();
        if (encodedLen <= 0 || encodedLen > Integer.MAX_VALUE - MAX_RECORD_OVERHEAD_BYTES)
            throw new RespProtocolException("sync spool record exceeds maximum supported size: " + encodedLen);
        int respLen = (int) encodedLen;
        int plainLen = PLAIN_HEADER_BYTES + respLen;
        long crc32 = command.respCrc32();
        long recordBytes = Integer.BYTES + (long) plainLen
                + (encryption == SpoolEncryption.NONE ? 0L : (long) IV_BYTES + TAG_BYTES);
        synchronized (this) {
            checkFlush();
            if (closed || incompleteAppend)
                throw new IOException("cannot append to a closed or incomplete sync spool");
            // Before anything is written. A record that does not fit under the limit is neither a fault of
            // the disk nor mended by a reconnect - the source would send the same record into a spool as
            // full - so the reader blocks the task on it, and nothing half-counted is left behind. The
            // runners wait at nine tenths of the limit and never inside a transaction, which keeps the
            // tenth for one record, or for the rest of an open one.
            if (bytes + recordBytes > limitBytes)
                throw new SyncBlockedException("BLOCKED_SPOOL_LIMIT_EXCEEDED", "sync spool limit exceeded: "
                        + bytes + " bytes are held and a record of " + recordBytes
                        + " bytes does not fit under " + limitBytes);
            incompleteAppend = true;
            if (commandOutput == null || activeRecordBytes > 0 && segmentSize + recordBytes > segmentBytes)
                rotate();
            long recordStart = segmentSize;
            if (encryption == SpoolEncryption.NONE) {
                commandOutput.writeInt(plainLen);
                commandOutput.writeLong(command.startOffset());
                commandOutput.writeLong(command.endOffset());
                commandOutput.writeLong(crc32);
                commandOutput.writeInt(respLen);
                command.writeResp(commandOutput);
            } else {
                byte[] iv = randomIv();
                Cipher cipher = cipher(Cipher.ENCRYPT_MODE, iv, aad("command:" + activeSegment));
                commandOutput.writeInt(IV_BYTES + plainLen + TAG_BYTES);
                commandOutput.write(iv);
                GcmEncryptingOutputStream gcm = new GcmEncryptingOutputStream(cipher, commandOutput);
                ByteBuffer header = ByteBuffer.allocate(PLAIN_HEADER_BYTES);
                header.putLong(command.startOffset());
                header.putLong(command.endOffset());
                header.putLong(crc32);
                header.putInt(respLen);
                gcm.write(header.array(), 0, PLAIN_HEADER_BYTES);
                command.writeResp(gcm);
                gcm.finish();
            }
            // The file ends on a record boundary from here: a replay captures its size under this lock.
            commandOutput.flush();
            segmentSize += recordBytes;
            bytes += recordBytes;
            appendedBytes += recordBytes;
            appendedEndOffset = command.endOffset();
            activeTailEnd = command.endOffset();
            activeRecordBytes += recordBytes;
            markPositionLocked(activeSegment, recordStart, command.endOffset());
            if (fsyncIntervalMillis == 0)
                forceActiveLocked();
            incompleteAppend = false;
            if (fsyncIntervalMillis > 0 && appendedBytes - syncedBytes >= fsyncBatchBytes)
                requestFlush();
        }
    }

    /**
     * Closes the active segment and schedules its force in order, as a rotation does; the next
     * append opens a fresh segment, so nothing empty is left behind. For a reader that waits on the
     * spool limit: space comes back only as closed segments are deleted behind the applier
     * ({@link #pruneCommandsThrough}), and the active segment closed only when the next record did not
     * fit it - so under a limit below {@code segmentBytes / 0.9} that one segment could hold the spool
     * over the line for good. Nothing to do when nothing was appended since
     * the last seal or rotation, and after {@link #close()}.
     */
    public void sealActiveSegment() throws IOException {
        synchronized (this) {
            checkFlush();
            if (closed || commandOutput == null || activeRecordBytes == 0)
                return;
            sealLocked();
            commandOutput = null;
            commandFile = null;
            activeSegment = -1;
            activeTailEnd = -1;
            activeRecordBytes = 0;
        }
    }

    /** Derives the worst-case on-disk record read limit for a configured maximum RESP frame size. */
    public static long maxRecordBytesForFrame(long maxFrameBytes) {
        if (maxFrameBytes < 1)
            throw new IllegalArgumentException("maxFrameBytes must be positive");
        return Math.addExact(maxFrameBytes, MAX_RECORD_OVERHEAD_BYTES);
    }

    /**
     * When an appended record is made durable (ADR-048 §2): fdatasync runs on the spool timer every
     * {@code intervalMillis}, in the background once {@code batchBytes} are appended without one,
     * and before close. {@code intervalMillis == 0} fdatasyncs every record before append returns.
     * Set before {@link #prepare()}: the timer is armed there.
     */
    public void fsyncPolicy(long intervalMillis, long batchBytes) {
        if (intervalMillis < 0)
            throw new IllegalArgumentException("fsync interval cannot be negative");
        if (batchBytes < 1)
            throw new IllegalArgumentException("fsync batch bytes must be positive");
        this.fsyncIntervalMillis = intervalMillis;
        this.fsyncBatchBytes = batchBytes;
    }

    /**
     * The end offset of the last record on disk: of this run's last flush, or of what the previous
     * owner of the directory left behind. -1 until one is known. Already applied commands may
     * advance the source ACK beyond this boundary.
     */
    public long durableEndOffset() {
        return durableEndOffset;
    }

    /**
     * When the previous owner of this directory appended its last record, in the local clock's
     * milliseconds; -1 when it left no segment. Read at {@link #prepare()}, never of this run's own
     * appends.
     */
    public long lastAppendMillis() {
        return lastAppendMillis;
    }

    /**
     * What runs on the timer's thread behind each of its flushes, for as long as this spool lives.
     * The timer is armed by {@link #prepare()}, so this is set before it.
     */
    void onTimerFlush(Runnable listener) {
        timerFlushListener = listener;
    }

    /** Set by {@link #close()}: a sidecar written behind it is sealed for no one, and refused. */
    boolean isClosed() {
        return closed;
    }

    public List<ReplicationCommand> commandsAfter(long appliedOffset) throws IOException {
        List<ReplicationCommand> result = new ArrayList<>();
        forEachCommandAfter(appliedOffset, result::add);
        return result;
    }

    public void limitCommandRecordReads(long maxBytes) {
        limitCommandReads(maxBytes, commandMaxArguments);
    }

    public void limitCommandReads(long maxRecordBytes, int maxArguments) {
        if (maxRecordBytes < 1 || maxArguments < 1 || maxArguments > ReplicationCommandReader.HARD_MAX_ARGUMENTS)
            throw new IllegalArgumentException("invalid spool record read limit");
        commandRecordReadLimit = maxRecordBytes;
        commandMaxArguments = maxArguments;
    }

    @FunctionalInterface
    public interface CommandConsumer {
        void accept(ReplicationCommand command) throws IOException;
    }

    /** Capture complete record boundaries under the append lock, then stream without retaining backlog. */
    public void forEachCommandAfter(long appliedOffset, CommandConsumer consumer) throws IOException {
        forEachCommandAfter(appliedOffset, limitBytes, consumer);
    }

    /**
     * Streams the records behind the cursor. A record behind it is skipped on its offsets alone: no
     * CRC, no RESP decoding, and in a plain segment no payload read at all - it was going to be dropped.
     */
    public void forEachCommandAfter(long appliedOffset, long maxRecordBytes, CommandConsumer consumer)
            throws IOException {
        record Segment(Path path, long size) {
        }
        List<Segment> snapshot = new ArrayList<>();
        synchronized (this) {
            for (Path path : existingSegments())
                snapshot.add(new Segment(path, Files.size(path)));
        }
        Scan replay = new Scan() {
            @Override
            public Action offsets(long recordOffset, int length, long startOffset, long endOffset) {
                return endOffset > appliedOffset ? Action.DELIVER : Action.SKIP;
            }

            @Override
            public void command(ReplicationCommand command) throws IOException {
                consumer.accept(command);
            }
        };
        for (Segment segment : snapshot)
            walk(segment.path(), segment.size(), maxRecordBytes, replay);
    }

    /**
     * Where a {@link EncryptedSpool#replayCommands replayCommands} of one spool directory stands: a segment
     * of it and a byte position in the segment, in front of the first record not read past. Belongs to one
     * applier; the spool moves it and puts it back in place itself when the segment it stood in was
     * pruned.
     */
    public static final class ReplayCursor {
        /** The directory the position is good for: it is not carried over to another spool's. */
        private Path directory;
        private int segment = -1;
        private long position;
        private long lastDelivered = Long.MIN_VALUE;
        private byte[] readBuffer;

        /** A cursor that stands nowhere: the first replay puts it in place. */
        public ReplayCursor() {
        }

        /** Only the applier uses this cursor. Reuse its scratch array across scans, with fresh stream state. */
        private InputStream buffered(InputStream source) {
            if (readBuffer == null)
                readBuffer = new byte[READ_BUFFER_BYTES];
            return new ReplayInputStream(source, readBuffer);
        }

        /** The segment the cursor stands in, -1 when it stands nowhere. */
        int segment() {
            return segment;
        }

        /** The byte position in that segment, in front of the first record not read past. */
        long position() {
            return position;
        }
    }

    /** A fresh stream resets the read-ahead bounds even after an early stop or a failed scan. */
    private static final class ReplayInputStream extends BufferedInputStream {
        ReplayInputStream(InputStream source, byte[] buffer) {
            super(source, 1); // The smallest legal size; install the cursor's buffer before the first read.
            buf = buffer;
        }
    }

    /** The segments at one moment, with the size each was complete to: -1 for one deleted meanwhile. */
    private record Standing(List<Path> paths, int[] numbers, long[] sizes) {
    }

    /** Ordinary incremental reads end at the configured command count or the published offset (ADR-061). */
    public int replayCommands(ReplayCursor cursor, long afterOffset, long throughOffset, int maxCommands,
            CommandConsumer consumer) throws IOException {
        return replayCommands(cursor, afterOffset, throughOffset, maxCommands, Long.MAX_VALUE, consumer);
    }

    /**
     * Replays from where {@code cursor} stands, for an applier that follows a live stream. Delivers, in
     * order, the records with {@code afterOffset < endOffset <= throughOffset}, at most {@code maxCommands}
     * of them and {@code maxBatchBytes} of segment - a record larger than that alone. Returns how many were
     * delivered: zero when nothing of the range lies behind the cursor.
     * <p>
     * The cursor is left behind the last record delivered. What ends a batch short, the range or its
     * limits, is read by the next call, which also finds what was appended since without a new pass over
     * what was read. A segment is read only as far as it was complete when the call began, so a record
     * being appended is neither cut nor delivered half.
     * <p>
     * The cursor is put back in place at most once per call: when it stands nowhere, in another directory,
     * or in a segment pruned in the meantime. It is then put in front of the first record behind
     * {@code afterOffset}. That, and a cursor left far behind, costs the offsets of at most
     * {@value #POSITION_MARK_BYTES} of records of the segment - a decryption per record in an encrypted
     * spool; a segment this process did not append has no marks and is read from its head.
     */
    public int replayCommands(ReplayCursor cursor, long afterOffset, long throughOffset, int maxCommands,
            long maxBatchBytes, CommandConsumer consumer) throws IOException {
        if (maxCommands <= 0 || maxBatchBytes <= 0)
            return 0;
        if (!directory.equals(cursor.directory)) {
            cursor.directory = directory;
            cursor.segment = -1;
            cursor.position = 0;
            cursor.lastDelivered = Long.MIN_VALUE;
        }
        Standing standing = standing(cursor, afterOffset, throughOffset, maxBatchBytes);
        int[] delivered = {0};
        long[] batchBytes = {0};
        Scan replay = new Scan() {
            @Override
            public boolean wantsMore() {
                // Asked before a record is read: the one that would exceed the batch is not decrypted for
                // its offsets alone.
                return delivered[0] < maxCommands && (delivered[0] == 0 || cursor.lastDelivered < throughOffset);
            }

            @Override
            public Action offsets(long recordOffset, int length, long startOffset, long endOffset) {
                if (endOffset > throughOffset
                        || batchBytes[0] > 0 && batchBytes[0] + Integer.BYTES + length > maxBatchBytes)
                    return Action.STOP;
                if (endOffset <= afterOffset)
                    return Action.SKIP;
                batchBytes[0] += Integer.BYTES + length;
                return Action.DELIVER;
            }

            @Override
            public void command(ReplicationCommand command) throws IOException {
                consumer.accept(command);
                cursor.lastDelivered = command.endOffset();
                delivered[0]++;
            }
        };
        int index = indexOf(standing, cursor.segment);
        boolean repositioned = false;
        while (true) {
            if (index < 0) {
                if (repositioned)
                    break;
                repositioned = true;
                standBehind(cursor, standing, afterOffset);
                index = indexOf(standing, cursor.segment);
                if (index < 0)
                    break;
            }
            Path path = standing.paths().get(index);
            long size = standing.sizes()[index];
            if (size < 0) {
                // Pruned between the listing and here.
                index = -1;
                continue;
            }
            if (cursor.position < size) {
                long from = markedPosition(standing.numbers()[index], cursor.position, afterOffset);
                long stoppedAt = from;
                if (from < size) {
                    try {
                        stoppedAt = walk(path, from, size, limitBytes, cursor, replay);
                    } catch (NoSuchFileException prunedMeanwhile) {
                        index = -1;
                        continue;
                    }
                }
                cursor.position = stoppedAt;
                if (stoppedAt < size)
                    // In front of a record the batch had no room for, or of the first beyond the range.
                    break;
            }
            if (index == standing.paths().size() - 1)
                // Read to where the last segment stood: what is appended after is the next call's.
                break;
            index++;
            cursor.segment = standing.numbers()[index];
            cursor.position = isPlainSegment(standing.paths().get(index)) ? RDB_MAGIC_PLAIN.length : 0;
        }
        return delivered[0];
    }

    /** The segments with the size each was complete to, so that no replay ever reads into a record. */
    private Standing standing(ReplayCursor cursor, long afterOffset, long throughOffset, long maxBatchBytes)
            throws IOException {
        synchronized (this) {
            // The active segment is always last. A cursor already there needs only its complete append boundary.
            if (activeSegment >= 0 && cursor.segment == activeSegment && commandOutput != null)
                return singleSegment(cursor, activeSegmentPath, segmentSize);
            // A consecutive read ending inside a segment sealed here cannot cross its end.
            // At a boundary, after a seek, or on an inherited file discover all following segments as usual.
            SegmentTail tail = segmentTails.get(cursor.segment);
            if (tail != null && tail.endOffset() > afterOffset && cursor.lastDelivered == afterOffset
                    && tail.sealedSize() >= 0 && (throughOffset <= tail.endOffset()
                            || tail.sealedSize() - cursor.position >= maxBatchBytes))
                return singleSegment(cursor, tail.path(), tail.sealedSize());
            replayDirectoryScans++;
            List<Path> paths = existingSegments();
            int count = paths.size();
            int[] numbers = new int[count];
            long[] sizes = new long[count];
            for (int index = 0; index < count; index++) {
                Path path = paths.get(index);
                numbers[index] = segmentNumber(path);
                try {
                    sizes[index] = Files.size(path);
                } catch (NoSuchFileException deletedMeanwhile) {
                    sizes[index] = -1;
                }
            }
            return new Standing(paths, numbers, sizes);
        }
    }

    private static Standing singleSegment(ReplayCursor cursor, Path path, long size) throws IOException {
        try {
            if (Files.size(path) != size || cursor.position > size)
                throw new SyncBlockedException("BLOCKED_REQUIRES_FULL_RESYNC",
                        "spool segment size changed outside the writer");
        } catch (NoSuchFileException missing) {
            throw new SpoolGapException("spool segment is missing", missing);
        }
        return new Standing(List.of(path), new int[]{cursor.segment}, new long[]{size});
    }

    private static int indexOf(Standing standing, int segment) {
        for (int index = 0; index < standing.numbers().length; index++)
            if (standing.numbers()[index] == segment)
                return index;
        return -1;
    }

    /**
     * Puts the cursor in front of the first record behind {@code afterOffset}. A segment known to end no
     * further than that is not opened at all; every other is read from its head for its offsets alone.
     * Behind the last record of the last segment the cursor waits for what is appended.
     */
    private void standBehind(ReplayCursor cursor, Standing standing, long afterOffset) throws IOException {
        int last = standing.paths().size() - 1;
        for (int index = 0; index <= last; index++) {
            Path path = standing.paths().get(index);
            long size = standing.sizes()[index];
            if (size < 0)
                continue;
            SegmentTail tail;
            synchronized (this) {
                tail = segmentTails.get(standing.numbers()[index]);
            }
            if (tail != null && tail.endOffset() <= afterOffset)
                continue;
            long[] inFront = {-1};
            long end;
            try {
                end = walk(path, markedPosition(standing.numbers()[index], recordHead(path), afterOffset), size,
                        limitBytes, cursor, new Scan() {
                            @Override
                            public Action offsets(long recordOffset, int length, long startOffset, long endOffset) {
                                if (endOffset > afterOffset) {
                                    inFront[0] = recordOffset;
                                    return Action.STOP;
                                }
                                return Action.SKIP;
                            }
                        });
            } catch (NoSuchFileException prunedMeanwhile) {
                continue;
            }
            if (inFront[0] >= 0 || index == last) {
                cursor.segment = standing.numbers()[index];
                cursor.position = inFront[0] >= 0 ? inFront[0] : end;
                return;
            }
        }
        cursor.segment = -1;
    }

    /** Where the first record of a segment starts: behind the magic of a plain one. */
    private static long recordHead(Path path) {
        return isPlainSegment(path) ? RDB_MAGIC_PLAIN.length : 0;
    }

    /**
     * Leaves a mark behind a record that starts its segment or stands {@value #POSITION_MARK_BYTES} or
     * more behind the last mark of it: everything before that record ends no further behind in the stream
     * than the record itself. Called under the append lock, the record written and flushed.
     */
    private void markPositionLocked(int number, long position, long endOffset) {
        List<PositionMark> marks = positionMarks.computeIfAbsent(number, ignored -> new ArrayList<>());
        if (marks.isEmpty() || position - marks.get(marks.size() - 1).position() >= POSITION_MARK_BYTES)
            marks.add(new PositionMark(position, endOffset));
    }

    /**
     * Where to start reading segment {@code number} for the first record ending behind {@code after}: the
     * last mark of it known to end no further behind than that, when it lies ahead of {@code from}; else
     * {@code from} itself. Its caller holds no lock: the marks are appended to under the append lock.
     */
    private long markedPosition(int number, long from, long after) {
        synchronized (this) {
            List<PositionMark> marks = positionMarks.get(number);
            if (marks == null)
                return from;
            int behind = 0; // marks[0, behind) end no further behind than after: they lie in stream order
            while (behind < marks.size() && marks.get(behind).endOffset() <= after)
                behind++;
            long marked = behind == 0 ? from : marks.get(behind - 1).position();
            if (marked <= from)
                return from;
            markJumps++;
            return marked;
        }
    }

    public synchronized void discardFullRdb() throws IOException {
        Files.deleteIfExists(directory.resolve(RDB_ENCRYPTED_FILE));
        Files.deleteIfExists(directory.resolve(RDB_ENCRYPTED_FILE + ".tmp"));
        Files.deleteIfExists(directory.resolve(RDB_PLAIN_FILE));
        Files.deleteIfExists(directory.resolve(RDB_PLAIN_FILE + ".tmp"));
        Files.deleteIfExists(directory.resolve("full.meta"));
        bytes = directoryBytes();
    }

    /**
     * Deletes every closed segment whose last record is not behind the cursor. A segment this process
     * closed is known from memory and costs a comparison; one left by an earlier run is read once -
     * its headers only - outside the append lock, so the reader goes on appending meanwhile. Scan the
     * directory at most once per second. Within one segment of the reader's 90% watermark, free known
     * closed segments as soon as the target cursor covers them, even between scans.
     */
    public void pruneCommandsThrough(long appliedOffset) throws IOException {
        long now = nanoTime.getAsLong();
        List<Path> inherited = List.of();
        List<SegmentTail> doomed;
        synchronized (this) {
            pruneThrough = Math.max(appliedOffset, pruneThrough);
            boolean scan = now >= pruneNotBefore;
            if (!scan && (segmentTails.isEmpty() || bytes < limitBytes - limitBytes / 10 - segmentBytes))
                return;
            doomed = new ArrayList<>();
            if (scan) {
                pruneNotBefore = now + PRUNE_INTERVAL_NANOS;
                pruneDirectoryScans++;
                inherited = new ArrayList<>();
                for (Path path : existingSegments()) {
                    int number = segmentNumber(path);
                    if (number == activeSegment || sealed.containsKey(number))
                        continue;
                    SegmentTail tail = segmentTails.get(number);
                    if (tail == null)
                        inherited.add(path);
                    else if (tail.endOffset() <= appliedOffset)
                        doomed.add(tail);
                }
            } else {
                for (SegmentTail tail : segmentTails.values()) {
                    if (tail.endOffset() > appliedOffset || sealed.containsKey(segmentNumber(tail.path())))
                        break;
                    doomed.add(tail);
                }
            }
        }
        for (Path path : inherited) {
            long endOffset = lastRecordOffset(path);
            SegmentTail tail = new SegmentTail(path, endOffset, Files.size(path), -1);
            if (endOffset <= appliedOffset)
                deleteSegment(tail);
            else
                synchronized (this) {
                    segmentTails.putIfAbsent(segmentNumber(path), tail);
                }
        }
        for (SegmentTail tail : doomed)
            deleteSegment(tail);
    }

    /**
     * The end offset of the last record of a segment this process did not close. Checks the framing
     * of every record, and the authentication of an encrypted one, so a segment that cannot be
     * replayed is not deleted either.
     */
    private long lastRecordOffset(Path path) throws IOException {
        long[] last = {-1};
        walk(path, Files.size(path), limitBytes, new Scan() {
            @Override
            public Action offsets(long recordOffset, int length, long startOffset, long endOffset) {
                last[0] = endOffset;
                return Action.SKIP;
            }
        });
        return last[0];
    }

    /**
     * Takes a deleted segment off the books only as its file is really gone. What is taken off is what
     * went on when it was written or first read: the 4 bytes of a plain segment's magic never counted.
     */
    private void deleteSegment(SegmentTail tail) throws IOException {
        if (!Files.deleteIfExists(tail.path()))
            return;
        int number = segmentNumber(tail.path());
        synchronized (this) {
            segmentTails.remove(number, tail);
            positionMarks.remove(number);
            bytes -= tail.accountedBytes();
        }
    }

    void metrics(SyncFlowMetrics metrics) {
        this.metrics = metrics;
    }

    long observedBytes() {
        return bytes;
    }

    long unflushedBytes() {
        return Math.max(0, appendedBytes - syncedBytes);
    }

    public synchronized long bytes() {
        return bytes;
    }

    /** Existing quota counters at one complete record boundary, without scanning the directory. */
    record Usage(long usedBytes, long limitBytes, long appendedBytes, long appendedEndOffset) {
    }

    synchronized Usage usage() {
        return new Usage(bytes, limitBytes, appendedBytes, appendedEndOffset);
    }

    public Path directory() {
        return directory;
    }

    /**
     * The sidecar {@code name} of the epoch directory, unsealed; null when there is none. Sealed
     * like the segments under AES_GCM, with an AAD of its own so that no other file of this spool
     * passes for it.
     */
    byte[] readSidecar(String name) throws IOException {
        Path path = directory.resolve(name);
        if (!Files.isRegularFile(path))
            return null;
        byte[] file = Files.readAllBytes(path);
        if (encryption == SpoolEncryption.NONE)
            return file;
        if (file.length < IV_BYTES + TAG_BYTES)
            throw new IOException("truncated sync spool sidecar " + name);
        byte[] iv = Arrays.copyOf(file, IV_BYTES);
        try {
            return cipher(Cipher.DECRYPT_MODE, iv, aad("sidecar:" + name))
                    .doFinal(file, IV_BYTES, file.length - IV_BYTES);
        } catch (GeneralSecurityException error) {
            throw new IOException("sync spool sidecar authentication failed: " + name, error);
        }
    }

    /**
     * Replaces the sidecar {@code name} with {@code plain} in one move, so that a start finds either
     * the whole of the old file or the whole of the new; {@code durable} pins its bytes and its
     * directory entry first. The sidecar is outside the spool's limit: it is not stream. Written
     * before {@link #close()}, which zeroes the key it is sealed with.
     */
    void writeSidecar(String name, byte[] plain, boolean durable) throws IOException {
        if (closed)
            throw new IOException("sync spool task " + taskId + ": sidecar " + name
                    + " is written after the spool was closed");
        Path temporary = directory.resolve(name + ".tmp");
        byte[] file = plain;
        if (encryption != SpoolEncryption.NONE) {
            byte[] iv = randomIv();
            byte[] sealed = seal(iv, aad("sidecar:" + name), plain);
            file = new byte[IV_BYTES + sealed.length];
            System.arraycopy(iv, 0, file, 0, IV_BYTES);
            System.arraycopy(sealed, 0, file, IV_BYTES, sealed.length);
        }
        Files.write(temporary, file, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING);
        if (durable) {
            try (FileChannel channel = FileChannel.open(temporary, StandardOpenOption.WRITE)) {
                channel.force(true);
            }
        }
        Files.move(temporary, directory.resolve(name), StandardCopyOption.REPLACE_EXISTING,
                StandardCopyOption.ATOMIC_MOVE);
        if (durable)
            fsyncDirectory();
    }

    private void releaseRuntimeFiles() {
        // Only the private, randomly allocated run directory, with its owner lock still held.
        try (var files = Files.list(directory)) {
            for (Path file : files.toList())
                if (!file.getFileName().toString().equals(".owner.lock"))
                    Files.deleteIfExists(file);
        } catch (IOException failure) {
            log.warn("Deferring cleanup of runtime buffer for task {}", taskId);
        }
    }

    @Override
    public void close() {
        synchronized (this) {
            if (closed)
                return;
            closed = true;
        }
        wakeFlush.release();
        flushLock.lock();
        try {
            boolean durable = !incompleteAppend && flushFailure == null;
            try {
                if (durable)
                    flushThrough(appendedBytes, metrics == null ? null : metrics.lockedForce);
            } catch (IOException error) {
                durable = false;
                log.warn("Sync spool task {}: failed to drain segments on close", taskId, error);
            }
            synchronized (this) {
                if (commandOutput != null) {
                    if (!commandFile.getChannel().isOpen())
                        durable = false;
                    try {
                        commandOutput.close();
                    } catch (IOException error) {
                        durable = false;
                    }
                    commandOutput = null;
                    commandFile = null;
                }
                if (key != null)
                    Arrays.fill(key, (byte) 0);
                if (prepared && directoryLock != null) {
                    if (runtimeOnly)
                        releaseRuntimeFiles();
                    else if (durable && !incompleteAppend)
                        markCleanLocked();
                }
                closeLock();
                if (runtimeOnly && prepared) {
                    try {
                        Files.deleteIfExists(directory.resolve(".owner.lock"));
                        Files.deleteIfExists(directory);
                    } catch (IOException error) {
                        log.warn("Retaining closed runtime spool for task {}", taskId);
                    }
                }
            }
        } finally {
            flushLock.unlock();
        }
    }

    /**
     * The marker the next start of this directory goes by: what this one leaves behind is on disk and
     * whole, so its tail needs no check. It says how far that is, the durable end, which the next
     * owner acknowledges up to before it has flushed anything of its own. Its own bytes and its
     * directory entry are pinned with it, or the marker could survive what it vouches for.
     */
    private void markCleanLocked() {
        Path marker = directory.resolve(CLEAN_CLOSE_MARKER);
        try {
            Files.write(marker, Long.toString(durableEndOffset).getBytes(StandardCharsets.US_ASCII),
                    StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING);
            try (FileChannel channel = FileChannel.open(marker, StandardOpenOption.WRITE)) {
                channel.force(true);
            }
            fsyncDirectory();
        } catch (IOException error) {
            // Nothing is wrong with the spool itself; the next start only pays for the tail check.
            log.warn("Sync spool task {}: the clean-close marker of {} is not written: {}", taskId, directory,
                    error.toString());
        }
    }

    /**
     * Pins the directory entries as they are now. Best effort: on a failure they may still change, or
     * come back, after a power loss.
     */
    private void fsyncDirectory() {
        fsyncDirectory(directory);
    }

    private void fsyncDirectory(Path pinned) {
        try (FileChannel channel = FileChannel.open(pinned, StandardOpenOption.READ)) {
            channel.force(true);
        } catch (IOException error) {
            log.warn("Sync spool task {}: the directory entries of {} are not pinned: {}", taskId, pinned,
                    error.toString());
        }
    }

    /**
     * Creates the directories of {@code path} that are missing and pins each new one's entry with its
     * parent's: the files in a directory are worth no more than the directory's own name after a
     * power loss.
     */
    private void createDirectoriesPinned(Path path) throws IOException {
        Deque<Path> missing = new ArrayDeque<>();
        for (Path current = path; current != null && !Files.isDirectory(current); current = current
                .getParent())
            missing.addFirst(current);
        for (Path created : missing) {
            try {
                Files.createDirectory(created);
            } catch (FileAlreadyExistsException raced) {
                // Created meanwhile: by another spool of this worker, for which it is a parent.
                if (!Files.isDirectory(created))
                    throw raced;
            }
            // The first level of a relative path is named in the working directory: nothing to pin.
            if (created.getParent() != null)
                fsyncDirectory(created.getParent());
        }
    }

    private ReplicationCommand decodeCommand(byte[] plain) throws IOException {
        if (plain.length < PLAIN_HEADER_BYTES)
            throw new RespProtocolException("invalid command spool payload");
        long start = readOffset(plain, 0);
        long end = readOffset(plain, 8);
        long expectedCrc = readOffset(plain, 16);
        int length = ((plain[24] & 0xFF) << 24) | ((plain[25] & 0xFF) << 16)
                | ((plain[26] & 0xFF) << 8) | (plain[27] & 0xFF);
        if (length <= 0 || length > plain.length - PLAIN_HEADER_BYTES)
            throw new RespProtocolException("invalid command spool payload");
        CRC32 crc = new CRC32();
        crc.update(plain, PLAIN_HEADER_BYTES, length);
        if (crc.getValue() != expectedCrc)
            throw new RespProtocolException("sync spool record CRC mismatch");
        ByteArrayInputStream wire = new ByteArrayInputStream(plain, PLAIN_HEADER_BYTES, length);
        ReplicationCommand command = new RespCodec(wire, OutputStream.nullOutputStream())
                .readReplicationCommand(length, commandMaxArguments, start, end);
        if (wire.available() != 0)
            throw new RespProtocolException("spooled command has trailing bytes: " + wire.available());
        return command;
    }

    /** The payload of a plain record straight off the segment: [crc32][respLen][RESP]. */
    private ReplicationCommand decodeCommand(long startOffset, long endOffset, DataInputStream input, int payload)
            throws IOException {
        long expectedCrc = input.readLong();
        int length = input.readInt();
        if (length <= 0 || length > payload - 12)
            throw new RespProtocolException("invalid command spool payload");
        CRC32 crc = new CRC32();
        LimitedInputStream limited = new LimitedInputStream(input, length);
        CheckedInputStream checked = new CheckedInputStream(limited, crc);
        ReplicationCommand command = new RespCodec(checked, OutputStream.nullOutputStream())
                .readReplicationCommand(length, commandMaxArguments, startOffset, endOffset);
        if (limited.remaining() != 0)
            throw new RespProtocolException("spooled command has trailing bytes: " + limited.remaining());
        if (crc.getValue() != expectedCrc)
            throw new RespProtocolException("sync spool record CRC mismatch");
        skipFully(input, payload - 12 - length);
        return command;
    }

    /** No open writer is retained by a pending seal. The flusher opens one path at a time. */
    private void sealLocked() throws IOException {
        if (!commandFile.getChannel().isOpen())
            throw new ClosedChannelException();
        commandOutput.close();
        segmentTails.put(activeSegment,
                new SegmentTail(activeSegmentPath, activeTailEnd, activeRecordBytes, segmentSize));
        if (appendedBytes > syncedBytes) {
            sealed.put(activeSegment, new FlushPoint(activeSegment, activeSegmentPath, appendedBytes, activeTailEnd));
            pendingSegments = sealed.size();
            requestFlush();
        }
    }

    private void rotate() throws IOException {
        if (commandOutput != null)
            sealLocked();
        activeSegment = segment++;
        activeTailEnd = -1;
        activeRecordBytes = 0;
        boolean plain = encryption == SpoolEncryption.NONE;
        Path path = segmentPath(activeSegment);
        activeSegmentPath = path;
        commandFile = new FileOutputStream(path.toFile(), true);
        commandOutput = new DataOutputStream(new BufferedOutputStream(commandFile, 64 * 1024));
        if (Files.size(path) == 0) {
            // Plain segments carry the magic at the file head so reads self-identify the record
            // format; a rotated segment is always a fresh file, so the header is written exactly once.
            if (plain) {
                commandOutput.write(RDB_MAGIC_PLAIN);
                segmentSize = RDB_MAGIC_PLAIN.length;
            } else {
                segmentSize = 0;
            }
            // The new file's name goes to disk before any record in it is vouched for, in either
            // format: a record is only ever forced as data, never as a directory entry.
            commandOutput.flush();
            if (fsyncIntervalMillis == 0)
                pinSegment(activeSegment);
        } else {
            segmentSize = Files.size(path);
        }
    }

    /** fdatasync of the active segment as far as it is appended; its caller holds the append lock. */
    private void forceActiveLocked() throws IOException {
        commandOutput.flush();
        forceSegment(commandFile.getChannel(), metrics == null ? null : metrics.lockedForce);
        lockedSegmentForces++;
        syncedBytes = appendedBytes;
        durableEndOffset = appendedEndOffset;
        durableChanged();
    }

    void flushDurable() throws IOException {
        flushDurable(false);
    }

    private void pinSegment(int number) throws IOException {
        if (number <= pinnedSegment)
            return;
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        }
        pinnedSegment = number;
    }

    private void forceSegment(FileChannel channel, io.micrometer.core.instrument.Timer timer) throws IOException {
        long start = System.nanoTime();
        try {
            channel.force(false);
        } catch (IOException failed) {
            if (metrics != null && fsyncIntervalMillis == 0)
                metrics.forceFailures.increment();
            throw failed;
        } finally {
            if (timer != null)
                timer.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
        }
    }

    /** Serialize manual, timer and shutdown flushes without holding up the appender during I/O. */
    private void flushDurable(boolean requested) throws IOException {
        flushLock.lock();
        try {
            if (closed)
                return;
            long goal;
            synchronized (this) {
                goal = requested ? requestedThrough : appendedBytes;
            }
            flushThrough(goal, metrics == null ? null : requested ? metrics.thresholdForce : metrics.timerForce);
        } finally {
            flushLock.unlock();
        }
    }

    private void flushThrough(long goal, io.micrometer.core.instrument.Timer timer) throws IOException {
        while (syncedBytes < goal) {
            FlushPoint point;
            synchronized (this) {
                if (!sealed.isEmpty()) {
                    point = sealed.firstEntry().getValue();
                } else {
                    if (commandFile == null || !commandFile.getChannel().isOpen())
                        throw new ClosedChannelException();
                    point = new FlushPoint(activeSegment, activeSegmentPath, appendedBytes, appendedEndOffset);
                }
            }
            // A separate handle survives concurrent rotation. No segment is prunable while pending.
            try (var channel = FileChannel.open(point.path(), StandardOpenOption.WRITE)) {
                pinSegment(point.segment());
                forceSegment(channel, timer);
            }
            SegmentTail prune = null;
            synchronized (this) {
                syncedBytes = point.bytes();
                durableEndOffset = point.offset();
                // A rotation during the force may have sealed a longer prefix of the same file.
                if (sealed.remove(point.segment(), point)) {
                    pendingSegments = sealed.size();
                    if (point.offset() <= pruneThrough)
                        prune = segmentTails.get(point.segment());
                }
            }
            durableChanged();
            if (prune != null)
                deleteSegment(prune);
        }
    }

    private void runFlushTimer() {
        try {
            long interval = TimeUnit.MILLISECONDS.toNanos(fsyncIntervalMillis);
            long due = System.nanoTime() + interval;
            while (!closed) {
                boolean requested = wakeFlush.tryAcquire(Math.max(0, due - System.nanoTime()), TimeUnit.NANOSECONDS);
                if (closed)
                    return;
                if (requested && due - System.nanoTime() > 0)
                    flushBackground(true);
                else {
                    flushOnTimer();
                    due = System.nanoTime() + interval;
                }
                if (flushFailure != null)
                    return;
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private void flushBackground(boolean requested) {
        try {
            flushDurable(requested);
        } catch (IOException error) {
            if (metrics != null)
                metrics.forceFailures.increment();
            flushFailure = error;
            log.error("Sync spool task {}: cannot flush past durable offset {}", taskId, durableEndOffset, error);
        }
    }

    void flushOnTimer() {
        flushBackground(false);
        if (closed)
            return;
        Runnable listener = timerFlushListener;
        if (listener == null)
            return;
        try {
            listener.run();
        } catch (RuntimeException failure) {
            long now = System.nanoTime();
            if (now - flushFailureLoggedNanos >= TimeUnit.SECONDS.toNanos(10)) {
                flushFailureLoggedNanos = now;
                log.warn("Sync spool task {}: what listens for the timer's flush failed: {}", taskId,
                        failure.toString());
            }
        }
    }

    /** What a traversal does with a record once its offsets are read. */
    private enum Action {
        /** Build the command and hand it to the scan. */
        DELIVER,
        /** Read past it; nothing of it is checked. */
        SKIP,
        /** Read its payload and check it is whole, without building the command. */
        CHECK,
        /** Stop in front of it. */
        STOP
    }

    private interface Scan {
        /** Asked before a record is read at all; a scan that has had enough stops without reading one more. */
        default boolean wantsMore() {
            return true;
        }

        /** Asked before the payload is touched - of an encrypted record, behind its decryption. */
        Action offsets(long recordOffset, int length, long startOffset, long endOffset) throws IOException;

        /** The command of a record answered with DELIVER. */
        default void command(ReplicationCommand command) throws IOException {
        }

        /** A record answered with CHECK that is whole: its CRC was right, or it authenticated. */
        default void verified(long recordOffset, int length, long endOffset) throws IOException {
        }
    }

    private long walk(Path path, long size, long maxRecordBytes, Scan scan) throws IOException {
        return walk(path, 0, size, maxRecordBytes, null, scan);
    }

    /**
     * Reads the records of one segment as far as {@code size}, the boundary its caller captured, and
     * asks the scan about each one before its payload is touched. Returns the offset behind the last
     * record read, or the one the scan stopped at. {@code start} is a record boundary a cursor stands at;
     * what lies before it is skipped unread.
     */
    private long walk(Path path, long start, long size, long maxRecordBytes, ReplayCursor cursor, Scan scan)
            throws IOException {
        boolean plainSegment = isPlainSegment(path);
        long position = 0;
        try (InputStream source = Files.newInputStream(path)) {
            // Check the header on every open, but seek before enabling read-ahead. Otherwise each
            // small batch at the live tail also reads the first 256 KiB of the segment.
            if (plainSegment) {
                byte[] magic = source.readNBytes(RDB_MAGIC_PLAIN.length);
                if (!Arrays.equals(magic, RDB_MAGIC_PLAIN))
                    throw new RespProtocolException("invalid plaintext spool segment header");
                position = RDB_MAGIC_PLAIN.length;
            }
            if (start > position) {
                source.skipNBytes(start - position);
                position = start;
            }
            var input = new DataInputStream(cursor == null
                    ? new BufferedInputStream(source, READ_BUFFER_BYTES)
                    : cursor.buffered(source));
            int fileSegment = segmentNumber(path);
            while (position < size) {
                if (!scan.wantsMore())
                    return position;
                long remaining = size - position;
                if (remaining < Integer.BYTES)
                    throw new EOFException("truncated spool record header");
                long recordOffset = position;
                int length = input.readInt();
                remaining -= Integer.BYTES;
                if (plainSegment) {
                    if (length < PLAIN_HEADER_BYTES || length > remaining)
                        throw new RespProtocolException("invalid plaintext spool record length=" + length
                                + " (remaining=" + remaining + ", segment=" + path.getFileName()
                                + ", position=" + recordOffset + ")");
                    long effectiveMax = Math.min(Math.min(limitBytes, maxRecordBytes), commandRecordReadLimit);
                    if (length > effectiveMax)
                        throw new SpoolRecordLimitExceededException("plaintext spool record length=" + length
                                + " exceeds read limit=" + effectiveMax + " (segment=" + path.getFileName()
                                + ", position=" + recordOffset
                                + "; raise sync.engine.replication-max-frame-bytes)");
                    long startOffset = input.readLong();
                    long endOffset = input.readLong();
                    int payload = length - 2 * Long.BYTES;
                    Action action = scan.offsets(recordOffset, length, startOffset, endOffset);
                    if (action == Action.STOP)
                        return recordOffset;
                    if (action == Action.SKIP)
                        skipFully(input, payload);
                    else if (action == Action.CHECK) {
                        verifyPayload(input, payload);
                        scan.verified(recordOffset, length, endOffset);
                    } else
                        scan.command(decodeCommand(startOffset, endOffset, input, payload));
                    position = recordOffset + Integer.BYTES + length;
                    continue;
                }
                if (length < IV_BYTES + TAG_BYTES || length > remaining)
                    throw new RespProtocolException("invalid encrypted spool record length=" + length
                            + " (remaining=" + remaining + ", segment=" + path.getFileName()
                            + ", position=" + recordOffset + ")");
                long effectiveMax = Math.min(Math.min(limitBytes, maxRecordBytes), commandRecordReadLimit);
                if (length > effectiveMax)
                    throw new SpoolRecordLimitExceededException("encrypted spool record length=" + length
                            + " exceeds read limit=" + effectiveMax + " (segment=" + path.getFileName()
                            + ", position=" + recordOffset
                            + "; raise sync.engine.replication-max-frame-bytes)");
                // The record length is now bounded by the snapshot and the configured read
                // limits. Fill the final array directly instead of joining temporary chunks.
                byte[] iv = new byte[IV_BYTES];
                byte[] encrypted = new byte[length - IV_BYTES];
                try {
                    input.readFully(iv);
                    input.readFully(encrypted);
                } catch (EOFException truncated) {
                    throw new EOFException("truncated encrypted spool record");
                }
                byte[] plain;
                try {
                    plain = cipher(Cipher.DECRYPT_MODE, iv, aad("command:" + fileSegment)).doFinal(encrypted);
                } catch (Exception error) {
                    throw new SpoolAuthenticationException("sync spool authentication failed", error);
                }
                if (plain.length < 2 * Long.BYTES)
                    throw new RespProtocolException("invalid command spool payload");
                long startOffset = readOffset(plain, 0);
                long endOffset = readOffset(plain, 8);
                Action action = scan.offsets(recordOffset, length, startOffset, endOffset);
                if (action == Action.STOP)
                    return recordOffset;
                // The record authenticated as a whole: nothing else is left to check of it.
                if (action == Action.CHECK)
                    scan.verified(recordOffset, length, endOffset);
                else if (action == Action.DELIVER)
                    scan.command(decodeCommand(plain));
                position = recordOffset + Integer.BYTES + length;
            }
        }
        return position;
    }

    /** The payload of a plain record read whole, its CRC checked and nothing built from it. */
    private static void verifyPayload(DataInputStream input, int payload) throws IOException {
        long expectedCrc = input.readLong();
        int length = input.readInt();
        if (length < 0 || length > payload - 12)
            throw new RespProtocolException("invalid command spool payload");
        java.util.zip.CRC32 crc = new java.util.zip.CRC32();
        byte[] buffer = new byte[(int) Math.min(length, READ_BUFFER_BYTES)];
        int outstanding = length;
        while (outstanding > 0) {
            int count = input.read(buffer, 0, Math.min(outstanding, buffer.length));
            if (count < 0)
                throw new EOFException("truncated plaintext spool record");
            crc.update(buffer, 0, count);
            outstanding -= count;
        }
        if (crc.getValue() != expectedCrc)
            throw new RespProtocolException("sync spool record CRC mismatch");
        skipFully(input, payload - 12 - length);
    }

    /** The durable end the previous owner of this directory left behind: what its marker says. */
    private long cleanCloseEnd(Path marker) {
        try {
            return Long.parseLong(Files.readString(marker, StandardCharsets.US_ASCII).trim());
        } catch (IOException | NumberFormatException error) {
            log.warn("Sync spool task {}: the clean-close marker of {} is unreadable: {}", taskId, directory,
                    error.toString());
            return -1;
        }
    }

    /**
     * A crash may now leave more than one segment unflushed. Never publish a later tail over a
     * damaged predecessor. Only the final file may be repaired without discarding a later file.
     * Clean shutdowns still use the existing marker without scanning data.
     */
    private long truncateTornTail() throws IOException {
        List<Path> segments = existingSegments();
        Long[] previousEnd = {null};
        for (int index = 0; index < segments.size(); index++) {
            Path path = segments.get(index);
            if (!isPlainSegment(path) && key == null)
                return -1;
            verifySegment(path, previousEnd, index == segments.size() - 1);
        }
        if (!segments.isEmpty())
            pinSegment(segmentNumber(segments.getLast()));
        return previousEnd[0] == null ? -1 : previousEnd[0];
    }

    private void verifySegment(Path last, Long[] previousEnd, boolean repairTail) throws IOException {
        long size = Files.size(last);
        long[] whole = {isPlainSegment(last) ? RDB_MAGIC_PLAIN.length : 0L};
        Long before = previousEnd[0];
        long cut;
        try {
            cut = walk(last, size, limitBytes, new Scan() {
                @Override
                public Action offsets(long recordOffset, int length, long startOffset, long endOffset) {
                    if (previousEnd[0] != null && startOffset > previousEnd[0] + 1)
                        // A hole: what lies in it never reached the disk, and nothing behind it is
                        // known to be whole either.
                        return Action.STOP;
                    return Action.CHECK;
                }

                @Override
                public void verified(long recordOffset, int length, long endOffset) {
                    previousEnd[0] = endOffset;
                    whole[0] = recordOffset + Integer.BYTES + length;
                }
            });
        } catch (SpoolRecordLimitExceededException exceeded) {
            // Complete on-disk record exceeding a lowered configured read limit must fail closed
            // rather than be truncated as a torn tail (ADR-051).
            throw exceeded;
        } catch (EOFException | RespProtocolException | SpoolAuthenticationException torn) {
            if (!repairTail)
                throw torn;
            cut = whole[0];
        }
        if (!repairTail && (cut != size || Objects.equals(before, previousEnd[0])))
            throw new RespProtocolException("non-contiguous sealed spool segment");
        if (cut < size) {
            try (FileChannel channel = FileChannel.open(last, StandardOpenOption.WRITE)) {
                channel.truncate(cut);
            }
            log.warn(
                    "Sync spool task {}: segment {} ended {} bytes past its last whole record and was cut back to {} bytes",
                    taskId, last.getFileName(), size - cut, cut);
        }
        // What was just read may be the page cache's, not the disk's: a process can die without a
        // reboot. Behind this the end published is on disk whichever way the last owner went.
        try (FileChannel channel = FileChannel.open(last, StandardOpenOption.WRITE)) {
            channel.force(false);
        }
    }

    private static boolean isPlainSegment(Path path) {
        return path.getFileName().toString().endsWith(".pseg");
    }

    private static long readOffset(byte[] record, int at) {
        long value = 0;
        for (int index = 0; index < Long.BYTES; index++)
            value = (value << 8) | record[at + index] & 0xFFL;
        return value;
    }

    /** DataInputStream.skipBytes takes an int; the payload behind a record may be larger. */
    private static void skipFully(DataInputStream input, long bytes) throws IOException {
        while (bytes > 0) {
            long skipped = input.skip(bytes);
            if (skipped > 0)
                bytes -= skipped;
            else if (input.read() < 0)
                throw new EOFException("truncated plaintext spool record");
            else
                bytes--;
        }
    }

    /** Only a segment sealed here has a known exact file size, including the plain segment magic. */
    private record SegmentTail(Path path, long endOffset, long accountedBytes, long sealedSize) {
    }

    /** Where a record this process appended starts in its segment, and where it ends in the stream. */
    private record PositionMark(long position, long endOffset) {
    }

    /** An encrypted record that did not authenticate: a torn one, or sealed with another key. */
    private static final class SpoolAuthenticationException extends IOException {
        SpoolAuthenticationException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /** Caps reads from an underlying stream to an exact byte length without copying into a buffer. */
    private static final class LimitedInputStream extends InputStream {
        private final InputStream delegate;
        private int remaining;

        LimitedInputStream(InputStream delegate, int limit) {
            this.delegate = delegate;
            this.remaining = limit;
        }

        int remaining() {
            return remaining;
        }

        @Override
        public int read() throws IOException {
            if (remaining <= 0)
                return -1;
            int value = delegate.read();
            if (value >= 0)
                remaining--;
            return value;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (len == 0)
                return 0;
            if (remaining <= 0)
                return -1;
            int count = delegate.read(b, off, Math.min(len, remaining));
            if (count > 0)
                remaining -= count;
            return count;
        }
    }

    /**
     * Streams plaintext bytes into an AES-GCM {@link Cipher} in chunks and writes ciphertext straight
     * to {@code sink}, avoiding full-frame temporary plaintext and ciphertext arrays (ADR-051).
     */
    private static final class GcmEncryptingOutputStream extends OutputStream {
        private final Cipher cipher;
        private final OutputStream sink;
        private final byte[] inBuf = new byte[CIPHER_STREAM_CHUNK_BYTES];
        private byte[] outBuf;
        private int inPos;

        GcmEncryptingOutputStream(Cipher cipher, OutputStream sink) {
            this.cipher = cipher;
            this.sink = sink;
            this.outBuf = new byte[cipher.getOutputSize(CIPHER_STREAM_CHUNK_BYTES)];
        }

        @Override
        public void write(int b) throws IOException {
            if (inPos == inBuf.length)
                flushChunk();
            inBuf[inPos++] = (byte) b;
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            while (len > 0) {
                if (inPos == 0 && len >= inBuf.length) {
                    int step = Math.min(len, inBuf.length);
                    encryptChunk(b, off, step);
                    off += step;
                    len -= step;
                } else {
                    int space = inBuf.length - inPos;
                    int copy = Math.min(space, len);
                    System.arraycopy(b, off, inBuf, inPos, copy);
                    inPos += copy;
                    off += copy;
                    len -= copy;
                    if (inPos == inBuf.length)
                        flushChunk();
                }
            }
        }

        void finish() throws IOException {
            if (inPos > 0)
                flushChunk();
            try {
                int outNeeded = cipher.getOutputSize(0);
                if (outBuf.length < outNeeded)
                    outBuf = new byte[outNeeded];
                int n = cipher.doFinal(outBuf, 0);
                if (n > 0)
                    sink.write(outBuf, 0, n);
            } catch (GeneralSecurityException error) {
                throw new IOException("cannot encrypt sync spool record", error);
            }
        }

        private void flushChunk() throws IOException {
            encryptChunk(inBuf, 0, inPos);
            inPos = 0;
        }

        private void encryptChunk(byte[] src, int off, int len) throws IOException {
            try {
                int outNeeded = cipher.getOutputSize(len);
                if (outBuf.length < outNeeded)
                    outBuf = new byte[outNeeded];
                int n = cipher.update(src, off, len, outBuf, 0);
                if (n > 0)
                    sink.write(outBuf, 0, n);
            } catch (GeneralSecurityException error) {
                throw new IOException("cannot encrypt sync spool record", error);
            }
        }
    }

    private List<Path> existingSegments() throws IOException {
        if (!Files.exists(directory))
            return List.of();
        try (var paths = Files.list(directory)) {
            return paths.filter(x -> x.getFileName().toString().matches("commands-\\d{8}\\.p?seg"))
                    .sorted().toList();
        }
    }

    /** The newest modification time of the segments, -1 when there are none: when the last append was. */
    private static long lastAppendMillis(List<Path> segments) throws IOException {
        long latest = -1;
        for (Path path : segments)
            latest = Math.max(latest, Files.getLastModifiedTime(path).toMillis());
        return latest;
    }

    private Path segmentPath(int number) {
        String extension = encryption == SpoolEncryption.NONE ? "pseg" : "seg";
        return directory.resolve("commands-%08d.%s".formatted(number, extension));
    }

    private int segmentNumber(Path path) {
        String name = path.getFileName().toString();
        return Integer.parseInt(name.substring(9, 17));
    }

    private long directoryBytes() throws IOException {
        if (!Files.exists(directory))
            return 0;
        try (var paths = Files.list(directory)) {
            return paths.filter(Files::isRegularFile)
                    .filter(path -> isStreamFile(path.getFileName().toString()))
                    .mapToLong(path -> {
                        try {
                            return Files.size(path);
                        } catch (IOException error) {
                            throw new UncheckedIOException(error);
                        }
                    }).sum();
        } catch (UncheckedIOException error) {
            throw error.getCause();
        }
    }

    private void ensureLimit() {
        if (bytes > limitBytes)
            throw new IllegalStateException("sync spool limit exceeded");
    }

    /** Whether a file of the epoch directory is stream, and so on the books: neither the lock nor a sidecar. */
    private static boolean isStreamFile(String name) {
        return !".owner.lock".equals(name) && !name.startsWith(SIDECAR_PREFIX);
    }

    private Cipher cipher(int mode, byte[] iv, byte[] aad) {
        if (key == null)
            throw new IllegalStateException("an encrypted spool exists but no spool key is available"
                    + " (configure REDIS_OPS_CREDENTIAL_KEYS or write with spool-encryption=NONE)");
        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(mode, new SecretKeySpec(key, "AES"), new GCMParameterSpec(TAG_BITS, iv));
            cipher.updateAAD(aad);
            return cipher;
        } catch (Exception error) {
            throw new IllegalStateException("cannot initialize sync spool cipher", error);
        }
    }

    private byte[] aad(String kind) {
        return ("redis-ops:sync-spool:" + taskId + ":" + kind).getBytes(StandardCharsets.US_ASCII);
    }

    private void closeLock() {
        if (directoryLock != null) {
            try {
                directoryLock.release();
            } catch (IOException ignored) {
                // Best effort during shutdown.
            }
            directoryLock = null;
        }
        if (lockChannel != null) {
            try {
                lockChannel.close();
            } catch (IOException ignored) {
                // Best effort during shutdown.
            }
            lockChannel = null;
        }
    }

    private static byte[] randomIv() {
        byte[] iv = new byte[IV_BYTES];
        RANDOM.nextBytes(iv);
        return iv;
    }

    private byte[] seal(byte[] iv, byte[] aad, byte[] plain) throws IOException {
        return seal(iv, aad, plain, plain.length);
    }

    /** Encrypts plain[0..length) without copying when the caller passes the whole buffer. */
    private byte[] seal(byte[] iv, byte[] aad, byte[] plain, int length) throws IOException {
        try {
            Cipher cipher = cipher(Cipher.ENCRYPT_MODE, iv, aad);
            return length == plain.length ? cipher.doFinal(plain) : cipher.doFinal(plain, 0, length);
        } catch (GeneralSecurityException error) {
            throw new IOException("cannot encrypt sync spool chunk", error);
        }
    }

    private long writeChunkedFixed(InputStream source, DataOutputStream out, long length, LongConsumer progress)
            throws IOException {
        return RdbTransferReader.readFixed(source, length, progress, (chunk, read) -> writeChunk(out, chunk, read));
    }

    private long writeChunkedUntilMarker(InputStream source, DataOutputStream out, String markerValue,
            LongConsumer progress) throws IOException {
        return RdbTransferReader.readUntilMarker(source, markerValue, progress,
                (chunk, read) -> writeChunk(out, chunk, read));
    }

    private void writeChunk(DataOutputStream out, byte[] plain, int length) throws IOException {
        if (encryption == SpoolEncryption.NONE) {
            out.writeInt(length);
            out.write(plain, 0, length);
            return;
        }
        byte[] iv = randomIv();
        byte[] encrypted = seal(iv, aad("rdb2"), plain, length);
        out.writeInt(encrypted.length);
        out.write(iv);
        out.write(encrypted);
    }

    /** Serves decrypted plaintext chunk by chunk; an int 0 record carries the sealed end marker. */
    private final class ChunkedGcmInputStream extends InputStream {
        private final DataInputStream in;
        private byte[] pending = new byte[0];
        private int position;
        private boolean endReached;

        private ChunkedGcmInputStream(DataInputStream in) {
            this.in = in;
        }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            return read(one, 0, 1) < 0 ? -1 : one[0] & 0xFF;
        }

        @Override
        public int read(byte[] target, int offset, int length) throws IOException {
            while (position >= pending.length) {
                if (endReached || !fillNextChunk())
                    return -1;
            }
            int count = Math.min(length, pending.length - position);
            System.arraycopy(pending, position, target, offset, count);
            position += count;
            return count;
        }

        private boolean fillNextChunk() throws IOException {
            int encryptedLength;
            try {
                encryptedLength = in.readInt();
            } catch (EOFException error) {
                throw new EOFException("truncated encrypted RDB spool: end marker missing");
            }
            if (encryptedLength == 0) {
                verifyEndMarker();
                endReached = true;
                return false;
            }
            if (encryptedLength < 16 || encryptedLength > RDB_CHUNK_PLAIN + 16)
                throw new RespProtocolException("invalid encrypted RDB spool chunk length");
            byte[] iv = in.readNBytes(IV_BYTES);
            byte[] encrypted = in.readNBytes(encryptedLength);
            if (iv.length != IV_BYTES || encrypted.length != encryptedLength)
                throw new EOFException("truncated encrypted RDB spool chunk");
            try {
                pending = cipher(Cipher.DECRYPT_MODE, iv, aad("rdb2")).doFinal(encrypted);
            } catch (GeneralSecurityException error) {
                throw new IOException("sync spool authentication failed", error);
            }
            position = 0;
            return true;
        }

        private void verifyEndMarker() throws IOException {
            byte[] iv = in.readNBytes(IV_BYTES);
            byte[] tag = in.readNBytes(16);
            if (iv.length != IV_BYTES || tag.length != 16)
                throw new EOFException("truncated encrypted RDB spool end marker");
            try {
                cipher(Cipher.DECRYPT_MODE, iv, aad("rdb2:end")).doFinal(tag);
            } catch (GeneralSecurityException error) {
                throw new IOException("sync spool authentication failed", error);
            }
        }
    }

    /** Serves plaintext chunks of a NONE-mode spool; the framing mirrors the GCM stream minus crypto. */
    private static final class ChunkedPlainInputStream extends InputStream {
        private final DataInputStream in;
        private byte[] pending = new byte[0];
        private int position;
        private boolean endReached;

        private ChunkedPlainInputStream(DataInputStream in) {
            this.in = in;
        }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            return read(one, 0, 1) < 0 ? -1 : one[0] & 0xFF;
        }

        @Override
        public int read(byte[] target, int offset, int length) throws IOException {
            while (position >= pending.length) {
                if (endReached || !fillNextChunk())
                    return -1;
            }
            int count = Math.min(length, pending.length - position);
            System.arraycopy(pending, position, target, offset, count);
            position += count;
            return count;
        }

        private boolean fillNextChunk() throws IOException {
            int chunkLength;
            try {
                chunkLength = in.readInt();
            } catch (EOFException error) {
                throw new EOFException("truncated plaintext RDB spool: end marker missing");
            }
            if (chunkLength == 0) {
                endReached = true;
                return false;
            }
            if (chunkLength < 1 || chunkLength > RDB_CHUNK_PLAIN)
                throw new RespProtocolException("invalid plaintext RDB spool chunk length");
            byte[] chunk = in.readNBytes(chunkLength);
            if (chunk.length != chunkLength)
                throw new EOFException("truncated plaintext RDB spool chunk");
            pending = chunk;
            position = 0;
            return true;
        }
    }

    public record FullMetadata(String replicationId, long baseOffset) {
    }

    public static final class SpoolLockedException extends IOException {
        public SpoolLockedException(String message) {
            super(message);
        }

        public SpoolLockedException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
