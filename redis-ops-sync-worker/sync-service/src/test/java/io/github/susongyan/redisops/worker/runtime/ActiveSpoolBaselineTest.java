package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Random;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.assertEquals;

/** Identical live tail in both runs. Only the layout of the already applied prefix changes. */
@EnabledIfEnvironmentVariable(named = "SYNC_SPOOL_BASELINE", matches = "true")
class ActiveSpoolBaselineTest {
    private static final int PREFIX = 32;
    private static final int BATCH = 4;
    private static final int WARMUP = 64;
    private static final int SAMPLES = 129;
    private static final long MIB = 1024L * 1024;

    @Test
    @Timeout(30)
    void replayGrowingSegment(@TempDir Path directory) throws Exception {
        measure(directory, 0);
        measure(directory, PREFIX);
    }

    private static void measure(Path directory, int sealed) throws Exception {
        byte[] value = new byte[1024];
        new Random(42).nextBytes(value);
        var args = List.of("SET".getBytes(US_ASCII), "synthetic".getBytes(US_ASCII), value);
        long frame = new ReplicationCommand("SET", args, 1, 1).encodedBytes();
        long[] elapsed = new long[SAMPLES];
        try (var spool = new EncryptedSpool(directory, sealed + 1L, null, SpoolEncryption.NONE, 2 * MIB, 4 * MIB)) {
            spool.fsyncPolicy(60_000, 4 * MIB); // Keep periodic forces outside the timed reads.
            spool.prepare();
            long end = 0;
            for (int i = 0; i < PREFIX; i++) {
                spool.append(new ReplicationCommand("SET", args, end + 1, end + frame));
                end += frame;
                if (i < sealed)
                    spool.sealActiveSegment();
            }

            var cursor = new EncryptedSpool.ReplayCursor();
            long[] applied = {end};
            int delivered = 0;
            for (int i = -WARMUP; i < SAMPLES; i++) {
                for (int j = 0; j < BATCH; j++) {
                    spool.append(new ReplicationCommand("SET", args, end + 1, end + frame));
                    end += frame;
                }
                long start = System.nanoTime();
                int count = spool.replayCommands(cursor, applied[0], end, BATCH, MIB, command -> {
                    assertEquals(applied[0] + 1, command.startOffset());
                    assertEquals(applied[0] + frame, command.endOffset());
                    applied[0] = command.endOffset();
                });
                if (i >= 0)
                    elapsed[i] = System.nanoTime() - start;
                assertEquals(BATCH, count);
                assertEquals(end, applied[0]);
                assertEquals(sealed, cursor.segment());
                delivered += count;
            }
            assertEquals((WARMUP + SAMPLES) * BATCH, delivered);
            spool.flushOnTimer();
            assertEquals(end, spool.durableEndOffset());
        }
        Arrays.sort(elapsed);
        System.out.printf(Locale.ROOT,
                "SYNC_ACTIVE_SPOOL_BASELINE sealed_segments=%d batch_frames=%d value_bytes=%d samples=%d median_us=%.3f%n",
                sealed, BATCH, value.length, SAMPLES, elapsed[SAMPLES / 2] / 1e3);
    }
}
