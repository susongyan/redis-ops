package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Random;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Opt-in, single-channel attribution run. Never publishes the recording or any payload. */
@EnabledIfEnvironmentVariable(named = "SYNC_SPOOL_BASELINE", matches = "true")
class SpoolBaselineTest {
    private static final long MIB = 1024L * 1024;

    @Test
    void appendForceAndReplay(@TempDir Path directory) throws Exception {
        measure(directory, 128, 16); // warm up the spool, codec and JFR before reporting
        for (int kib : new int[]{100, 256, 512, 1024})
            measure(directory, kib, 128);
    }

    private void measure(Path directory, int kib, int volumeMiB) throws Exception {
        byte[] payload = new byte[kib * 1024];
        new Random(42).nextBytes(payload);
        List<byte[]> args = List.of("SET".getBytes(US_ASCII), "synthetic".getBytes(US_ASCII), payload);
        long frame = new ReplicationCommand("SET", args, 1, 1).encodedBytes();
        int count = (int) (volumeMiB * MIB / payload.length);
        long end = count * frame;
        long[] appendNanos = new long[count];
        // Match Worker defaults. Keep the replay separate to identify hot-cache decoding cost.
        try (EncryptedSpool spool = new EncryptedSpool(directory, kib, null, SpoolEncryption.NONE,
                256 * MIB, 512 * MIB); Recording recording = new Recording()) {
            spool.prepare();
            recording.enable("jdk.FileForce").withThreshold(Duration.ZERO).withoutStackTrace();
            recording.start();
            long start = System.nanoTime();
            for (int i = 0; i < count; i++) {
                ReplicationCommand command = new ReplicationCommand("SET", args, i * frame + 1, (i + 1) * frame);
                long before = System.nanoTime();
                spool.append(command);
                appendNanos[i] = System.nanoTime() - before;
            }
            spool.flushOnTimer(); // include the last partial group, without waiting for the next tick
            long writeNanos = System.nanoTime() - start;
            assertEquals(end, spool.durableEndOffset());
            recording.stop();

            EncryptedSpool.ReplayCursor cursor = new EncryptedSpool.ReplayCursor();
            long[] offset = {0};
            int delivered = 0;
            long readStart = System.nanoTime();
            while (offset[0] < end) {
                int batch = spool.replayCommands(cursor, offset[0], end, 1000, 4 * MIB, command -> {
                    assertEquals(offset[0] + 1, command.startOffset());
                    assertEquals(offset[0] + frame, command.endOffset());
                    assertEquals(frame, command.encodedBytes());
                    offset[0] = command.endOffset();
                });
                assertTrue(batch > 0, "stalled replay");
                delivered += batch;
            }
            long readNanos = System.nanoTime() - readStart;
            assertEquals(end, offset[0]);
            assertEquals(count, delivered);

            Path trace = directory.resolve(kib + ".jfr");
            recording.dump(trace);
            long[] forceNanos = RecordingFile.readAllEvents(trace).stream()
                    .filter(event -> event.getEventType().getName().equals("jdk.FileForce"))
                    .filter(event -> event.getString("path").endsWith(".pseg"))
                    .mapToLong(event -> event.getDuration().toNanos()).toArray();
            assertTrue(forceNanos.length > 0, "JFR did not observe segment force");
            if (volumeMiB == 128)
                System.out.printf(Locale.ROOT,
                        "SYNC_SPOOL_BASELINE value_KiB=%d frames=%d resp_bytes=%d durable_MiB_s=%.2f "
                                + "append_p95_ms=%.3f force_count=%d force_total_ms=%.3f force_max_ms=%.3f "
                                + "replay_MiB_s=%.2f%n",
                        kib, count, end, end * 1e9 / MIB / writeNanos, percentile95(appendNanos) / 1e6,
                        forceNanos.length, Arrays.stream(forceNanos).sum() / 1e6,
                        Arrays.stream(forceNanos).max().orElseThrow() / 1e6, end * 1e9 / MIB / readNanos);
        }
    }

    private static long percentile95(long[] samples) {
        Arrays.sort(samples);
        return samples[(int) Math.ceil(samples.length * .95) - 1];
    }
}
