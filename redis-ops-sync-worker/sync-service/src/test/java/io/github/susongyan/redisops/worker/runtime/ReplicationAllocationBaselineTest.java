package io.github.susongyan.redisops.worker.runtime;

import com.sun.management.ThreadMXBean;
import io.github.susongyan.redisops.worker.protocol.CommandPlan;
import io.github.susongyan.redisops.worker.protocol.CommandPlanner;
import io.github.susongyan.redisops.worker.protocol.CountingInputStream;
import io.github.susongyan.redisops.worker.protocol.KeyFilter;
import io.github.susongyan.redisops.worker.protocol.RedisSlot;
import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;
import io.github.susongyan.redisops.worker.protocol.ReplicationCommandReader;
import io.github.susongyan.redisops.worker.protocol.RespCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.management.ManagementFactory;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Random;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Per-frame heap allocations on one thread. The source bytes and destination buffer are reused. */
@EnabledIfEnvironmentVariable(named = "SYNC_SPOOL_BASELINE", matches = "true")
class ReplicationAllocationBaselineTest {
    private static final int WARMUP = 8;
    private static final int SAMPLES = 24;
    private static final long MIB = 1024L * 1024;

    @Test
    void plainSetFromReplicationThroughSpoolToTarget(@TempDir Path directory) throws Exception {
        var bean = ManagementFactory.getPlatformMXBean(ThreadMXBean.class);
        assertNotNull(bean);
        assertTrue(bean.isThreadAllocatedMemorySupported());
        boolean enabled = bean.isThreadAllocatedMemoryEnabled();
        if (!enabled)
            bean.setThreadAllocatedMemoryEnabled(true);
        try {
            for (int kib : new int[]{100, 1024, 1280})
                measure(directory, bean, kib);
        } finally {
            if (!enabled)
                bean.setThreadAllocatedMemoryEnabled(false);
        }
    }

    private static void measure(Path directory, ThreadMXBean bean, int kib) throws Exception {
        long thread = Thread.currentThread().threadId();
        assertTrue(bean.getThreadAllocatedBytes(thread) >= 0);
        byte[] key = "synthetic".getBytes(US_ASCII);
        byte[] value = new byte[kib * 1024];
        new Random(42).nextBytes(value);
        var encoded = new ByteArrayOutputStream(value.length + 64);
        new RespCodec(InputStream.nullInputStream(), encoded).writeCommand("SET".getBytes(US_ASCII), key, value);
        byte[] wire = encoded.toByteArray();
        var source = new ByteArrayInputStream(wire);
        var input = new CountingInputStream(source);
        var reader = new ReplicationCommandReader(new RespCodec(input, OutputStream.nullOutputStream()),
                input, 0, ReplicationCommandReader.DEFAULT_MAX_FRAME_BYTES,
                ReplicationCommandReader.DEFAULT_MAX_ARGUMENTS);
        var cursor = new EncryptedSpool.ReplayCursor();
        var replay = new ReplicationCommand[1];
        EncryptedSpool.CommandConsumer capture = command -> replay[0] = command;
        var planner = new CommandPlanner(new KeyFilter(List.of("*"), List.of()), true);
        var target = new TargetBuffer(wire.length);
        long psync = 0, append = 0, replayed = 0, plan = 0, write = 0;
        long end = 0;
        try (var spool = new EncryptedSpool(directory, kib, null, SpoolEncryption.NONE, 64 * MIB, 128 * MIB)) {
            spool.fsyncPolicy(60_000, 64 * MIB);
            spool.prepare();
            for (int i = 0; i < WARMUP + SAMPLES; i++) {
                // Change the last byte of every payload so replaying an earlier frame fails the comparison.
                wire[wire.length - 3] = (byte) i;
                source.reset();
                target.reset();
                replay[0] = null;
                long previous = end;
                end += wire.length;

                long before = bean.getThreadAllocatedBytes(thread);
                var received = reader.read();
                long decoded = bean.getThreadAllocatedBytes(thread);
                spool.append(received);
                long appended = bean.getThreadAllocatedBytes(thread);
                int count = spool.replayCommands(cursor, previous, end, 1, 4 * MIB, capture);
                long read = bean.getThreadAllocatedBytes(thread);
                var result = planner.plan(replay[0]);
                long planned = bean.getThreadAllocatedBytes(thread);
                var command = result.commands().getFirst();
                command.writeResp(target);
                long written = bean.getThreadAllocatedBytes(thread);

                assertEquals(previous + 1, received.startOffset());
                assertEquals(end, received.endOffset());
                assertEquals(1, count);
                assertEquals(previous + 1, replay[0].startOffset());
                assertEquals(end, replay[0].endOffset());
                assertEquals(CommandPlan.Disposition.APPLY, result.disposition());
                assertEquals(1, result.commands().size());
                assertEquals(RedisSlot.of(key), command.slot());
                assertEquals(end, command.sourceEndOffset());
                assertTrue(target.matches(wire), "target frame differs from source");
                if (i >= WARMUP) {
                    psync += decoded - before;
                    append += appended - decoded;
                    replayed += read - appended;
                    plan += planned - read;
                    write += written - planned;
                }
            }
            spool.flushOnTimer();
            assertEquals(end, spool.durableEndOffset());
        }
        long total = psync + append + replayed + plan + write;
        System.out.printf(Locale.ROOT,
                "SYNC_ALLOCATION_BASELINE value_KiB=%d samples=%d psync_B=%d append_B=%d replay_B=%d "
                        + "plan_B=%d target_B=%d total_B=%d allocation_ratio=%.3f verified_frames=%d%n",
                kib, SAMPLES, psync / SAMPLES, append / SAMPLES, replayed / SAMPLES, plan / SAMPLES,
                write / SAMPLES, total / SAMPLES, total / (double) SAMPLES / value.length, SAMPLES);
    }

    /** Compare the entire RESP stream without allocating another large array for the assertion. */
    private static final class TargetBuffer extends ByteArrayOutputStream {
        TargetBuffer(int size) {
            super(size);
        }

        boolean matches(byte[] wire) {
            return count == wire.length && Arrays.equals(wire, 0, count, buf, 0, count);
        }
    }
}
