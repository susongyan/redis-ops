package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;
import java.io.IOException;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BooleanSupplier;

/** The MEMORY applier pulls directly from PSYNC. Only the current planning batch is retained. */
final class StreamingCommands {
    @FunctionalInterface
    interface SourceAction {
        void run() throws IOException;
    }

    private StreamingCommands() {
    }

    static List<ReplicationCommand> read(SourceReplicationSession source, int room, boolean wait,
            BooleanSupplier stop, IncrementalInbox index, SyncFlowMetrics metrics, LeaseGuard lease,
            SourceOffsetWatermark watermark, SourceAction reconnect, SourceAction idle) throws IOException {
        var batch = new ArrayList<ReplicationCommand>();
        if (source == null || stop.getAsBoolean())
            return batch;
        // Drain what was ready when this turn started. Never wait to fill a pipeline.
        long remaining = 0;
        try {
            remaining = source.availableBytes();
            if (!wait && remaining == 0)
                return batch;
            do {
                lease.assertValid();
                var command = source.readCommand();
                lease.assertValid();
                long started = System.nanoTime();
                index.handedDirectly(command);
                metrics.published(command, started);
                source.published(command.endOffset());
                batch.add(command);
                remaining -= ApplyPacer.encodedBytes(command);
            } while (remaining > 0 && batch.size() < room && !stop.getAsBoolean());
        } catch (SocketTimeoutException timeout) {
            idle.run();
        } catch (IOException disconnected) {
            // The already decoded prefix stays in this turn. Resume only beyond complete commands.
            try {
                reconnect.run();
            } catch (IOException | RuntimeException failure) {
                failure.addSuppressed(disconnected);
                throw failure;
            }
        }
        watermark.read();
        return batch;
    }
}
