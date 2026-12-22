package io.github.susongyan.redisops.worker.runtime;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class SyncPrecheckReservedKeysTest {
    private final List<RedisEndpoint> masters = IntStream.range(0, 6)
            .mapToObj(i -> new RedisEndpoint("node", 7100 + i)).toList();

    @Test
    void singleMasterRunsOnTheCallingThread() throws Exception {
        Thread caller = Thread.currentThread();
        SyncReservedKeyJanitor.readMasters(List.of(masters.getFirst()), node -> {
            assertSame(caller, Thread.currentThread());
            return List.of();
        });
    }

    @Test
    void scansOverlapButEachResultStaysWithTheSessionThatOwnsIt() throws Exception {
        var started = new CountDownLatch(masters.size());
        var results = SyncReservedKeyJanitor.readMasters(masters, node -> {
            started.countDown();
            assertTrue(started.await(3, TimeUnit.SECONDS));
            return node;
        });
        assertEquals(masters, results);
    }

    @Test
    void aFailedMasterDoesNotReturnAPartialScan() throws Exception {
        IOException failure = new IOException("scan failed");
        assertSame(failure, assertThrows(IOException.class, () -> SyncReservedKeyJanitor.readMasters(masters, node -> {
            if (node.equals(masters.getLast()))
                throw failure;
            return node;
        })));
    }
}
