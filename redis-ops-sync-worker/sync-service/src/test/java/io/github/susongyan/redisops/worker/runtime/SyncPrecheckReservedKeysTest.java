package io.github.susongyan.redisops.worker.runtime;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class SyncPrecheckReservedKeysTest {
    @Test
    void singleMasterRunsOnTheCallingThread() throws Exception {
        Thread caller = Thread.currentThread();
        SyncReservedKeyJanitor.scanReservedKeys(List.of(() -> {
            assertSame(caller, Thread.currentThread());
            return List.of();
        }));
    }

    @Test
    void scansOverlapButEachResultStaysWithTheSessionThatOwnsIt() throws Exception {
        var scans = new ArrayList<Callable<List<byte[]>>>();
        var bothStarted = new CountDownLatch(2);
        for (int i = 0; i < 6; i++) {
            byte node = (byte) i;
            scans.add(() -> {
                bothStarted.countDown();
                assertTrue(bothStarted.await(3, TimeUnit.SECONDS));
                return List.of(new byte[]{node});
            });
        }
        var results = SyncReservedKeyJanitor.scanReservedKeys(scans);
        assertEquals(scans.size(), results.size());
        for (int i = 0; i < scans.size(); i++)
            assertArrayEquals(new byte[]{(byte) i}, results.get(i).get(0));
    }

    @Test
    void aFailedMasterDoesNotReturnAPartialScan() throws Exception {
        IOException failure = new IOException("scan failed");
        Callable<List<byte[]>> failedScan = () -> {
            throw failure;
        };
        assertSame(failure, assertThrows(IOException.class,
                () -> SyncReservedKeyJanitor.scanReservedKeys(List.of(List::of, failedScan))));
    }
}
