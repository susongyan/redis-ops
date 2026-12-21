package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.RedisErrorException;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.*;

class SourceHeartbeatTest {
    private static final long SECOND = 1_000_000_000L;

    private final SourceHeartbeat.Session session = mock(SourceHeartbeat.Session.class);
    private final SourceHeartbeat.Session refreshed = mock(SourceHeartbeat.Session.class);
    private final SourceHeartbeat.Session reopened = mock(SourceHeartbeat.Session.class);
    private final AtomicInteger opens = new AtomicInteger();
    private final AtomicInteger refreshes = new AtomicInteger();
    private final AtomicLong clock = new AtomicLong();
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final List<Throwable> reported = new ArrayList<>();
    private IOException openerFailure;
    private IOException refreshFailure;

    /** The first session comes from the constructor, the retry after a refresh gets the second one. */
    private SourceHeartbeat newHeartbeat() throws IOException {
        return new SourceHeartbeat(() -> {
            if (openerFailure != null)
                throw openerFailure;
            return switch (opens.getAndIncrement()) {
                case 0 -> session;
                case 1 -> refreshed;
                default -> reopened;
            };
        }, () -> {
            refreshes.incrementAndGet();
            if (refreshFailure != null)
                throw refreshFailure;
        }, meters.counter("deferred"), reported::add, clock::get);
    }

    private static RedisErrorException reply(String text) {
        return new RedisErrorException("SET heartbeat", text);
    }

    private static RedisErrorException clusterDown() {
        return reply("CLUSTERDOWN The cluster is down");
    }

    @Test
    void writesAtMostOnceASecond() throws Exception {
        SourceHeartbeat heartbeat = newHeartbeat();
        heartbeat.write();
        clock.set(SECOND - 1);
        heartbeat.write();
        clock.set(SECOND);
        heartbeat.write();
        verify(session, times(2)).writeHeartbeat(anyLong());
        assertEquals(0.0, deferred());
    }

    @Test
    void aTransientReplyIsRetriedOnceOnAFreshSession() throws Exception {
        doThrow(clusterDown()).when(session).writeHeartbeat(anyLong());
        SourceHeartbeat heartbeat = newHeartbeat();

        heartbeat.write();

        verify(session).close();
        assertEquals(1, refreshes.get());
        verify(refreshed).writeHeartbeat(anyLong());
        assertEquals(0.0, deferred());
        assertTrue(reported.isEmpty());
    }

    @Test
    void aTransientReplyOnTheRetryIsDeferredAndTheNextTickReopens() throws Exception {
        doThrow(clusterDown()).when(session).writeHeartbeat(anyLong());
        doThrow(clusterDown()).when(refreshed).writeHeartbeat(anyLong());
        SourceHeartbeat heartbeat = newHeartbeat();

        heartbeat.write();
        assertDoesNotThrow(heartbeat::write);
        clock.set(SECOND);
        heartbeat.write();

        assertEquals(1.0, deferred());
        assertEquals(1, reported.size());
        assertEquals("CLUSTERDOWN", SourceHeartbeat.describe(reported.get(0)));
        verify(session).close();
        verify(refreshed).close();
        verify(reopened).writeHeartbeat(anyLong());
    }

    @Test
    void anUnreachableSourceOnTheRetryIsDeferredToo() throws Exception {
        doThrow(new IOException("Connection reset")).when(session).writeHeartbeat(anyLong());
        SourceHeartbeat heartbeat = newHeartbeat();
        // The refresh works, only the reconnect cannot reach the source.
        openerFailure = new SocketException("Connection refused");

        assertDoesNotThrow(heartbeat::write);

        assertEquals(1.0, deferred());
        assertEquals("SocketException", SourceHeartbeat.describe(reported.get(0)));
        verify(session).close();
    }

    @Test
    void aPermanentReplyEscapesWithTheFirstFailureAsEvidence() throws Exception {
        doThrow(reply("ERR heartbeat rejected by the test proxy")).when(session).writeHeartbeat(anyLong());
        doThrow(reply("ERR heartbeat rejected by the test proxy")).when(refreshed).writeHeartbeat(anyLong());
        SourceHeartbeat heartbeat = newHeartbeat();

        RedisErrorException error = assertThrows(RedisErrorException.class, heartbeat::write);

        assertEquals("SET heartbeat failed: ERR heartbeat rejected by the test proxy", error.getMessage());
        assertEquals(1, error.getSuppressed().length);
        assertEquals(0.0, deferred());
        assertTrue(reported.isEmpty());
    }

    @Test
    void aBlockedEndpointRefreshEscapesWithoutARetry() throws Exception {
        doThrow(clusterDown()).when(session).writeHeartbeat(anyLong());
        SourceHeartbeat heartbeat = new SourceHeartbeat(() -> session, () -> {
            throw new SyncBlockedException("BLOCKED_CLUSTER_TOPOLOGY", "anchor slot lost");
        }, meters.counter("deferred"), reported::add, clock::get);

        SyncBlockedException blocked = assertThrows(SyncBlockedException.class, heartbeat::write);

        assertEquals("BLOCKED_CLUSTER_TOPOLOGY", blocked.reason());
        verify(refreshed, never()).writeHeartbeat(anyLong());
        assertEquals(0.0, deferred());
    }

    @Test
    void deferralsAreReportedAtMostOnceAMinuteButAlwaysCounted() throws Exception {
        doThrow(clusterDown()).when(session).writeHeartbeat(anyLong());
        doThrow(clusterDown()).when(refreshed).writeHeartbeat(anyLong());
        doThrow(clusterDown()).when(reopened).writeHeartbeat(anyLong());
        SourceHeartbeat heartbeat = newHeartbeat();

        for (int tick = 0; tick < 70; tick++) {
            clock.set(tick * SECOND);
            heartbeat.write();
        }

        assertEquals(70.0, deferred());
        assertEquals(2, reported.size());
    }

    @Test
    void aClosedHeartbeatNeitherWritesNorReopens() throws Exception {
        doThrow(new IOException("socket closed")).when(session).writeHeartbeat(anyLong());
        SourceHeartbeat heartbeat = newHeartbeat();
        heartbeat.close();

        heartbeat.write();
        clock.set(SECOND);
        heartbeat.write();

        assertEquals(1, opens.get());
        assertEquals(0, refreshes.get());
        assertEquals(0.0, deferred());
    }

    @Test
    void resetDropsTheSessionSoTheNextWriteReopensAgainstTheRefreshedEndpoint() throws Exception {
        SourceHeartbeat heartbeat = newHeartbeat();

        heartbeat.reset();
        heartbeat.write();

        verify(session).close();
        verify(refreshed).writeHeartbeat(anyLong());
    }

    @Test
    void describeNamesTheErrorWordOrTheIoFailure() {
        assertEquals("CLUSTERDOWN", SourceHeartbeat.describe(clusterDown()));
        assertEquals("MOVED", SourceHeartbeat.describe(reply("MOVED 3999 127.0.0.1:6391")));
        assertEquals("SocketException", SourceHeartbeat.describe(new SocketException("Connection reset")));
    }

    private double deferred() {
        return meters.counter("deferred").count();
    }
}
