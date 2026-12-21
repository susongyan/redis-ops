package io.github.susongyan.redisops.worker.runtime;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.github.susongyan.redisops.worker.protocol.RdbTarget;
import java.io.IOException;
import java.net.ConnectException;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The parser's target lookup: which target a full sync is encoded for, and what fails (ADR-041 §1). */
class TargetEncodingResolverTest {
    private final RedisDataEndpointResolver endpoints = mock(RedisDataEndpointResolver.class);
    private final WorkerRedisConnectionProfile target = new WorkerRedisConnectionProfile(2L,
            WorkerClusterMode.CLUSTER, List.of("target:6379"), "master", null, "NONE", null);
    private final RedisEndpoint primary = new RedisEndpoint("target", 6379);
    private final RedisEndpoint replicaOfThePast = new RedisEndpoint("older", 6379);

    private TargetEncodingResolver resolver() {
        return new TargetEncodingResolver(target, endpoints, 7L, "c1");
    }

    @Test
    void aSingleMasterNamesTheTargetAndIsReadOnce() throws Exception {
        when(endpoints.resolveClusterMasters(target)).thenReturn(List.of(master(primary, 0, 16383)));
        when(endpoints.readServerVersion(target, primary)).thenReturn("5.0.7");
        assertEquals(RdbTarget.of("5.0.7"), resolver().targetFor(10));
        verify(endpoints, times(1)).readServerVersion(any(), any());
    }

    @Test
    void aClusterIsAsOldAsItsOldestMasterAndEachMasterIsReadOnce() throws Exception {
        // one master serving two ranges is one node: read once
        when(endpoints.resolveClusterMasters(target))
                .thenReturn(List.of(master(primary, 0, 8000), master(primary, 8001, 8100),
                        master(replicaOfThePast, 8101, 16383)));
        when(endpoints.readServerVersion(target, primary)).thenReturn("7.0.10");
        when(endpoints.readServerVersion(target, replicaOfThePast)).thenReturn("6.2.6");
        assertEquals(9, resolver().targetFor(11).rdbVersion(), "the older node's RDB version");
        verify(endpoints, times(1)).readServerVersion(target, primary);
        verify(endpoints, times(1)).readServerVersion(target, replicaOfThePast);
    }

    @Test
    void anUnreadableVersionFailsNamingTheEndpointAndKeepingTheCause() throws Exception {
        when(endpoints.resolveClusterMasters(target)).thenReturn(List.of(master(primary, 0, 16383)));
        when(endpoints.readServerVersion(target, primary))
                .thenThrow(new IOException("Connection refused", new ConnectException("timed out")));
        IOException error = assertThrows(IOException.class, () -> resolver().targetFor(10));
        assertEquals("cannot read the Redis version of target target:6379", error.getMessage());
        assertEquals("IOException: cannot read the Redis version of target target:6379 <- IOException: Connection "
                + "refused <- ConnectException: timed out", FailureDetail.describe(error));
    }

    @Test
    void aVersionOutsideTheCertifiedRangeFailsNamingTheEndpointAndTheVersion() throws Exception {
        when(endpoints.resolveClusterMasters(target)).thenReturn(List.of(master(primary, 0, 16383)));
        when(endpoints.readServerVersion(target, primary)).thenReturn("8.12.1");
        IOException error = assertThrows(IOException.class, () -> resolver().targetFor(10));
        assertEquals("target target:6379 reports Redis version \"8.12.1\", for which no full sync payload "
                + "can be encoded: Redis 8.12 is outside certified range 5.0-8.4", error.getMessage());
    }

    @Test
    void anUnresolvableTopologyFailsKeepingTheCause() throws Exception {
        when(endpoints.resolveClusterMasters(target))
                .thenThrow(new IOException("all Redis Cluster seed endpoints failed"));
        IOException error = assertThrows(IOException.class, () -> resolver().targetFor(10));
        assertEquals("IOException: cannot resolve the target endpoints to read their Redis version <- IOException: "
                + "all Redis Cluster seed endpoints failed", FailureDetail.describe(error));
    }

    @Test
    void aTargetWithoutAnyMasterFails() throws Exception {
        when(endpoints.resolveClusterMasters(target)).thenReturn(List.of());
        IOException error = assertThrows(IOException.class, () -> resolver().targetFor(10));
        assertEquals("the target has no master to read a Redis version from", error.getMessage());
        verify(endpoints, never()).readServerVersion(any(), any());
    }

    private static RedisDataEndpointResolver.ClusterMaster master(RedisEndpoint endpoint, int from, int to) {
        return new RedisDataEndpointResolver.ClusterMaster(endpoint, "node", from, to);
    }
}
