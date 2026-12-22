package io.github.susongyan.redisops.worker.runtime;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.github.susongyan.redisops.worker.protocol.CommandPlan;
import io.github.susongyan.redisops.worker.protocol.RdbTarget;
import io.github.susongyan.redisops.worker.protocol.RedisCrc64;
import io.github.susongyan.redisops.worker.protocol.TargetDialectRewriter;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.ConnectException;
import java.nio.charset.StandardCharsets;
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
    void aFailedMasterProbeCannotBeHiddenByOtherSuccessfulVersions() throws Exception {
        when(endpoints.resolveClusterMasters(target))
                .thenReturn(List.of(master(primary, 0, 8000), master(replicaOfThePast, 8001, 16383)));
        when(endpoints.readServerVersion(target, primary)).thenThrow(new IOException("connection refused"));
        when(endpoints.readServerVersion(target, replicaOfThePast)).thenReturn("7.0.10");
        IOException error = assertThrows(IOException.class, () -> resolver().targetFor(10));
        assertEquals("cannot read the Redis version of target target:6379", error.getMessage());
        verify(endpoints).readServerVersion(target, primary);
        verify(endpoints).readServerVersion(target, replicaOfThePast);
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

    @Test
    void dialectRewriterUsesNewestSourceAgainstOldestTargetAndStaysNoopOnSameVersionOrUpgrade() throws Exception {
        WorkerRedisConnectionProfile source = new WorkerRedisConnectionProfile(1L,
                WorkerClusterMode.CLUSTER, List.of("source:6379"), "master", null, "NONE", null);
        RedisEndpoint srcOld = new RedisEndpoint("src-old", 6379);
        RedisEndpoint srcNew = new RedisEndpoint("src-new", 6379);

        // Source has 6.0 and 6.2; target has 6.2 and 6.0 -> newest source (6.2) vs oldest target (6.0) activates!
        when(endpoints.resolveClusterMasters(target))
                .thenReturn(List.of(master(primary, 0, 8000), master(replicaOfThePast, 8001, 16383)));
        when(endpoints.readServerVersion(source, srcOld)).thenReturn("6.0.20");
        when(endpoints.readServerVersion(source, srcNew)).thenReturn("6.2.24");
        when(endpoints.readServerVersion(target, primary)).thenReturn("6.2.24");
        when(endpoints.readServerVersion(target, replicaOfThePast)).thenReturn("6.0.20");

        TargetDialectRewriter active = TargetEncodingResolver.resolveDialectRewriter(
                source, List.of(srcOld, srcNew, srcOld), target, null, endpoints, 7L);
        assertTrue(active.active());
        verify(endpoints, times(1)).readServerVersion(source, srcOld);
        verify(endpoints, times(1)).readServerVersion(source, srcNew);

        // ADR-044 §3: targetSupportsFunctions is true only when every target master is Redis 7.0+.
        when(endpoints.readServerVersion(target, primary)).thenReturn("7.0.10");
        when(endpoints.readServerVersion(target, replicaOfThePast)).thenReturn("6.2.24");
        TargetEncodingResolver.TargetDialect mixedTarget = TargetEncodingResolver.resolveTargetDialect(
                source, List.of(srcOld), target, null, endpoints, 7L);
        assertFalse(mixedTarget.targetSupportsFunctions(),
                "a 6.2 master in the target cluster means Functions are not supported across the target");
        // ADR-053: SET … PXAT is there from 6.2, and only when every target master has it.
        assertTrue(mixedTarget.targetSupportsSetAbsoluteTtl(),
                "a target whose oldest master is 6.2 takes SET … PXAT");

        // Upgrade (6.0 -> 7.0) stays NOOP and supports Functions.
        when(endpoints.readServerVersion(source, srcOld)).thenReturn("6.0.20");
        when(endpoints.readServerVersion(target, primary)).thenReturn("7.0.10");
        TargetEncodingResolver.TargetDialect upgrade = TargetEncodingResolver.resolveTargetDialect(
                source, List.of(srcOld), target, List.of(primary), endpoints, 7L);
        assertSame(TargetDialectRewriter.NOOP, upgrade.rewriter());
        assertTrue(upgrade.targetSupportsFunctions());
        assertTrue(upgrade.targetSupportsSetAbsoluteTtl());

        when(endpoints.readServerVersion(target, replicaOfThePast)).thenReturn("6.0.20");
        assertFalse(TargetEncodingResolver
                .resolveTargetDialect(source, List.of(srcOld), target, null, endpoints, 7L)
                .targetSupportsSetAbsoluteTtl(), "a 6.0 master in the target cluster has no PXAT");
        when(endpoints.readServerVersion(target, primary)).thenReturn("5.0.7");
        when(endpoints.readServerVersion(target, replicaOfThePast)).thenReturn("5.0.7");
        assertFalse(TargetEncodingResolver
                .resolveTargetDialect(source, List.of(srcOld), target, null, endpoints, 7L)
                .targetSupportsSetAbsoluteTtl());
    }

    @Test
    void rewriteForTargetMapsDumpFailuresToSyncBlockedWithoutDisplacingKeyLabel() {
        TargetDialectRewriter rewriter = TargetDialectRewriter.forVersions(
                RdbTarget.of("7.0.10"), RdbTarget.of("5.0.7"));

        // Unconvertible RDB type (stream v2, type 19) -> BLOCKED_UNSUPPORTED_TARGET_ENCODING with ; key= at end.
        byte[] streamV2 = dumpPayload(new byte[]{19, 0}, 10);
        CommandPlan restoreStream = new CommandPlan(CommandPlan.Disposition.APPLY, List.of(
                new CommandPlan.PlannedCommand(5, List.of(
                        ascii("RESTORE"), ascii("s:orders"), ascii("0"), streamV2))),
                null);
        SyncBlockedException unsupported = assertThrows(SyncBlockedException.class,
                () -> TargetEncodingResolver.rewriteForTarget(rewriter, restoreStream));
        assertEquals("BLOCKED_UNSUPPORTED_TARGET_ENCODING", unsupported.reason());
        assertNull(unsupported.getCause());
        assertTrue(FailureDetail.describe(unsupported).endsWith("; key=s:orders"),
                FailureDetail.describe(unsupported));

        // Corrupt dump payload (bad CRC64) -> BLOCKED_COMMAND_ARGUMENTS with ; key= at end.
        byte[] badCrc = dumpPayload(new byte[]{0, 1, 'a'}, 10);
        badCrc[badCrc.length - 1] ^= 1;
        CommandPlan restoreCorrupt = new CommandPlan(CommandPlan.Disposition.APPLY, List.of(
                new CommandPlan.PlannedCommand(5, List.of(
                        ascii("RESTORE"), ascii("k:bad"), ascii("0"), badCrc))),
                null);
        SyncBlockedException corrupt = assertThrows(SyncBlockedException.class,
                () -> TargetEncodingResolver.rewriteForTarget(rewriter, restoreCorrupt));
        assertEquals("BLOCKED_COMMAND_ARGUMENTS", corrupt.reason());
        assertNull(corrupt.getCause());
        assertTrue(FailureDetail.describe(corrupt).endsWith("; key=k:bad"),
                FailureDetail.describe(corrupt));
    }

    private static byte[] ascii(String text) {
        return text.getBytes(StandardCharsets.US_ASCII);
    }

    private static byte[] dumpPayload(byte[] object, int rdbVersion) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(object.length + 10);
        out.writeBytes(object);
        out.write(rdbVersion & 0xff);
        out.write((rdbVersion >>> 8) & 0xff);
        byte[] prefix = out.toByteArray();
        long crc = RedisCrc64.calculate(prefix);
        for (int i = 0; i < 8; i++)
            out.write((int) (crc >>> (8 * i)) & 0xff);
        return out.toByteArray();
    }

    private static RedisDataEndpointResolver.ClusterMaster master(RedisEndpoint endpoint, int from, int to) {
        return new RedisDataEndpointResolver.ClusterMaster(endpoint, "node", from, to);
    }
}
