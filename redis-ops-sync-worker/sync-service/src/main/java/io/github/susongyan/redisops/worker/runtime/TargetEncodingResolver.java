package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.CommandPlan;
import io.github.susongyan.redisops.worker.protocol.RdbStreamParser;
import io.github.susongyan.redisops.worker.protocol.RdbTarget;
import io.github.susongyan.redisops.worker.protocol.RespProtocolException;
import io.github.susongyan.redisops.worker.protocol.TargetDialectRewriter;
import io.github.susongyan.redisops.worker.protocol.UnsupportedTargetEncodingException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.List;

/**
 * Names the target a full sync's payloads are encoded for, from the Redis version of every target
 * master (ADR-041 §1): a standalone or Sentinel target by its primary, a Cluster by its oldest
 * master. The parser asks once per full sync, behind the RDB header, and only for a source above
 * RDB version 9. A version that cannot be read, or that lies outside the certified range, fails the
 * full sync naming the endpoint — nothing is encoded on a guess.
 */
final class TargetEncodingResolver implements RdbStreamParser.TargetLookup {
    private static final Logger log = LoggerFactory.getLogger(TargetEncodingResolver.class);

    private final WorkerRedisConnectionProfile profile;
    private final RedisDataEndpointResolver endpoints;
    private final long taskId;
    private final String channel;

    TargetEncodingResolver(WorkerRedisConnectionProfile profile, RedisDataEndpointResolver endpoints,
            long taskId, String channel) {
        this.profile = profile;
        this.endpoints = endpoints;
        this.taskId = taskId;
        this.channel = channel;
    }

    @Override
    public RdbTarget targetFor(int sourceRdbVersion) throws IOException {
        RdbTarget target = oldestMaster();
        log.info("Sync task {} channel {}: source RDB version {}; full sync payloads are encoded for "
                + "target {} (RDB version {})", taskId, channel, sourceRdbVersion, target,
                target.rdbVersion());
        return target;
    }

    /** Every distinct master of the target, read once each; the cluster is as old as its oldest node. */
    private RdbTarget oldestMaster() throws IOException {
        return extremeRelease(profile, null, endpoints, "target", false,
                "for which no full sync payload can be encoded");
    }

    /**
     * Live target-side incremental capabilities resolved during runner {@code prepare()}: the
     * ADR-045 Class A rewriter, whether every target master is Redis 7.0+ (ADR-044 §3
     * {@code FUNCTION LOAD} gate), and whether every target master understands
     * {@code SET key value PXAT <ms>} (Redis 6.2+, ADR-053).
     */
    record TargetDialect(TargetDialectRewriter rewriter, boolean targetSupportsFunctions,
            boolean targetSupportsSetAbsoluteTtl) {
    }

    /**
     * Resolves the ADR-045 Class A incremental command rewriter and the target capability
     * flags from the live Redis versions of source and target masters: the newest source master
     * against the oldest target master.
     */
    static TargetDialect resolveTargetDialect(WorkerRedisConnectionProfile sourceProfile,
            List<RedisEndpoint> sourceEndpoints, WorkerRedisConnectionProfile targetProfile,
            List<RedisEndpoint> targetEndpoints, RedisDataEndpointResolver endpoints, long taskId)
            throws IOException {
        RdbTarget highestSource = extremeRelease(sourceProfile, sourceEndpoints, endpoints, "source", true,
                "for which no target dialect can be resolved");
        RdbTarget lowestTarget = extremeRelease(targetProfile, targetEndpoints, endpoints, "target", false,
                "for which no target dialect can be resolved");
        TargetDialectRewriter rewriter = TargetDialectRewriter.forVersions(highestSource, lowestTarget);
        if (rewriter.active())
            log.info("Sync task {}: downgrade Class A incremental rewriting enabled ({} -> {})",
                    taskId, highestSource, lowestTarget);
        return new TargetDialect(rewriter, lowestTarget.atLeast(7, 0), lowestTarget.atLeast(6, 2));
    }

    /**
     * Resolves the ADR-045 Class A incremental command rewriter from the live Redis versions of
     * source and target masters: the newest source master against the oldest target master.
     * Same-version and upgrade migrations return {@link TargetDialectRewriter#NOOP}.
     */
    static TargetDialectRewriter resolveDialectRewriter(WorkerRedisConnectionProfile sourceProfile,
            List<RedisEndpoint> sourceEndpoints, WorkerRedisConnectionProfile targetProfile,
            List<RedisEndpoint> targetEndpoints, RedisDataEndpointResolver endpoints, long taskId)
            throws IOException {
        return resolveTargetDialect(sourceProfile, sourceEndpoints, targetProfile, targetEndpoints, endpoints, taskId)
                .rewriter();
    }

    /**
     * Applies {@code rewriter} to {@code plan}, mapping dump re-encoding failures to
     * {@link SyncBlockedException} without duplicating the error text or displacing {@code ; key=}.
     */
    static CommandPlan rewriteForTarget(TargetDialectRewriter rewriter, CommandPlan plan) {
        try {
            return rewriter.rewrite(plan);
        } catch (UnsupportedTargetEncodingException error) {
            throw new SyncBlockedException("BLOCKED_UNSUPPORTED_TARGET_ENCODING", error.getMessage());
        } catch (RespProtocolException error) {
            throw new SyncBlockedException("BLOCKED_COMMAND_ARGUMENTS", error.getMessage());
        }
    }

    static List<RedisDataEndpointResolver.ClusterMaster> resolveMasters(WorkerRedisConnectionProfile profile,
            RedisDataEndpointResolver endpoints, String side) throws IOException {
        try {
            return endpoints.resolveClusterMasters(profile);
        } catch (IOException | RuntimeException error) {
            throw new IOException("cannot resolve the " + side + " endpoints to read their Redis version", error);
        }
    }

    private static RdbTarget extremeRelease(WorkerRedisConnectionProfile profile, List<RedisEndpoint> explicitEndpoints,
            RedisDataEndpointResolver endpoints, String side, boolean newest, String rangeReason) throws IOException {
        var masters = (explicitEndpoints != null
                ? explicitEndpoints.stream()
                : resolveMasters(profile, endpoints, side).stream()
                        .map(RedisDataEndpointResolver.ClusterMaster::endpoint))
                .distinct().toList();
        if (masters.isEmpty())
            throw new IOException("the " + side + " has no master to read a Redis version from");
        try {
            var releases = SyncReservedKeyJanitor.readMasters(masters,
                    endpoint -> versionOf(profile, endpoint, endpoints, side, rangeReason));
            return releases.stream().reduce(newest ? RdbTarget::newest : RdbTarget::oldest).orElseThrow();
        } catch (IOException | RuntimeException error) {
            throw error;
        } catch (Exception error) {
            throw new IOException("cannot read the Redis versions of " + side + " masters", error);
        }
    }

    private static RdbTarget versionOf(WorkerRedisConnectionProfile profile, RedisEndpoint endpoint,
            RedisDataEndpointResolver endpoints, String side, String rangeReason) throws IOException {
        String version;
        try {
            version = endpoints.readServerVersion(profile, endpoint);
        } catch (IOException | RuntimeException error) {
            throw new IOException("cannot read the Redis version of " + side + " " + address(endpoint), error);
        }
        try {
            return RdbTarget.of(version);
        } catch (IllegalArgumentException error) {
            throw new IOException(side + " " + address(endpoint) + " reports Redis version \"" + version
                    + "\", " + rangeReason + ": " + error.getMessage(), error);
        }
    }

    private static String address(RedisEndpoint endpoint) {
        return endpoint.host() + ":" + endpoint.port();
    }
}
