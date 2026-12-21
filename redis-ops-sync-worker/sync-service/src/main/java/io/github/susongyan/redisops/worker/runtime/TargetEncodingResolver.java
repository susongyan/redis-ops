package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.RdbStreamParser;
import io.github.susongyan.redisops.worker.protocol.RdbTarget;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.LinkedHashSet;
import java.util.Set;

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
        Set<RedisEndpoint> masters = new LinkedHashSet<>();
        try {
            for (RedisDataEndpointResolver.ClusterMaster master : endpoints.resolveClusterMasters(profile))
                masters.add(master.endpoint());
        } catch (IOException | RuntimeException error) {
            throw new IOException("cannot resolve the target endpoints to read their Redis version", error);
        }
        RdbTarget oldest = null;
        for (RedisEndpoint endpoint : masters)
            oldest = oldest == null ? versionOf(endpoint) : RdbTarget.oldest(oldest, versionOf(endpoint));
        if (oldest == null)
            throw new IOException("the target has no master to read a Redis version from");
        return oldest;
    }

    private RdbTarget versionOf(RedisEndpoint endpoint) throws IOException {
        String version;
        try {
            version = endpoints.readServerVersion(profile, endpoint);
        } catch (IOException | RuntimeException error) {
            throw new IOException("cannot read the Redis version of target " + address(endpoint), error);
        }
        try {
            return RdbTarget.of(version);
        } catch (IllegalArgumentException error) {
            throw new IOException("target " + address(endpoint) + " reports Redis version \"" + version
                    + "\", for which no full sync payload can be encoded: " + error.getMessage(), error);
        }
    }

    private static String address(RedisEndpoint endpoint) {
        return endpoint.host() + ":" + endpoint.port();
    }
}
