package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.domain.WorkerClusterView;
import io.github.susongyan.redisops.worker.persistence.WorkerAssetReadPort;
import io.lettuce.core.ClientOptions;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Resets a sync target before a fresh full sync in {@code FLUSH} mode. Always resolves live
 * target masters through {@link RedisDataEndpointResolver} rather than the offline asset node
 * table, and fails closed if topology resolution fails or yields no master nodes (ADR-046).
 */
@Component
public class TargetResetter {
    private final WorkerAssetReadPort clusters;
    private final WorkerRedisConnectionProfilePort profiles;
    private final RedisDataEndpointResolver endpoints;
    private final long flushBaseTimeoutSeconds;
    private final long flushPerMillionKeysSeconds;
    private final long flushMaxTimeoutSeconds;

    public TargetResetter(WorkerAssetReadPort clusters, WorkerRedisConnectionProfilePort profiles,
            RedisDataEndpointResolver endpoints,
            @org.springframework.beans.factory.annotation.Value("${sync.engine.target-flush-base-timeout-seconds:30}") long flushBaseTimeoutSeconds,
            @org.springframework.beans.factory.annotation.Value("${sync.engine.target-flush-timeout-per-million-keys-seconds:60}") long flushPerMillionKeysSeconds,
            @org.springframework.beans.factory.annotation.Value("${sync.engine.target-flush-max-timeout-seconds:900}") long flushMaxTimeoutSeconds) {
        this.clusters = clusters;
        this.profiles = profiles;
        this.endpoints = endpoints;
        this.flushBaseTimeoutSeconds = flushBaseTimeoutSeconds;
        this.flushPerMillionKeysSeconds = flushPerMillionKeysSeconds;
        this.flushMaxTimeoutSeconds = flushMaxTimeoutSeconds;
    }

    public void flush(long clusterId, int database, Runnable checkLease, Consumer<ResetResult> recordResult) {
        WorkerClusterView cluster = clusters.get(clusterId);
        try (WorkerRedisConnectionProfile profile = profiles.get(clusterId)) {
            Set<RedisEndpoint> targets = resolveMasters(cluster, profile);
            if (targets.isEmpty())
                throw new IllegalStateException("target cluster " + clusterId
                        + " resolved no live master nodes to flush");
            int targetDb = cluster.mode() == WorkerClusterMode.CLUSTER ? 0 : database;
            // Record each completed endpoint even if the next one loses the lease.
            for (RedisEndpoint endpoint : targets)
                recordResult.accept(flushEndpoint(profile, endpoint.host(), endpoint.port(), targetDb, checkLease));
        }
    }

    private Set<RedisEndpoint> resolveMasters(WorkerClusterView cluster, WorkerRedisConnectionProfile profile) {
        try {
            if (cluster.mode() == WorkerClusterMode.CLUSTER) {
                Set<RedisEndpoint> masters = new LinkedHashSet<>();
                for (RedisDataEndpointResolver.ClusterMaster master : endpoints.resolveClusterMasters(profile))
                    masters.add(master.endpoint());
                return masters;
            }
            if (profile.seedEndpoints().isEmpty())
                throw new IllegalStateException("target cluster " + cluster.id()
                        + " has no configured seed endpoints");
            RedisEndpoint primary = endpoints.resolvePrimary(profile);
            return primary == null ? Set.of() : Set.of(primary);
        } catch (IOException error) {
            throw new IllegalStateException("failed to resolve live target masters for cluster " + cluster.id(),
                    error);
        }
    }

    ResetResult flushEndpoint(WorkerRedisConnectionProfile profile, String host, int port, int database,
            Runnable checkLease) {
        String endpoint = host + ":" + port;
        RedisURI.Builder builder = RedisURI.builder().withHost(host).withPort(port).withDatabase(database)
                .withTimeout(Duration.ofSeconds(10));
        if (profile.password() != null) {
            if (profile.username() != null && !profile.username().isBlank())
                builder.withAuthentication(profile.username(), profile.password());
            else
                builder.withPassword(profile.password());
        }
        RedisClient client = RedisClient.create(builder.build());
        // A lost reply must never cause Lettuce to replay FLUSHDB on a new socket (ADR-066).
        client.setOptions(ClientOptions.builder().autoReconnect(false).build());
        boolean checkingAuthority = false;
        boolean attempted = false;
        try (var connection = client.connect()) {
            // FLUSHDB is O(N) and blocks the server; the URI timeout that covers the handshake would
            // abort a large flush client-side while the server keeps flushing. Probe DBSIZE (O(1))
            // and widen just this command's timeout by the key count.
            Long keys = connection.sync().dbsize();
            connection.setTimeout(flushTimeoutFor(keys == null ? 0L : keys));
            checkingAuthority = true;
            checkLease.run();
            checkingAuthority = false;
            attempted = true;
            return ResetResult.fromReply(endpoint, database, connection.sync().flushdb());
        } catch (RuntimeException error) {
            // A rejected or unreadable control decision stops the whole walk. Only a Redis
            // failure is an endpoint result that allows the remaining masters to be visited.
            if (checkingAuthority)
                throw error;
            String reason = attempted && !(error instanceof io.lettuce.core.RedisCommandExecutionException)
                    ? "FLUSHDB outcome unknown, inspect target before retrying: " + safe(error)
                    : safe(error);
            return new ResetResult(endpoint, database, false, reason, Instant.now());
        } finally {
            client.shutdown();
        }
    }
    Duration flushTimeoutFor(long keys) {
        long scaled = flushBaseTimeoutSeconds
                + Math.max(0L, keys) * flushPerMillionKeysSeconds / 1_000_000L;
        return Duration.ofSeconds(Math.min(Math.max(scaled, flushBaseTimeoutSeconds), flushMaxTimeoutSeconds));
    }
    /** The flush failure's cause chain for the {@code TARGET_FLUSH} event (ADR-041 §2). */
    private static String safe(Throwable error) {
        return FailureDetail.cut(FailureDetail.describe(error), 512);
    }
    public record ResetResult(String endpoint, int database, boolean success, String error, Instant completedAt) {
        static ResetResult fromReply(String endpoint, int database, String reply) {
            boolean confirmed = "OK".equals(reply);
            return new ResetResult(endpoint, database, confirmed,
                    confirmed ? null : "FLUSHDB did not return OK", Instant.now());
        }
    }
}
