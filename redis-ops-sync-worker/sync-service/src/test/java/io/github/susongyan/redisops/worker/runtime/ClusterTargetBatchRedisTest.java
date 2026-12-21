package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.CommandPlan;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;

/**
 * Runs the same real-server failure matrix on the node owning slot 0 of a disposable Cluster,
 * through the anchor session a Cluster channel keeps there (ADR-040 §1): the fence and cursor
 * of the channel and every business key carry the slot tag, so the session-level protocol is
 * the same as for a standalone target.
 */
class ClusterTargetBatchRedisTest extends TargetBatchRedisTest {
    @Override
    String endpointVariable() {
        return "SYNC_BATCH_TEST_CLUSTER_SLOT0";
    }

    @Override
    TargetCommandSession session(String address) throws IOException {
        var profile = new WorkerRedisConnectionProfile(1, WorkerClusterMode.CLUSTER,
                List.of(address), null, null, "NONE", null);
        return TargetCommandSession.clusterSlot(profile, RedisEndpoint.parse(address), taskId,
                Duration.ofSeconds(2), Duration.ofSeconds(10), "fixture", 0);
    }

    @Override
    String heartbeatKey() {
        return "__redis_ops_sync_hb__:{" + ClusterSlotKeyspace.tag(0) + "}:" + taskId + ":fixture";
    }

    @Override
    String key(String suffix) {
        return "batch-fixture:{" + ClusterSlotKeyspace.tag(0) + "}:" + taskId + ":" + suffix;
    }

    @Override
    String checkpointKey() {
        return new String(ClusterSlotKeyspace.cursor(taskId, "fixture", 0), StandardCharsets.US_ASCII);
    }

    @Override
    String fenceKey() {
        return new String(ClusterSlotKeyspace.fence(taskId, "fixture", 0), StandardCharsets.US_ASCII);
    }

    @Override
    CommandPlan.PlannedCommand planned(String... args) {
        return new CommandPlan.PlannedCommand(0, super.planned(args).arguments());
    }
}
