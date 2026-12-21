package io.github.susongyan.redisops.worker.domain;

import io.github.susongyan.redisops.worker.runtime.WorkerClusterMode;

/**
 * Read-only Worker projection of a Redis asset. Column order is the constructor order: MyBatis maps
 * the row onto the record by position.
 */
public record WorkerClusterView(long id, String name, WorkerClusterMode mode, String redisVersion, String endpoint,
        WorkerClusterStatus status) {
    public boolean active() {
        return status == WorkerClusterStatus.ACTIVE;
    }

    /**
     * The asset as an operator reads it in a report: the name chosen on the platform, with the id
     * kept next to it because a report outlives a rename.
     */
    public String label() {
        return (name == null || name.isBlank() ? "cluster" : name.trim()) + " (" + id + ")";
    }
}
