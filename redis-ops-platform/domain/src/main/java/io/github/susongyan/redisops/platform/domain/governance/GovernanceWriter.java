package io.github.susongyan.redisops.platform.domain.governance;

/** Durable dispatch authority. Never expire an owner based on time alone. */
public interface GovernanceWriter {
    enum Kind {
        TTL, CLEANUP
    }
    record Owner(Kind kind, long task, long version) {
    }

    /** Unsent is a subset of unaffected. Unknown includes outstanding reservations. */
    record Impact(long confirmed, long unaffected, long unknown, long unsent) {
    }
    Impact impact(long cleanupTask);
    void acquire(Owner owner, long cluster, int database);
    boolean begin(Owner owner);
    void reserve(Owner owner, long run, int count);
    void settle(Owner owner, int confirmed, int unaffected, int unknown, int unsent);
    void release(Owner owner);
}
