package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.RedisErrorException;
import io.github.susongyan.redisops.worker.protocol.RespValue;
import io.github.susongyan.redisops.worker.protocol.TargetErrorClass;

import java.io.IOException;
import java.time.Duration;
import java.util.function.Consumer;

/**
 * The retry budget of one fence publication (ADR-040 §2). A lost reply costs one more attempt on
 * a reopened target; a refusal that clears by itself ({@link TargetErrorClass#TRANSIENT}, the
 * table of ADR-040 §6: a Cluster answering CLUSTERDOWN while a node rejoins, LOADING after a
 * restart, OOM) is waited out with backoff. Nothing is written before the publication succeeds:
 * the refused command did not run, and a SET fence refused inside MULTI leaves the whole
 * transaction undone, so a retry repeats no data and touches no reserved key. A permanent
 * refusal is not retried; the caller fails the task as before.
 */
final class FencePublicationRetry {
    /** Waits of 1s, 2s, 4s and 8s precede the retries: {@value #MAX_REFUSED_RETRIES} + 1 attempts in about 15s. */
    static final int MAX_REFUSED_RETRIES = 4;

    /** One publication attempt on the current target session. */
    interface Attempt {
        TargetCommandSession.FencePublication publish() throws IOException;
    }

    /** Drops the current target session; the next attempt runs on a fresh one. */
    interface Reopen {
        void reopen() throws IOException;
    }

    /** How the publisher waits; the production one parks, bounded by the lease. */
    interface Pause {
        void pause(Duration duration, LeaseGuard leaseGuard);
    }

    private final Attempt attempt;
    private final Reopen reopen;
    private final LeaseGuard leaseGuard;
    private final Consumer<String> events;
    private final Pause pause;

    FencePublicationRetry(Attempt attempt, Reopen reopen, LeaseGuard leaseGuard, Consumer<String> events) {
        this(attempt, reopen, leaseGuard, events, TargetBatchApplier::pause);
    }

    FencePublicationRetry(Attempt attempt, Reopen reopen, LeaseGuard leaseGuard, Consumer<String> events,
            Pause pause) {
        this.attempt = attempt;
        this.reopen = reopen;
        this.leaseGuard = leaseGuard;
        this.events = events;
        this.pause = pause;
    }

    /**
     * @throws IOException
     *             unreachable after the one retry on a fresh session
     * @throws RedisErrorException
     *             refused for a reason nobody can wait out ({@link TargetErrorClass#PERMANENT})
     * @throws SyncBlockedException
     *             {@code BLOCKED_TARGET_UNREACHABLE}: refused through the whole budget
     */
    TargetCommandSession.FencePublication publish() throws IOException {
        int lostReplies = 0;
        int refusedRetries = 0;
        while (true) {
            try {
                return attempt.publish();
            } catch (IOException error) {
                // A lost reply says nothing about whether the fence landed; the next attempt reads
                // whatever this one left. One retry only.
                if (lostReplies >= 1)
                    throw error;
                lostReplies++;
                reopen.reopen();
            } catch (RedisErrorException refused) {
                if (refused.errorClass() != TargetErrorClass.TRANSIENT)
                    throw refused;
                if (refusedRetries >= MAX_REFUSED_RETRIES)
                    throw new SyncBlockedException("BLOCKED_TARGET_UNREACHABLE",
                            "target Redis kept refusing the fence publication: " + refused.getMessage());
                refusedRetries++;
                events.accept("TARGET_FENCE_REFUSED attempt=" + refusedRetries + " error=" + errorWord(refused));
                pause.pause(Duration.ofMillis(1000L << (refusedRetries - 1)), leaseGuard);
                // A session that cannot be reopened now (the topology is being reshaped, the node
                // is LOADING) is not a verdict: the next attempt meets the target as it is then.
                try {
                    reopen.reopen();
                } catch (IOException | IllegalStateException ignored) {
                    // The next attempt decides.
                }
            }
        }
    }

    /** The reply's first word, as Redis sent it, for the event; never the whole error text. */
    private static String errorWord(RedisErrorException refused) {
        return TargetErrorClass.errorWord(new RespValue.Error(refused.errorText())).orElse("ERR");
    }
}
