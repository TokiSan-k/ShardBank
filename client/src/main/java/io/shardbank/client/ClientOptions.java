package io.shardbank.client;

import io.shardbank.core.config.Config;

/**
 * How long a {@link ShardBankClient} waits, and how it retries (ARCHITECTURE 19).
 *
 * @param requestDeadlineMs the whole request, every retry included. Past it the client
 *                          gives up - the request may still execute, which is why a
 *                          retry of it would carry the same timestamp
 * @param attemptTimeoutMs  how long one round may stay silent before the client asks
 *                          every node of the cluster instead
 * @param backoffMinMs      the first pause after every call of a round has failed;
 *                          doubles each time, with jitter, up to backoffMaxMs
 * @param maxReroutes       WRONG_SHARD replies followed before giving up. One is the
 *                          normal case (M3 exit criterion); more means maps disagree
 */
public record ClientOptions(long requestDeadlineMs, long attemptTimeoutMs, long backoffMinMs,
                            long backoffMaxMs, int maxReroutes) {

    public ClientOptions {
        if (requestDeadlineMs <= 0 || attemptTimeoutMs <= 0) {
            throw new IllegalArgumentException("deadlines must be positive");
        }
        if (backoffMinMs <= 0 || backoffMaxMs < backoffMinMs) {
            throw new IllegalArgumentException("need 0 < backoffMinMs <= backoffMaxMs");
        }
        if (maxReroutes < 1) throw new IllegalArgumentException("maxReroutes must be at least 1");
    }

    /**
     * The whole request gets clientRequestMs, the same patience a node gives a call before
     * dropping it. A quiet round gets a fifth of that, so a dead leader costs about a
     * second, not the whole deadline.
     */
    public static ClientOptions from(Config.TimeoutConfig timeouts) {
        long total = timeouts.clientRequestMs();
        return new ClientOptions(total, Math.max(100, total / 5), 50, 800, 3);
    }
}
