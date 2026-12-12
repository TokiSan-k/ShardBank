package io.shardbank.core.time;

/**
 * Source of time. Injected everywhere; never reached for statically.
 *
 * <p>Implementations: {@link SystemClock} (production), {@link VirtualClock} (simulation),
 * {@link ManualClock} (unit tests).
 *
 * <p>Implementations must be cheap and side-effect free. {@code monotonicNanos()} in
 * particular is called on hot paths and must be safe to call repeatedly.
 */
public interface Clock {

    /**
     * Milliseconds since the Unix epoch.
     *
     * <p>Comparable across machines and meaningful to humans, but MAY JUMP BACKWARDS
     * (NTP step, VM migration, an admin with a keyboard). Use for log lines, trace
     * timestamps and {@code checkpoints.created_at}.
     *
     * <p>NEVER subtract two of these to obtain a duration. Use {@link #monotonicNanos()}.
     */
    long wallMillis();

    /**
     * Nanoseconds from an arbitrary, per-process origin. Never decreases.
     *
     * <p>The origin differs per node, so comparing values across nodes is meaningless
     * (the simulator deliberately randomises origins so such a bug fails loudly).
     * Use for all durations, timeouts, deadlines, lease expiries and latency measurement.
     */
    long monotonicNanos();

    // ---- deadline helpers -------------------------------------------------
    // All use subtraction-then-compare, which is correct across the whole long
    // range; `now >= deadline` is not, because the monotonic origin is arbitrary
    // and may be negative.

    /** A deadline {@code delayMillis} in the future, on the monotonic timeline. */
    default long deadlineAfterMillis(long delayMillis) {
        return monotonicNanos() + delayMillis * 1_000_000L;
    }

    /** True once {@code deadlineNanos} has been reached or passed. */
    default boolean isPast(long deadlineNanos) {
        return monotonicNanos() - deadlineNanos >= 0;
    }

    /** Nanoseconds still to run on {@code deadlineNanos}; zero once expired. */
    default long remainingNanos(long deadlineNanos) {
        return Math.max(0L, deadlineNanos - monotonicNanos());
    }

    /** Nanoseconds elapsed since a previously captured {@link #monotonicNanos()}. */
    default long elapsedNanosSince(long startNanos) {
        return monotonicNanos() - startNanos;
    }

    /** Milliseconds elapsed since a previously captured {@link #monotonicNanos()}. */
    default long elapsedMillisSince(long startNanos) {
        return elapsedNanosSince(startNanos) / 1_000_000L;
    }
}