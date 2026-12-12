package io.shardbank.core.time;

/**
 * A clock you set by hand. For unit tests that exercise time-dependent logic without
 * standing up a scheduler: set the time, call the method under test, set it again.
 *
 * <p>Not thread-safe, and not intended to be.
 */
public final class ManualClock implements Clock {

    private long monotonicNanos;
    private long wallMillis;

    public ManualClock() {
        this(0L, 0L);
    }

    public ManualClock(long monotonicNanos, long wallMillis) {
        this.monotonicNanos = monotonicNanos;
        this.wallMillis = wallMillis;
    }

    @Override public long monotonicNanos() {
        return monotonicNanos;
    }

    @Override public long wallMillis() {
        return wallMillis;
    }

    /** Advances both clocks together, the normal case. */
    public ManualClock advanceMillis(long millis) {
        return advanceNanos(millis * 1_000_000L);
    }

    public ManualClock advanceNanos(long nanos) {
        if (nanos < 0) {
            throw new IllegalArgumentException("monotonic time cannot go backwards: " + nanos);
        }
        this.monotonicNanos += nanos;
        this.wallMillis += nanos / 1_000_000L;
        return this;
    }

    /** Moves the calendar clock only, in either direction. Monotonic time is untouched. */
    public ManualClock jumpWallMillis(long deltaMillis) {
        this.wallMillis += deltaMillis;
        return this;
    }

    @Override public String toString() {
        return "ManualClock[mono=" + monotonicNanos + "ns, wall=" + wallMillis + "ms]";
    }
}
