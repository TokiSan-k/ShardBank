package io.shardbank.core.time;

/**
 * Production clock. Deliberately trivial: no caching, no background thread, no
 * cleverness. Anything with behaviour here is behaviour the simulator cannot see.
 */
public final class SystemClock implements Clock {

    public static final SystemClock INSTANCE = new SystemClock();

    @Override public long wallMillis() {
        return System.currentTimeMillis();
    }

    @Override public long monotonicNanos() {
        return System.nanoTime();
    }

    @Override public String toString() {
        return "SystemClock";
    }
}
