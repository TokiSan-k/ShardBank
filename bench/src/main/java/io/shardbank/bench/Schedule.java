package io.shardbank.bench;

import java.util.Objects;
import java.util.SplittableRandom;

/**
 * When each operation of a paced run is due (ROADMAP 7.3): the open loop's clock. It decides
 * "operation k goes at time t" before the run starts sending, whatever the cluster does, which
 * is what makes it an OPEN loop - a slow reply delays nothing that comes after it.
 *
 * <ul>
 *   <li><b>POISSON</b> (the default): gaps are random, exponential with mean 1/rate. This is
 *       how independent users arrive - nobody waits for anybody else - so it has the natural
 *       bursts a real system sees, and queueing shows up below full load, as it does in life.
 *       ARCHITECTURE 16's choice.</li>
 *   <li><b>FIXED</b>: exactly 1/rate apart. Gentler than real traffic, so latency looks a little
 *       better than it would be; useful to separate burst effects from rate effects.</li>
 * </ul>
 *
 * <p>The gaps come from a generator seeded by the run's seed and drawn in order of k under this
 * object's lock, so the same seed gives the same due times however the client threads take
 * them - like {@link Workload}, the schedule depends on the seed alone.
 *
 * <p>Only slots due before the end of the run are handed out; the run stops when they are.
 */
final class Schedule {

    /** Operation {@code k} is due at {@code dueNanos} (System.nanoTime()). */
    record Slot(long k, long dueNanos) { }

    private final BenchConfig.Arrivals arrivals;
    private final double meanGapNanos;
    private final long startNanos;
    private final long endNanos;
    private final SplittableRandom gaps;

    // Guarded by this.
    private long nextK;
    /** Slot nextK is due at startNanos + this. A double, so Poisson gaps do not lose their fractions. */
    private double nextOffsetNanos;

    Schedule(BenchConfig.Arrivals arrivals, double ratePerSecond, long startNanos, long endNanos, long seed) {
        this.arrivals = Objects.requireNonNull(arrivals, "arrivals");
        if (!(ratePerSecond > 0 && ratePerSecond < Double.POSITIVE_INFINITY)) {
            throw new IllegalArgumentException("a schedule needs a positive rate, got " + ratePerSecond);
        }
        this.meanGapNanos = 1e9 / ratePerSecond;
        this.startNanos = startNanos;
        this.endNanos = endNanos;
        this.gaps = new SplittableRandom(seed);
    }

    /** The next slot in due order, or null once the next one would be due at or after the end. */
    synchronized Slot claim() {
        long due = nextDue();
        if (due - endNanos >= 0) {
            return null;    // not advanced: every later claim ends here too
        }
        Slot slot = new Slot(nextK, due);
        advance();
        return slot;
    }

    /**
     * How many slots fall before the end: what a run that kept up would have sent. Call it once
     * the run is over - it hands out what is left, so the comparison with what was sent shows
     * how many a lagging pool never got to.
     */
    synchronized long dueBeforeEnd() {
        while (nextDue() - endNanos < 0) {
            advance();
        }
        return nextK;
    }

    private long nextDue() {
        return startNanos + (long) nextOffsetNanos;
    }

    private void advance() {
        nextK++;
        nextOffsetNanos = switch (arrivals) {
            // From k, not by adding gaps, so rounding cannot drift over a long run.
            case FIXED -> nextK * meanGapNanos;
            // Inverse transform: -ln(1 - u) is exponential with mean 1 for u in [0, 1).
            case POISSON -> nextOffsetNanos - Math.log(1 - gaps.nextDouble()) * meanGapNanos;
        };
    }
}
