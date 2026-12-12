package io.shardbank.core.time;

/**
 * One node's view of a {@link VirtualTimeline}.
 *
 * <p>Models two independent, physically distinct clock faults:
 *
 * <ul>
 *   <li><b>Drift rate</b> ({@link #setDriftPpm}) - this node's clock runs fast or slow.
 *       Affects both monotonic and wall time. This is the fault that the leader-lease
 *       safety margin (ARCHITECTURE section 12) is sized against, and the reason the
 *       config exposes {@code clockDriftPpm}.</li>
 *   <li><b>Wall jump</b> ({@link #jumpWallMillis}) - NTP steps the calendar clock. Affects
 *       wall time ONLY. A real monotonic clock never jumps, so neither does this one.
 *       A correct lease implementation is therefore immune to wall jumps, and a test that
 *       jumps the wall clock is a test that nobody computed a lease from the wrong method.</li>
 * </ul>
 *
 * <p>A process pause (GC, VM steal, {@code chaos pause n4 3s}) is NOT a clock fault and is
 * not modelled here. The clock stays correct while the process fails to run; the simulation
 * scheduler implements it by withholding event delivery. Modelling a pause as a clock jump
 * would test the wrong thing.
 *
 * <p>{@code monotonicNanos()} and {@code wallMillis()} are pure functions of the timeline,
 * so repeated reads within one tick return identical values and no state is mutated on a
 * read path.
 */
public final class VirtualClock implements Clock {

    /** Any node reading anything meaningful into another node's monotonic value is a bug. */
    private static final long ORIGIN_SPREAD_NANOS = 1_000_000_000_000L; // ~16.6 minutes

    private final VirtualTimeline timeline;
    private final long monotonicOriginNanos;
    private final long wallOriginMillis;

    // Drift is integrated from a rebasable origin so that changing the rate mid-run
    // does not retroactively rewrite the past, and so that the result never depends
    // on how often the clock happens to be read.
    private long baseGlobalNanos;
    private long baseLocalNanos;
    private double driftPpm;

    private long wallJumpNanos;

    private VirtualClock(VirtualTimeline timeline, long monotonicOriginNanos, long wallOriginMillis) {
        this.timeline = timeline;
        this.monotonicOriginNanos = monotonicOriginNanos;
        this.wallOriginMillis = wallOriginMillis;
        this.baseGlobalNanos = timeline.nowNanos();
        this.baseLocalNanos = 0L;
    }

    /**
     * Creates a node's clock with a deterministic but node-specific monotonic origin,
     * derived from {@code nodeOrdinal} and the run seed. Two nodes never share an origin,
     * so code that compares monotonic values across nodes produces obviously wrong numbers.
     *
     * @param wallOriginMillis the epoch-millis this run's virtual time zero maps to
     */
    public static VirtualClock forNode(VirtualTimeline timeline,
                                       int nodeOrdinal,
                                       long seed,
                                       long wallOriginMillis) {
        long mixed = mix(seed * 31L + nodeOrdinal);
        long origin = Math.floorMod(mixed, ORIGIN_SPREAD_NANOS) - (ORIGIN_SPREAD_NANOS / 2);
        return new VirtualClock(timeline, origin, wallOriginMillis);
    }

    /** Origin-free variant for unit tests that do not care about cross-node confusion. */
    public static VirtualClock simple(VirtualTimeline timeline) {
        return new VirtualClock(timeline, 0L, 0L);
    }

    @Override public long monotonicNanos() {
        return monotonicOriginNanos + localElapsedNanos(timeline.nowNanos());
    }

    @Override public long wallMillis() {
        long local = localElapsedNanos(timeline.nowNanos()) + wallJumpNanos;
        return wallOriginMillis + Math.floorDiv(local, 1_000_000L);
    }

    // ---- chaos hooks ------------------------------------------------------

    /**
     * Sets this node's clock rate. Positive runs fast, negative runs slow.
     * The elapsed time so far is rebased first, so the change applies only from now on.
     *
     * @param ppm parts per million, e.g. 200.0 for the configured {@code clockDriftPpm}
     */
    public void setDriftPpm(double ppm) {
        if (!(Math.abs(ppm) < 1_000_000.0)) {
            throw new IllegalArgumentException("|driftPpm| must be < 1e6, was " + ppm);
        }
        long g = timeline.nowNanos();
        this.baseLocalNanos = localElapsedNanos(g);
        this.baseGlobalNanos = g;
        this.driftPpm = ppm;
    }

    public double driftPpm() {
        return driftPpm;
    }

    /**
     * Steps this node's calendar clock. Wall time only; monotonic time is unaffected,
     * exactly as on a real machine. Negative values are legal.
     */
    public void jumpWallMillis(long deltaMillis) {
        this.wallJumpNanos += deltaMillis * 1_000_000L;
    }

    // ---- internals --------------------------------------------------------

    private long localElapsedNanos(long globalNanos) {
        long elapsed = globalNanos - baseGlobalNanos;
        return baseLocalNanos + elapsed + Math.round(elapsed * driftPpm / 1_000_000.0);
    }

    private static long mix(long z) {
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }

    @Override public String toString() {
        return "VirtualClock[mono=" + monotonicNanos() + "ns, drift=" + driftPpm + "ppm]";
    }
}
