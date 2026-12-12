package io.shardbank.core.time;

/**
 * The single global timeline of a simulation run. Advanced ONLY by the simulation
 * scheduler, and only forwards.
 *
 * <p>Every node in a run shares one timeline but gets its own {@link VirtualClock}
 * view of it, with a private origin, drift rate and wall offset. That is what lets
 * {@code chaos clock-skew n7 +150ms} affect exactly one node.
 *
 * <p>Ownership: the first thread to touch the timeline binds it. Any later access
 * from another thread throws. The core is single-threaded by design; this turns a
 * silent heisenbug into a stack trace.
 */
public final class VirtualTimeline {

    private long nowNanos;
    private Thread owner;

    public VirtualTimeline() {
        this(0L);
    }

    public VirtualTimeline(long startNanos) {
        this.nowNanos = startNanos;
    }

    /** Current virtual time in nanoseconds. */
    public long nowNanos() {
        bindOrCheckOwner();
        return nowNanos;
    }

    /**
     * Move time forward to {@code targetNanos}. Scheduler use only.
     *
     * @throws IllegalArgumentException if time would move backwards
     */
    public void advanceTo(long targetNanos) {
        bindOrCheckOwner();
        if (targetNanos - nowNanos < 0) {
            throw new IllegalArgumentException(
                    "virtual time would move backwards: " + nowNanos + " -> " + targetNanos);
        }
        this.nowNanos = targetNanos;
    }

    /** Convenience for tests and chaos scripts. */
    public void advanceByMillis(long millis) {
        advanceTo(nowNanos() + millis * 1_000_000L);
    }

    /** Release the owner binding. Test fixtures only. */
    public void unbind() {
        this.owner = null;
    }

    private void bindOrCheckOwner() {
        Thread current = Thread.currentThread();
        if (owner == null) {
            owner = current;
        } else if (owner != current) {
            throw new IllegalStateException(
                    "VirtualTimeline touched from " + current.getName()
                            + " but owned by " + owner.getName()
                            + " - simulation must be single-threaded");
        }
    }

    @Override public String toString() {
        return "VirtualTimeline[now=" + nowNanos + "ns]";
    }
}