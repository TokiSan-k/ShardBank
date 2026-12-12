package io.shardbank.core.time;

import java.util.PriorityQueue;

/**
 * Deterministic scheduler over a {@link VirtualTimeline}: a priority queue of
 * (fireAtNanos, insertionSeq, task), drained on one thread.
 *
 * <p>This is the seed of the M0 task 0.7 simulation scheduler. It already gives you the
 * 0.8 exit criterion: 10,000 virtual seconds in milliseconds of CPU, byte-identical for
 * a given input. {@code sim/} will grow it into something that also owns the message
 * queue, the seeded RNG and the fault model.
 *
 * <p>Determinism rests on two things: virtual time never advances except when this loop
 * pops an entry, and ties are broken by insertion order rather than by whatever the heap
 * felt like. Do not replace the tie-break with a hash or an identity comparison.
 */
public final class VirtualScheduler implements Scheduler {

    private record Entry(long fireAtNanos, long seq, Runnable task, boolean[] cancelled)
            implements Comparable<Entry> {
        @Override public int compareTo(Entry other) {
            int byTime = Long.compare(fireAtNanos, other.fireAtNanos);
            return byTime != 0 ? byTime : Long.compare(seq, other.seq);
        }
    }

    private final VirtualTimeline timeline;
    private final PriorityQueue<Entry> queue = new PriorityQueue<>();
    private long nextSeq;

    public VirtualScheduler(VirtualTimeline timeline) {
        this.timeline = timeline;
    }

    public VirtualTimeline timeline() {
        return timeline;
    }

    @Override public Cancellable scheduleNanos(long delayNanos, Runnable task) {
        long fireAt = timeline.nowNanos() + Math.max(0L, delayNanos);
        boolean[] cancelled = new boolean[1];
        queue.add(new Entry(fireAt, nextSeq++, task, cancelled));
        return () -> cancelled[0] = true;
    }

    /** Number of tasks still queued, cancelled ones included. Diagnostics only. */
    public int pending() {
        return queue.size();
    }

    /** Virtual time at which the next task fires, or -1 if nothing is queued. */
    public long nextFireAtNanos() {
        Entry head = queue.peek();
        return head == null ? -1L : head.fireAtNanos();
    }

    /**
     * Runs every task due at or before {@code untilNanos}, then leaves the clock at
     * {@code untilNanos}. Tasks scheduled by tasks are honoured within the same call.
     *
     * @return how many tasks actually ran
     */
    public int runUntilNanos(long untilNanos) {
        int ran = 0;
        while (true) {
            Entry head = queue.peek();
            if (head == null || head.fireAtNanos() - untilNanos > 0) {
                break;
            }
            queue.poll();
            timeline.advanceTo(head.fireAtNanos());
            if (!head.cancelled()[0]) {
                head.task().run();
                ran++;
            }
        }
        timeline.advanceTo(untilNanos);
        return ran;
    }

    /** Runs everything currently queued, however far in the future. */
    public int runUntilIdle() {
        int ran = 0;
        Entry head;
        while ((head = queue.poll()) != null) {
            timeline.advanceTo(head.fireAtNanos());
            if (!head.cancelled()[0]) {
                head.task().run();
                ran++;
            }
        }
        return ran;
    }

    public int advanceByMillis(long millis) {
        return runUntilNanos(timeline.nowNanos() + millis * 1_000_000L);
    }
}