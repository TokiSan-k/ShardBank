package io.shardbank.bench;

/**
 * One request's clock readings, all {@code System.nanoTime()} (ROADMAP 7.3), and the one rule
 * that turns them into its latency.
 *
 * <pre>
 *   due ......... claimed ..... sent ................. done
 *   the schedule  a client was  submit()              submit() returned: a reply,
 *   said "now"    free for it   called                or the client gave up
 * </pre>
 *
 * <p><b>The rule.</b> If a client was free when the request fell due (claimed at or before
 * due), the cluster could have had it on time, and its latency is measured from the actual
 * send: any lateness is the bench's own timer, not the system. If every client was busy when
 * it fell due (claimed after due), it waited for one, and the wait counts: that is the
 * coordinated-omission correction (ARCHITECTURE 16). A stall makes every client busy, so the
 * requests that fall due during it are measured from when they were due - the stall is in the
 * numbers, not omitted from them.
 *
 * <p>Why not always from due: on Windows a thread asked to sleep until a time wakes about
 * 1 ms late (Thread.sleep; LockSupport.parkNanos was measured at ~15 ms). On loopback a whole
 * request can take about that long, so counting the timer's error as latency would double it.
 * The timer's error is reported separately ({@link #lagNanos}), so the reader can see it.
 *
 * <p>Unpaced (closed loop), a request is due the moment its client is free, so due = claimed
 * = sent, and its latency is the service time - which is exactly why a closed loop hides a
 * stall: nothing falls due while every client is stuck.
 */
record Timing(long due, long claimed, long sent, long done) {

    /** A closed-loop request: due when its client was free, sent at once. */
    static Timing unpaced(long sent, long done) {
        return new Timing(sent, sent, sent, done);
    }

    /** Every client was busy when it fell due: it waited for one. */
    boolean late() {
        return claimed - due > 0;
    }

    /** The latency reported: from due if it had to wait for a client, else from the send. */
    long responseNanos() {
        return late() ? done - due : done - sent;
    }

    /** From the send to the answer: what a closed-loop tool would call the latency. */
    long serviceNanos() {
        return done - sent;
    }

    /** Late requests only: how long it waited for a free client. */
    long waitNanos() {
        return late() ? sent - due : 0;
    }

    /** On-time requests only: how late the bench's own timer sent it. */
    long lagNanos() {
        return late() ? 0 : Math.max(0, sent - due);
    }
}
