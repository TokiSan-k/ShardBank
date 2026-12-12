package io.shardbank.replica;

import io.shardbank.core.time.Scheduler;

/**
 * The node's single execution context: everything that mutates node state runs here, one
 * task at a time, in submission order.
 *
 * <p>gRPC handler threads and timer threads never touch that state; they only {@link #submit}.
 * State owned by loop tasks therefore needs no locks and no volatile fields, which is the same
 * property {@code SimTransport} gets for free by being single-threaded, and it is what keeps a
 * production bug reproducible in the simulator.
 *
 * <p>It extends {@link Scheduler} for exactly the reason that interface's javadoc gives: a
 * timer must not run its task on the timer thread, it must push the task onto this queue. At
 * M1 that is how {@code SetTimer}/{@code CancelTimer} actions become {@code TimerFired} events;
 * at M0 it is how the ping tick fires.
 *
 * <p><b>Why this is an interface.</b> ARCHITECTURE section 6 puts two drivers on top of the
 * same node code: the production one with threads and sockets, and the simulation one with a
 * virtual clock on a single thread. This is the seam between them. {@link ThreadedNodeLoop} is
 * the production implementation; {@code sim/}'s implementation will have no threads at all -
 * {@code submit} becomes {@code scheduleNanos(0, task)} on the {@code VirtualScheduler}, and
 * {@link #onLoopThread()} is trivially true. Keeping {@link Node} and {@link PingService}
 * written against this type rather than against the threaded class is what lets the simulator
 * drive the same {@code Node} production runs, instead of a lookalike built for testing.
 */
public interface NodeLoop extends Scheduler, AutoCloseable {

    /** Begins consuming tasks. Submissions before this are implementation-defined. */
    void start();

    /** Enqueues {@code task} to run on the loop. Safe to call from any thread. */
    void submit(Runnable task);

    /** True when the caller is executing on the loop. For assertions in loop-confined state. */
    boolean onLoopThread();

    /** Throws unless called on the loop. Cheap; call it in state-mutating methods. */
    default void assertOnLoop() {
        if (!onLoopThread()) {
            throw new IllegalStateException(
                    "loop-confined state touched from " + Thread.currentThread().getName());
        }
    }

    /** Stops the loop. Narrowed from {@link AutoCloseable} so callers need no try/catch. */
    @Override void close();
}
