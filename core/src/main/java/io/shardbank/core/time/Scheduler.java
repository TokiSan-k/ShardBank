package io.shardbank.core.time;

/**
 * "Call me later" - the second half of the time capability, kept separate from
 * {@link Clock} because the implementations are unrelated.
 *
 * <p>The protocol cores never see this either. {@code replica/} translates the core's
 * {@code SetTimer}/{@code CancelTimer} actions into schedule/cancel calls, and turns the
 * callback into a {@code TimerFired} event pushed onto the node's single-threaded queue.
 * The callback must never touch a protocol core directly.
 *
 * <p>Delays are expressed on the same timeline as {@link Clock#monotonicNanos()}.
 */
public interface Scheduler {

    /** Runs {@code task} once, {@code delayMillis} from now. */
    default Cancellable schedule(long delayMillis, Runnable task) {
        return scheduleNanos(delayMillis * 1_000_000L, task);
    }

    /** Runs {@code task} once, {@code delayNanos} from now. A delay <= 0 fires at the next tick. */
    Cancellable scheduleNanos(long delayNanos, Runnable task);

    /** Handle for a scheduled task. {@code cancel()} is idempotent and safe after firing. */
    interface Cancellable {
        void cancel();

        Cancellable NOOP = () -> { };
    }
}