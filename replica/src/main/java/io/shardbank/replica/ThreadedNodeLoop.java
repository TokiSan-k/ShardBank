package io.shardbank.replica;

import io.shardbank.core.time.Scheduler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * The production {@link NodeLoop}: one consumer thread draining a queue, and the only place
 * in {@code replica/} where concurrency is allowed to exist (ARCHITECTURE section 6,
 * "Concurrency lives only in the production driver").
 *
 * <p>Two threads per node and no more: this one, which owns all node state, and a
 * single-threaded timer executor that does nothing but {@link #submit} when a delay expires.
 * The timer thread never runs a task itself.
 *
 * <p>A task that throws is logged and dropped, and the loop continues. That is the opposite
 * of {@code SimTransport}'s deliberate no-catch: in simulation a throwing handler is the bug
 * the run exists to find, in production it must not silently take the node down.
 */
public final class ThreadedNodeLoop implements NodeLoop {

    private static final Logger log = LoggerFactory.getLogger(ThreadedNodeLoop.class);

    private static final Runnable STOP = () -> { };

    private final String name;
    private final BlockingQueue<Runnable> queue = new LinkedBlockingQueue<>();

    private Thread loop;
    private ScheduledExecutorService timers;
    private volatile boolean running;

    public ThreadedNodeLoop(String name) {
        this.name = Objects.requireNonNull(name, "name");
    }

    @Override public void start() {
        if (running) throw new IllegalStateException("already started");
        running = true;
        timers = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, name + "-timer");
            t.setDaemon(true);
            return t;
        });
        loop = new Thread(this::drain, name + "-loop");
        loop.start();
    }

    /** Enqueues {@code task} to run on the loop thread. Safe to call from any thread. */
    @Override public void submit(Runnable task) {
        Objects.requireNonNull(task, "task");
        if (!running) return;            // shutting down: drop, do not throw at a gRPC thread
        queue.add(task);
    }

    /**
     * Runs {@code task} on the LOOP thread, {@code delayNanos} from now. The timer thread
     * only enqueues; it never runs the task itself.
     */
    @Override public Scheduler.Cancellable scheduleNanos(long delayNanos, Runnable task) {
        Objects.requireNonNull(task, "task");
        if (!running) return Scheduler.Cancellable.NOOP;
        ScheduledFuture<?> f = timers.schedule(
                () -> submit(task), Math.max(0L, delayNanos), TimeUnit.NANOSECONDS);
        return () -> f.cancel(false);
    }

    @Override public boolean onLoopThread() {
        return Thread.currentThread() == loop;
    }

    private void drain() {
        while (true) {
            Runnable task;
            try {
                task = queue.take();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (task == STOP) return;
            try {
                task.run();
            } catch (Throwable t) {
                log.error("{}: task threw, loop continues", name, t);
            }
        }
    }

    /** Stops the timer thread, drains nothing further, and joins the loop thread. */
    @Override public void close() {
        if (!running) return;
        running = false;
        if (timers != null) timers.shutdownNow();
        queue.add(STOP);
        try {
            loop.join(TimeUnit.SECONDS.toMillis(5));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
