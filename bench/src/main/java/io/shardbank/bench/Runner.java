package io.shardbank.bench;

import io.shardbank.client.RequestFailedException;
import io.shardbank.client.ShardBankClient;
import io.shardbank.core.op.Operation;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Outcome;

import java.io.PrintStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Sends the workload through a pool of clients for warmup + duration (ROADMAP 7.1, 7.3).
 *
 * <p>One thread per {@link ShardBankClient}, because a client allows one request in flight.
 * Platform threads, not virtual ones: submit() blocks inside {@code synchronized}, which on
 * Java 21 pins a virtual thread to its carrier, and a pool of pinned virtual threads is a small
 * pool.
 *
 * <p><b>Two ways to send.</b>
 * <ul>
 *   <li><b>Closed loop</b> (rate 0): a thread takes the next operation number from a shared
 *       counter as soon as its last request is answered. It finds the most this pool can push,
 *       but when the cluster stalls it stops sending, and the stall goes unmeasured.</li>
 *   <li><b>Open loop</b> (--rate): a {@link Schedule} decides in advance when each operation is
 *       due. A free thread takes the next slot, sleeps until it is due, and sends. If no thread
 *       was free when a slot fell due, the first one to come free sends it at once, and its
 *       latency counts from when it was due ({@link Timing}). Size the pool by Little's law -
 *       the report says how busy it was.</li>
 * </ul>
 * Either way the operation is {@code workload.op(k)} for the slot's k: the schedule decides when,
 * the workload decides what, and neither depends on which thread sends it.
 *
 * <p><b>The window.</b> A request counts in {@link Results} if it was due - closed loop: sent -
 * at or after warmup and before the end. Every request, warmup included, goes into the
 * {@link MoneyTally}: money moved then too.
 *
 * <p><b>Repeats</b> (ROADMAP 7.4). One Runner is one repeat: its own warmup, window and
 * Results. Repeat r starts at operation {@code firstOp}, where the one before it stopped, so
 * the repeats continue one seeded stream rather than replay it - a replay would send
 * AMALGAMATE again to accounts the first pass already emptied. Its arrivals are salted with r.
 */
final class Runner {

    private static final long PROGRESS_NANOS = TimeUnit.SECONDS.toNanos(10);
    /** Open loop and this far past the end, a thread stops even with due slots left: the run must end. */
    static final long OVERRUN_LIMIT_SECONDS = 10;
    private static final long OVERRUN_LIMIT_NANOS = TimeUnit.SECONDS.toNanos(OVERRUN_LIMIT_SECONDS);
    /** The schedule's seed is the run's, salted, so arrival gaps are not operation 0's draws. */
    private static final long ARRIVALS_SALT = 0xA771_7A15L;

    private final BenchConfig cfg;
    private final Workload workload;
    private final List<ShardBankClient> clients;
    private final MoneyTally tally;
    private final Results results = new Results();
    /** The first operation number this repeat sends: see the class comment. */
    private final long firstOp;
    private final int repeat;

    /** Closed loop: the next operation number. Open loop uses the schedule's. */
    private final AtomicLong next = new AtomicLong();
    private final AtomicLong sent = new AtomicLong();
    private final AtomicLong committedAll = new AtomicLong();
    private final AtomicLong noReplyAll = new AtomicLong();
    private final AtomicReference<Throwable> crashed = new AtomicReference<>();
    // Written before the threads start, read by them after: Thread.start() orders it.
    private long startNanos;
    private long measureFromNanos;
    private long endNanos;
    private Schedule schedule;

    Runner(BenchConfig cfg, Workload workload, List<ShardBankClient> clients, MoneyTally tally) {
        this(cfg, workload, clients, tally, 0, 0);
    }

    /**
     * @param firstOp the operation number to start from: 0 for the first repeat, then the sum
     *                of the earlier repeats' {@link #opsUsed()}
     * @param repeat  0-based; salts the arrival schedule and labels the progress lines
     */
    Runner(BenchConfig cfg, Workload workload, List<ShardBankClient> clients, MoneyTally tally,
           long firstOp, int repeat) {
        this.cfg = Objects.requireNonNull(cfg, "cfg");
        this.workload = Objects.requireNonNull(workload, "workload");
        this.clients = List.copyOf(clients);
        this.tally = Objects.requireNonNull(tally, "tally");
        if (firstOp < 0 || repeat < 0) throw new IllegalArgumentException("firstOp and repeat start at 0");
        this.firstOp = firstOp;
        this.repeat = repeat;
        next.set(firstOp);
    }

    /**
     * Runs to the end and returns the measured window's counts. Prints a progress line every
     * ten seconds to {@code out}.
     *
     * @throws IllegalStateException if a client thread died of something other than a
     *         request going unanswered - a bench bug, and the counts would be a lie
     */
    Results run(PrintStream out) throws InterruptedException {
        startNanos = System.nanoTime();
        measureFromNanos = startNanos + cfg.warmup().toNanos();
        endNanos = measureFromNanos + cfg.duration().toNanos();
        schedule = cfg.paced()
                ? new Schedule(cfg.arrivals(), cfg.targetRate(), startNanos, endNanos,
                        Workload.mix64((cfg.seed() ^ ARRIVALS_SALT) + repeat))
                : null;
        String label = cfg.repeats() > 1 ? String.format(Locale.ROOT, "[%d/%d] ", repeat + 1, cfg.repeats()) : "";

        List<Thread> threads = new ArrayList<>();
        for (ShardBankClient client : clients) {
            threads.add(Thread.ofPlatform().name("bench-" + client.clientId()).start(() -> work(client)));
        }

        long nextReport = startNanos + PROGRESS_NANOS;
        long lastCommitted = 0;
        for (Thread t : threads) {
            while (t.isAlive()) {
                t.join(Duration.ofNanos(Math.max(1_000_000, nextReport - System.nanoTime())));
                if (System.nanoTime() - nextReport >= 0) {
                    long committed = committedAll.get();
                    out.printf(Locale.ROOT, "  %s%4d s  %-9s %9.1f committed/s  (%d unanswered so far)%n",
                            label, TimeUnit.NANOSECONDS.toSeconds(nextReport - startNanos),
                            nextReport - measureFromNanos < 0 ? "warmup" : "measuring",
                            (committed - lastCommitted) / (PROGRESS_NANOS / 1e9), noReplyAll.get());
                    lastCommitted = committed;
                    nextReport += PROGRESS_NANOS;
                }
            }
        }
        if (crashed.get() != null) {
            throw new IllegalStateException("a bench thread failed: " + crashed.get(), crashed.get());
        }
        return results;
    }

    private void work(ShardBankClient client) {
        try {
            while (crashed.get() == null) {
                // The moment this client became free: before due means on time (Timing).
                long claimed = System.nanoTime();
                long k;
                long due;
                if (schedule != null) {
                    if (claimed - endNanos > OVERRUN_LIMIT_NANOS) return;
                    Schedule.Slot slot = schedule.claim();
                    if (slot == null) return;
                    k = firstOp + slot.k();
                    due = slot.dueNanos();
                    sleepUntil(due);
                } else {
                    if (claimed - endNanos >= 0) return;
                    k = next.getAndIncrement();
                    due = claimed;
                }
                Operation op = workload.op(k);
                long sentAt = System.nanoTime();
                ClientReply reply;
                try {
                    reply = client.submit(op);
                } catch (RequestFailedException noAnswer) {
                    // Not an outcome: it may yet execute. MoneyTally keeps it as a range.
                    reply = null;
                }
                long doneAt = System.nanoTime();
                sent.incrementAndGet();
                if (reply == null) {
                    noReplyAll.incrementAndGet();
                } else if (reply.outcome() == Outcome.COMMITTED) {
                    committedAll.incrementAndGet();
                }
                tally.record(op, reply);
                if (due - measureFromNanos >= 0) {
                    Timing timing = schedule != null
                            ? new Timing(due, claimed, sentAt, doneAt)
                            : Timing.unpaced(sentAt, doneAt);
                    results.record(op.type(), reply, workload.crossShard(op), timing);
                }
            }
        } catch (InterruptedException e) {
            // Nothing here interrupts a bench thread, so one that is was not meant to stop:
            // the run is missing a client, and its counts would not say so.
            Thread.currentThread().interrupt();
            crashed.compareAndSet(null, e);
        } catch (RuntimeException | Error e) {
            crashed.compareAndSet(null, e);
        }
    }

    /**
     * Thread.sleep, not LockSupport.parkNanos. On Windows with Java 21 parkNanos was measured
     * waking about 15 ms late, which is a whole loopback request; Thread.sleep wakes about 1 ms
     * late. Whatever lateness is left is the bench's, and Timing keeps it out of the latency.
     */
    private static void sleepUntil(long dueNanos) throws InterruptedException {
        long remaining;
        while ((remaining = dueNanos - System.nanoTime()) > 0) {
            Thread.sleep(Duration.ofNanos(remaining));
        }
    }

    /**
     * Operation numbers this repeat used up, for the next repeat's firstOp. An open loop counts
     * every slot due before the end, sent or not, so the next repeat never reuses one.
     */
    long opsUsed() {
        return schedule == null ? next.get() - firstOp : schedule.dueBeforeEnd();
    }

    /** Open loop only: slots due before the end that never went out - the pool fell too far behind. */
    long unsent() {
        return schedule == null ? 0 : Math.max(0, schedule.dueBeforeEnd() - sent.get());
    }
}
