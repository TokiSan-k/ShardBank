package io.shardbank.bench;

import io.shardbank.core.op.TxnType;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Outcome;
import org.HdrHistogram.AbstractHistogram;
import org.HdrHistogram.ConcurrentHistogram;
import org.HdrHistogram.HistogramIterationValue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.ToLongFunction;

/**
 * What came back in the measured window, per operation type (ROADMAP 7.1, 7.3, 7.4). Many client
 * threads record at once, hence the atomic counters and the concurrent histograms.
 *
 * <p>Per type, not in total: a total over a mix blends a lease read with a two-round
 * distributed transaction, and moves whenever the mix does even if nothing got faster.
 *
 * <p>Throughput here means COMMITTED per second - goodput. An aborted request was work for the
 * cluster, not output for the bank (ROADMAP 7.6), so the abort rate is reported beside it.
 *
 * <p><b>Latency</b> is the response time ({@link Timing#responseNanos}, from due when a request
 * had to wait for a client) and the service time (send to answer). Each is kept two ways per
 * type: exact sums, for the means Little's law needs to size the pool, and an HdrHistogram for
 * the distribution a latency claim needs, p50 to p99.9 (ROADMAP 7.4). A request with no reply
 * counts at the time the client gave up on it: it held a client that long, and its user waited
 * that long. That makes it a floor on its latency; leaving it out would flatter the tail.
 */
final class Results {

    private static final int TYPES = TxnType.values().length;
    private static final int OUTCOMES = Outcome.values().length;
    /** A request the client gave up on: RequestFailedException. Not an outcome - it may still execute. */
    private static final int NO_REPLY = OUTCOMES;
    private static final int SLOTS = OUTCOMES + 1;
    /** Above this share of late requests, the report suspects the pool rather than the cluster. */
    static final double LATE_WARNING = 0.01;
    /** What the latency tables show, in percent. */
    static final double[] PERCENTILES = {50, 95, 99, 99.9};
    /**
     * A percentile with fewer samples than this above it is little more than the largest few
     * values, and moves a lot from run to run: the report marks it. So a p99 needs 1,000 samples
     * of its type, and a p99.9 needs 10,000.
     */
    static final int THIN_TAIL = 10;
    /**
     * Histograms record microseconds to 3 significant digits: every value to within 0.1%, from
     * 1 us up, resizing as needed. Finer than any clock this bench reads on Windows.
     */
    private static final int SIGNIFICANT_DIGITS = 3;
    /** Steps per halving of the distance to 100%, as in HdrHistogram's own .hgrm output. */
    private static final int SPECTRUM_TICKS = 5;

    private final AtomicLongArray counts = new AtomicLongArray(TYPES * SLOTS);
    private final AtomicLongArray penalties = new AtomicLongArray(TYPES);
    private final AtomicLongArray crossShard = new AtomicLongArray(TYPES);
    private final AtomicLongArray responseNanos = new AtomicLongArray(TYPES);
    private final AtomicLongArray serviceNanos = new AtomicLongArray(TYPES);
    private final ConcurrentHistogram[] responseHistograms = histograms();
    private final ConcurrentHistogram[] serviceHistograms = histograms();

    private final LongAdder late = new LongAdder();
    private final LongAdder waitNanos = new LongAdder();
    private final LongAdder lagNanos = new LongAdder();
    private final AtomicLong maxLagNanos = new AtomicLong();

    /** {@code reply} null means no reply. */
    void record(TxnType type, ClientReply reply, boolean crossShard, Timing timing) {
        int t = type.ordinal();
        int slot = reply == null ? NO_REPLY : reply.outcome().ordinal();
        counts.incrementAndGet(t * SLOTS + slot);
        if (reply != null && reply.outcome() == Outcome.COMMITTED && reply.penaltyApplied()) {
            penalties.incrementAndGet(t);
        }
        if (crossShard) {
            this.crossShard.incrementAndGet(t);
        }
        responseNanos.addAndGet(t, timing.responseNanos());
        serviceNanos.addAndGet(t, timing.serviceNanos());
        responseHistograms[t].recordValue(micros(timing.responseNanos()));
        serviceHistograms[t].recordValue(micros(timing.serviceNanos()));
        if (timing.late()) {
            late.increment();
            waitNanos.add(timing.waitNanos());
        } else {
            lagNanos.add(timing.lagNanos());
            maxLagNanos.accumulateAndGet(timing.lagNanos(), Math::max);
        }
    }

    long count(TxnType type, Outcome outcome) {
        return counts.get(type.ordinal() * SLOTS + outcome.ordinal());
    }

    long noReply(TxnType type) {
        return counts.get(type.ordinal() * SLOTS + NO_REPLY);
    }

    long sent(TxnType type) {
        long sum = 0;
        for (int slot = 0; slot < SLOTS; slot++) sum += counts.get(type.ordinal() * SLOTS + slot);
        return sum;
    }

    long penalties(TxnType type) {
        return penalties.get(type.ordinal());
    }

    long crossShard(TxnType type) {
        return crossShard.get(type.ordinal());
    }

    /** Mean response time of {@code type} in ms; 0 if none was sent. */
    double meanResponseMillis(TxnType type) {
        return meanMillis(responseNanos.get(type.ordinal()), sent(type));
    }

    /** Mean service time of {@code type} in ms; 0 if none was sent. */
    double meanServiceMillis(TxnType type) {
        return meanMillis(serviceNanos.get(type.ordinal()), sent(type));
    }

    /**
     * {@code type}'s latency at {@code percentile} (50, 99.9, ...) in ms, from its histogram:
     * response time, or service time if {@code service}. 0 if none was sent.
     */
    double percentileMillis(TxnType type, boolean service, double percentile) {
        return histogram(type, service).getValueAtPercentile(percentile) / 1000.0;
    }

    /** The slowest {@code type} request in ms: response time, or service time if {@code service}. */
    double maxMillis(TxnType type, boolean service) {
        return histogram(type, service).getMaxValue() / 1000.0;
    }

    long sent() {
        return sum(this::sent);
    }

    long committed() {
        return sum(t -> count(t, Outcome.COMMITTED));
    }

    long noReply() {
        return sum(this::noReply);
    }

    /** Answered, but not COMMITTED: contended, funds, and refusals. */
    long aborted() {
        return sent() - committed() - noReply();
    }

    /** Answered, but not COMMITTED, for one type. */
    long aborted(TxnType type) {
        return sent(type) - count(type, Outcome.COMMITTED) - noReply(type);
    }

    /** Aborted as a percent of ANSWERED: a request with no reply was neither. */
    double abortPercent(TxnType type) {
        return percent(aborted(type), sent(type) - noReply(type));
    }

    double abortPercent() {
        return percent(aborted(), sent() - noReply());
    }

    /** SEND_PAYMENT and AMALGAMATE sent: the denominator of ARCHITECTURE 14.4's cross-shard share. */
    long twoAccountSent() {
        return sent(TxnType.SEND_PAYMENT) + sent(TxnType.AMALGAMATE);
    }

    long twoAccountCrossShard() {
        return crossShard(TxnType.SEND_PAYMENT) + crossShard(TxnType.AMALGAMATE);
    }

    /** Requests that found every client busy when they fell due. */
    long late() {
        return late.sum();
    }

    /** The late requests' mean wait for a client: counted in their latency. */
    double meanWaitMillis() {
        return meanMillis(waitNanos.sum(), late());
    }

    /** How late the bench's own timer sent the on-time requests, on average: not counted. */
    double meanTimerLagMillis() {
        return meanMillis(lagNanos.sum(), sent() - late());
    }

    double maxTimerLagMillis() {
        return maxLagNanos.get() / 1e6;
    }

    /** One step of a latency distribution: {@code percentile} of requests took at most {@code millis}. */
    record Point(double percentile, double millis, long count) {}

    /**
     * {@code type}'s whole distribution, the data of HdrHistogram's .hgrm files: percentile
     * steps that halve the distance to 100% five times per halving, so the tail is as finely
     * drawn as the middle (ROADMAP 7.5, for scripts/plot.py's spectrum). Empty if none was sent.
     */
    List<Point> spectrum(TxnType type, boolean service) {
        List<Point> out = new ArrayList<>();
        for (HistogramIterationValue v : histogram(type, service).percentiles(SPECTRUM_TICKS)) {
            out.add(new Point(v.getPercentileLevelIteratedTo(), v.getValueIteratedTo() / 1000.0,
                    v.getTotalCountToThisValue()));
        }
        return out;
    }

    /**
     * Little's law, L = lambda x W: requests sent per second times the mean time each held a
     * client is the mean number of clients busy. The time-average of busy clients, read
     * straight off the clock as total service time over the window - the same number.
     */
    double meanBusyClients(double seconds) {
        return sum(t -> serviceNanos.get(t.ordinal())) / 1e9 / seconds;
    }

    /**
     * Fewer than THIN_TAIL of {@code count} samples lie above {@code percentile}. The 1e-9 is for
     * binary fractions: 100 - 99.9 is a hair under 0.1, which would call 10,000 samples too few
     * for a p99.9.
     */
    static boolean thin(long count, double percentile) {
        return count * (100 - percentile) / 100 + 1e-9 < THIN_TAIL;
    }

    /**
     * The table, then goodput and the cross-shard share. Columns: what was sent, where it ended.
     * "refused" is WRONG_SHARD (the client re-routes those, so it should stay 0) plus
     * INVALID_ARGUMENT (a bench bug, or TS switched off). Latency is {@link #latencyReport}'s.
     */
    String report(double seconds) {
        StringBuilder out = new StringBuilder();
        out.append(String.format(Locale.ROOT, "%-17s %9s %10s %10s %9s %8s %9s %12s %7s%n",
                "operation", "sent", "committed", "contended", "no-funds", "refused", "no-reply",
                "committed/s", "abort%"));
        for (TxnType type : MixProfile.OPERATIONS) {
            if (sent(type) == 0) continue;
            row(out, type.name(), sent(type), count(type, Outcome.COMMITTED),
                    count(type, Outcome.ABORTED_CONTENDED), count(type, Outcome.ABORTED_INSUFFICIENT_FUNDS),
                    count(type, Outcome.WRONG_SHARD) + count(type, Outcome.INVALID_ARGUMENT),
                    noReply(type), seconds);
        }
        row(out, "all", sent(), committed(),
                sum(t -> count(t, Outcome.ABORTED_CONTENDED)), sum(t -> count(t, Outcome.ABORTED_INSUFFICIENT_FUNDS)),
                sum(t -> count(t, Outcome.WRONG_SHARD) + count(t, Outcome.INVALID_ARGUMENT)),
                noReply(), seconds);

        out.append(String.format(Locale.ROOT, "%ngoodput: %.1f committed tx/s over %.1f s, abort rate %.2f%%%n",
                committed() / seconds, seconds, abortPercent()));
        long checks = count(TxnType.WRITE_CHECK, Outcome.COMMITTED);
        if (checks > 0) {
            out.append(String.format(Locale.ROOT, "WRITE_CHECK overdrafts (penalty charged): %d, %.2f%% of committed%n",
                    penalties(TxnType.WRITE_CHECK), percent(penalties(TxnType.WRITE_CHECK), checks)));
        }
        long twoAccount = twoAccountSent();
        if (twoAccount > 0) {
            long cross = twoAccountCrossShard();
            // ARCHITECTURE 14.4: the share of TWO-ACCOUNT operations, never of all of them,
            // which the arity-1 traffic would dilute.
            out.append(String.format(Locale.ROOT,
                    "two-account operations cross-shard: %.1f%% (%d of %d); of all operations: %.1f%%%n",
                    percent(cross, twoAccount), cross, twoAccount, percent(cross, sent())));
        }
        return out.toString();
    }

    /**
     * ROADMAP 7.4's tables: per type, the exact mean and the histogram's percentiles, in ms.
     * No row for all types together - it would be the blend the class comment warns about.
     *
     * <p>A closed loop has one table: latency runs from the send, so response and service time
     * are the same number. An open loop has two, and the gap between them is what a closed-loop
     * tool would have hidden: the time requests waited because the system was busy (7.11).
     */
    String latencyReport(boolean paced) {
        StringBuilder out = new StringBuilder();
        boolean thin;
        if (paced) {
            thin = latencyTable(out, "response time, ms - from due when every client was busy, else from the send", false);
            out.append('\n');
            thin |= latencyTable(out, "service time, ms - send to answer: what a closed-loop tool would report", true);
        } else {
            thin = latencyTable(out, "latency, ms - send to answer (a closed loop: response time is service time)", false);
        }
        if (thin) {
            out.append(String.format(Locale.ROOT,
                    "* fewer than %d samples lie above it: closer to the max than a stable estimate. A p99 needs%n"
                            + "  %,d samples of its type, a p99.9 %,d - run longer, or report the lower percentiles.%n",
                    THIN_TAIL, THIN_TAIL * 100, THIN_TAIL * 1000));
        }
        if (noReply() > 0) {
            out.append("no-reply requests count at the time the client gave up: a floor on their latency\n");
        }
        return out.toString();
    }

    /** @return whether any cell was marked thin */
    private boolean latencyTable(StringBuilder out, String title, boolean service) {
        out.append(title).append('\n');
        out.append(String.format(Locale.ROOT, "%-17s %9s %9s", "operation", "count", "mean"));
        for (double p : PERCENTILES) out.append(String.format(Locale.ROOT, " %9s ", label(p)));
        out.append(String.format(Locale.ROOT, " %9s%n", "max"));
        boolean anyThin = false;
        for (TxnType type : MixProfile.OPERATIONS) {
            long n = sent(type);
            if (n == 0) continue;
            double mean = service ? meanServiceMillis(type) : meanResponseMillis(type);
            out.append(String.format(Locale.ROOT, "%-17s %9d %9.2f", type.name(), n, mean));
            for (double p : PERCENTILES) {
                boolean isThin = thin(n, p);
                anyThin |= isThin;
                out.append(String.format(Locale.ROOT, " %9.2f%s", percentileMillis(type, service, p), isThin ? "*" : " "));
            }
            out.append(String.format(Locale.ROOT, " %9.2f%n", maxMillis(type, service)));
        }
        return anyThin;
    }

    /**
     * ROADMAP 7.3's pool check. A closed loop keeps every client busy by construction, so there
     * the only thing to say is what it cannot measure. An open loop says how busy the pool was,
     * how many requests had to wait for a client, and how far off the bench's own timer was.
     */
    String poolReport(double seconds, int clients, boolean paced) {
        StringBuilder out = new StringBuilder();
        double busy = meanBusyClients(seconds);
        double meanService = meanMillis(sum(t -> serviceNanos.get(t.ordinal())), sent());
        out.append(String.format(Locale.ROOT,
                "pool: %.1f sent/s x %.2f ms mean service = %.1f clients busy on average, of %d (Little's law)%n",
                sent() / seconds, meanService, busy, clients));
        if (!paced) {
            out.append("closed loop: each client sends again only when answered, and latency runs from the send,\n"
                    + "so a stall would stop the sending and go unmeasured (coordinated omission). Use --rate for latency.\n");
            return out.toString();
        }
        out.append(String.format(Locale.ROOT,
                "open loop: %d of %d requests (%.2f%%) found every client busy and waited a mean %.2f ms - counted in"
                        + " their latency;%n  the rest went out a mean %.2f ms after they were due (max %.2f ms): the"
                        + " bench's timer, not counted%n",
                late(), sent(), percent(late(), sent()), meanWaitMillis(),
                meanTimerLagMillis(), maxTimerLagMillis()));
        if (sent() > 0 && (double) late() / sent() > LATE_WARNING) {
            // Rate x p99 is the rule (ROADMAP 7.3): with the histograms in, it is the number to use.
            double p99Seconds = 0;
            for (TxnType type : MixProfile.OPERATIONS) {
                if (sent(type) > 0) p99Seconds = Math.max(p99Seconds, percentileMillis(type, false, 99) / 1000);
            }
            long suggested = Math.max(2L * clients, (long) Math.ceil(sent() / seconds * p99Seconds));
            out.append(String.format(Locale.ROOT,
                    "WARNING: over %.0f%% of requests waited for a free client. During a stall that wait is the"
                            + " cluster's, and real;%n  in a healthy run it is the pool's, and the bench is in the"
                            + " numbers. Rerun with more clients (rate x p99 latency,%n  ROADMAP 7.3): try %d. If"
                            + " more clients do not bring this down, the cluster is saturated at this rate.%n",
                    LATE_WARNING * 100, suggested));
        }
        return out.toString();
    }

    /**
     * ROADMAP 7.4's "repeat runs": goodput, and each type's p50 and p99, as the median over the
     * repeats with the lowest and highest beside it. The range is the run-to-run noise: two
     * configurations whose numbers differ by less than it have not been shown to differ.
     */
    static String repeatSummary(List<Results> runs, double seconds) {
        StringBuilder out = new StringBuilder();
        out.append(String.format(Locale.ROOT, "across %d repeats: median [lowest - highest]%n", runs.size()));
        out.append(String.format(Locale.ROOT, "%-17s %s committed tx/s%n", "goodput",
                spread(runs.stream().mapToDouble(r -> r.committed() / seconds).toArray())));
        out.append(String.format(Locale.ROOT, "%-17s %-28s %s%n", "operation", "p50 ms", "p99 ms"));
        boolean anyThin = false;
        for (TxnType type : MixProfile.OPERATIONS) {
            List<Results> sent = runs.stream().filter(r -> r.sent(type) > 0).toList();
            if (sent.isEmpty()) continue;
            boolean thin = sent.stream().anyMatch(r -> thin(r.sent(type), 99));
            anyThin |= thin;
            out.append(String.format(Locale.ROOT, "%-17s %-28s %s%n", type.name(),
                    spread(sent.stream().mapToDouble(r -> r.percentileMillis(type, false, 50)).toArray()),
                    spread(sent.stream().mapToDouble(r -> r.percentileMillis(type, false, 99)).toArray())
                            + (thin ? "*" : "")));
        }
        out.append("a difference between configurations inside these ranges is noise, not a result.\n");
        if (anyThin) {
            out.append(String.format(Locale.ROOT, "* in some repeat, fewer than %d samples lay above the p99%n", THIN_TAIL));
        }
        out.append("repeats run back to back on one cluster, each from the state the last one left"
                + " (savings keep falling, ARCHITECTURE 7.2)\n");
        return out.toString();
    }

    /** "median [lowest - highest]", in two decimals. */
    static String spread(double[] values) {
        double[] sorted = values.clone();
        Arrays.sort(sorted);
        return String.format(Locale.ROOT, "%.2f [%.2f - %.2f]", median(sorted), sorted[0], sorted[sorted.length - 1]);
    }

    /** The middle value, or the mean of the middle two. */
    static double median(double[] values) {
        double[] sorted = values.clone();
        Arrays.sort(sorted);
        int mid = sorted.length / 2;
        return sorted.length % 2 == 1 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
    }

    private AbstractHistogram histogram(TxnType type, boolean service) {
        return (service ? serviceHistograms : responseHistograms)[type.ordinal()];
    }

    private static ConcurrentHistogram[] histograms() {
        ConcurrentHistogram[] out = new ConcurrentHistogram[TYPES];
        for (int t = 0; t < TYPES; t++) out[t] = new ConcurrentHistogram(SIGNIFICANT_DIGITS);
        return out;
    }

    /** Nanoseconds to the histograms' microseconds, rounded. */
    private static long micros(long nanos) {
        return Math.max(0, (nanos + 500) / 1000);
    }

    /** "p50", "p99.9". */
    static String label(double percentile) {
        return percentile == Math.rint(percentile)
                ? "p" + (long) percentile
                : "p" + String.format(Locale.ROOT, "%s", percentile);
    }

    private static void row(StringBuilder out, String name, long sent, long committed, long contended,
                            long funds, long refused, long noReply, double seconds) {
        out.append(String.format(Locale.ROOT, "%-17s %9d %10d %10d %9d %8d %9d %12.1f %7.2f%n",
                name, sent, committed, contended, funds, refused, noReply, committed / seconds,
                percent(contended + funds + refused, sent - noReply)));
    }

    private static double meanMillis(long totalNanos, long count) {
        return count == 0 ? 0 : totalNanos / 1e6 / count;
    }

    static double percent(long part, long whole) {
        return whole == 0 ? 0 : 100.0 * part / whole;
    }

    private static long sum(ToLongFunction<TxnType> perType) {
        long total = 0;
        for (TxnType type : MixProfile.OPERATIONS) total += perType.applyAsLong(type);
        return total;
    }
}
