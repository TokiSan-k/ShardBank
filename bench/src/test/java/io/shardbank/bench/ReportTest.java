package io.shardbank.bench;

import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Outcome;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * The end-of-run report: per-type counts and means, the pool check (7.3), the percentiles and
 * the repeat summary (7.4), and 7.2's savings guard.
 */
class ReportTest {

    private static final Map<String, MixProfile> MIXES = MixProfile.load(MixProfileTest.SHIPPED);
    private static final long MS = 1_000_000L;

    @Test
    @DisplayName("counts land per type and outcome; goodput counts only COMMITTED; no reply is not an abort")
    void counts() {
        Results results = new Results();
        results.record(TxnType.SEND_PAYMENT, reply(Outcome.COMMITTED, false), true, closed(2));
        results.record(TxnType.SEND_PAYMENT, reply(Outcome.ABORTED_CONTENDED, false), false, closed(2));
        results.record(TxnType.SEND_PAYMENT, null, true, closed(2));
        results.record(TxnType.WRITE_CHECK, reply(Outcome.COMMITTED, true), false, closed(2));

        assertThat(results.sent(TxnType.SEND_PAYMENT)).isEqualTo(3);
        assertThat(results.count(TxnType.SEND_PAYMENT, Outcome.COMMITTED)).isEqualTo(1);
        assertThat(results.noReply(TxnType.SEND_PAYMENT)).isEqualTo(1);
        assertThat(results.crossShard(TxnType.SEND_PAYMENT)).isEqualTo(2);
        assertThat(results.penalties(TxnType.WRITE_CHECK)).isEqualTo(1);
        assertThat(results.committed()).isEqualTo(2);
        assertThat(results.aborted()).isEqualTo(1);

        String report = results.report(2.0);
        assertThat(report).contains("SEND_PAYMENT", "WRITE_CHECK", "goodput: 1.0 committed tx/s")
                .contains("WRITE_CHECK overdrafts (penalty charged): 1")
                .contains("two-account operations cross-shard: 66.7% (2 of 3)")
                .doesNotContain("BALANCE");
    }

    @Test
    @DisplayName("means are per type, and a late request's response time includes its wait while its service time does not")
    void meansPerType() {
        Results results = new Results();
        // A BALANCE on time at 1 ms, and one that waited 8 ms for a client, then took 1 ms.
        results.record(TxnType.BALANCE, reply(Outcome.COMMITTED, false), false, new Timing(0, 0, 0, MS));
        results.record(TxnType.BALANCE, reply(Outcome.COMMITTED, false), false, new Timing(0, 8 * MS, 8 * MS, 9 * MS));
        results.record(TxnType.SEND_PAYMENT, reply(Outcome.COMMITTED, false), true, closed(20));

        assertThat(results.meanResponseMillis(TxnType.BALANCE)).isCloseTo(5.0, within(1e-9));
        assertThat(results.meanServiceMillis(TxnType.BALANCE)).isCloseTo(1.0, within(1e-9));
        assertThat(results.meanResponseMillis(TxnType.SEND_PAYMENT)).isCloseTo(20.0, within(1e-9));
        assertThat(results.late()).isEqualTo(1);
    }

    @Test
    @DisplayName("Little's law: busy clients = total service time / window = rate x mean service time")
    void littlesLaw() {
        Results results = new Results();
        for (int i = 0; i < 1000; i++) {
            results.record(TxnType.DEPOSIT_CHECKING, reply(Outcome.COMMITTED, false), false, closed(4));
        }
        // 1000 requests in 2 s is 500/s; x 4 ms each = 2 clients busy on average.
        assertThat(results.meanBusyClients(2.0)).isCloseTo(2.0, within(1e-9));
        assertThat(results.poolReport(2.0, 16, false))
                .contains("500.0 sent/s x 4.00 ms mean service = 2.0 clients busy on average, of 16")
                .contains("closed loop", "coordinated omission");
    }

    @Test
    @DisplayName("open loop: late requests are counted and, above 1%, blamed on the pool unless more clients do not help")
    void lateWarning() {
        Results healthy = new Results();
        Results starved = new Results();
        for (int i = 0; i < 100; i++) {
            Timing onTime = new Timing(10 * MS, 0, 11 * MS, 13 * MS);
            healthy.record(TxnType.DEPOSIT_CHECKING, reply(Outcome.COMMITTED, false), false, onTime);
            Timing timing = i < 5 ? new Timing(0, 6 * MS, 6 * MS, 8 * MS) : onTime;
            starved.record(TxnType.DEPOSIT_CHECKING, reply(Outcome.COMMITTED, false), false, timing);
        }
        assertThat(healthy.poolReport(1.0, 16, true))
                .contains("0 of 100 requests (0.00%) found every client busy")
                .contains("a mean 1.00 ms after they were due (max 1.00 ms)")
                .doesNotContain("WARNING");
        assertThat(starved.poolReport(1.0, 16, true))
                .contains("5 of 100 requests (5.00%) found every client busy and waited a mean 6.00 ms")
                .contains("WARNING");
    }

    @Test
    @DisplayName("a small savings fall is reported plainly; one over 20% warns, and says why for the mix")
    void savingsGuard() {
        BalanceScan before = new BalanceScan(10, 1000, 1000);
        MixProfile uniform = MIXES.get("smallbank-uniform");
        MixProfile canonical = MIXES.get("smallbank-canonical");

        assertThat(BenchMain.savingsLine(before, new BalanceScan(10, 850, 1150), uniform))
                .isEqualTo("savings: -15.0% over the run");
        assertThat(BenchMain.savingsLine(before, new BalanceScan(10, 700, 1300), uniform))
                .contains("WARNING", "no TRANSACT_SAVINGS");
        assertThat(BenchMain.savingsLine(before, new BalanceScan(10, 700, 1300), canonical))
                .contains("WARNING", "refills it");
        assertThat(BenchMain.savingsLine(before, new BalanceScan(10, 1100, 900), canonical))
                .isEqualTo("savings: +10.0% over the run");
    }

    @Test
    @DisplayName("percentiles come from each type's own histogram, to within HdrHistogram's 0.1%")
    void percentilesPerType() {
        Results results = new Results();
        for (int i = 1; i <= 1000; i++) {
            results.record(TxnType.DEPOSIT_CHECKING, reply(Outcome.COMMITTED, false), false, closed(i));
        }
        results.record(TxnType.BALANCE, reply(Outcome.COMMITTED, false), false, closed(3));

        assertThat(results.percentileMillis(TxnType.DEPOSIT_CHECKING, false, 50)).isCloseTo(500, within(1.0));
        assertThat(results.percentileMillis(TxnType.DEPOSIT_CHECKING, false, 99)).isCloseTo(990, within(1.0));
        assertThat(results.percentileMillis(TxnType.DEPOSIT_CHECKING, false, 99.9)).isCloseTo(999, within(1.0));
        assertThat(results.maxMillis(TxnType.DEPOSIT_CHECKING, false)).isCloseTo(1000, within(1.0));
        // No blend: the slow type's tail does not reach the fast type's percentiles.
        assertThat(results.percentileMillis(TxnType.BALANCE, false, 99.9)).isCloseTo(3, within(0.01));
        assertThat(results.latencyReport(false)).contains("BALANCE", "DEPOSIT_CHECKING", "p50", "p99.9", "max");
    }

    @Test
    @DisplayName("a percentile with fewer than 10 samples above it is marked: 100 samples carry a p50, not a p99")
    void thinTailsAreMarked() {
        assertThat(Results.thin(100, 50)).isFalse();
        assertThat(Results.thin(100, 95)).isTrue();
        assertThat(Results.thin(1_000, 99)).isFalse();
        assertThat(Results.thin(9_999, 99.9)).isTrue();
        assertThat(Results.thin(10_000, 99.9)).as("100 - 99.9 is not exactly 0.1 in binary").isFalse();

        Results few = new Results();
        Results many = new Results();
        for (int i = 0; i < 100; i++) {
            few.record(TxnType.BALANCE, reply(Outcome.COMMITTED, false), false, closed(1));
        }
        for (int i = 0; i < 20_000; i++) {
            many.record(TxnType.BALANCE, reply(Outcome.COMMITTED, false), false, closed(1));
        }
        assertThat(few.latencyReport(false)).contains("*", "fewer than 10 samples lie above it");
        assertThat(many.latencyReport(false)).doesNotContain("*");
    }

    @Test
    @DisplayName("a closed loop prints one latency table, an open loop two; a late request's wait is in response time only")
    void responseAndServiceTables() {
        Results closedLoop = new Results();
        closedLoop.record(TxnType.BALANCE, reply(Outcome.COMMITTED, false), false, closed(1));
        closedLoop.record(TxnType.SEND_PAYMENT, null, true, closed(5000));
        assertThat(closedLoop.latencyReport(false))
                .contains("latency, ms", "a floor on their latency")
                // The open loop's two table titles. Not the bare phrase "service time": the
                // closed-loop header itself explains "response time is service time".
                .doesNotContain("response time, ms", "service time, ms");

        Results openLoop = new Results();
        // Due at 0, every client busy until 8 ms, answered at 9 ms.
        openLoop.record(TxnType.BALANCE, reply(Outcome.COMMITTED, false), false, new Timing(0, 8 * MS, 8 * MS, 9 * MS));
        assertThat(openLoop.percentileMillis(TxnType.BALANCE, false, 50)).isCloseTo(9.0, within(0.01));
        assertThat(openLoop.percentileMillis(TxnType.BALANCE, true, 50)).isCloseTo(1.0, within(0.01));
        assertThat(openLoop.latencyReport(true)).contains("response time, ms", "service time, ms");
    }

    @Test
    @DisplayName("repeats: the median and range of goodput and of each type's p50 and p99")
    void repeatSummary() {
        // (commits in a 1 s window, ms each): goodput 1, 2, 3 and latency 2, 1, 1.5 ms.
        List<Results> runs = List.of(run(1, 2.0), run(2, 1.0), run(3, 1.5));
        assertThat(Results.repeatSummary(runs, 1.0))
                .contains("across 3 repeats")
                .contains("2.00 [1.00 - 3.00] committed tx/s")
                .contains("1.50 [1.00 - 2.00]")
                .contains("noise");
        assertThat(Results.median(new double[]{4, 1, 3, 2})).isEqualTo(2.5);
        assertThat(Results.median(new double[]{5, 1, 3})).isEqualTo(3);
    }

    private static Results run(int commits, double millis) {
        Results results = new Results();
        for (int i = 0; i < commits; i++) {
            results.record(TxnType.DEPOSIT_CHECKING, reply(Outcome.COMMITTED, false), false,
                    Timing.unpaced(0, (long) (millis * MS)));
        }
        return results;
    }

    /** A closed-loop request that took {@code millis}. */
    private static Timing closed(long millis) {
        return Timing.unpaced(0, millis * MS);
    }

    private static ClientReply reply(Outcome outcome, boolean penaltyApplied) {
        return new ClientReply(new ClientRef(1, 1), outcome, null, null, penaltyApplied);
    }
}
