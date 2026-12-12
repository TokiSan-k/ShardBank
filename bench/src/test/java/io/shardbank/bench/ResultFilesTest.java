package io.shardbank.bench;

import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Outcome;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** ROADMAP 7.5: a run's files - run.json, ops.csv, percentiles.csv, report.txt. */
class ResultFilesTest {

    private static final Map<String, MixProfile> MIXES = MixProfile.load(MixProfileTest.SHIPPED);
    private static final long MS = 1_000_000L;
    private static final OffsetDateTime STARTED = OffsetDateTime.parse("2026-12-07T12:30:00-05:00");
    private static final Path DIR = Path.of("results", "20261207-123000_smallbank-uniform");

    @Test
    @DisplayName("run.json: format, status, the command, parameters, and per type both latencies with thin tails named")
    void jsonHoldsTheRun() {
        ResultFiles files = files(DIR, "--remote", "0.25", "--note", "a note");
        files.addRepeat(sample(), 2.0, 0);
        String json = files.json();

        assertThat(json).contains("\"format\": \"shardbank-bench/1\"", "\"run\": \"20261207-123000_smallbank-uniform\"",
                "\"status\": \"incomplete\"", "\"started\": \"2026-12-07T12:30:00-05:00\"", "\"note\": \"a note\"",
                "\"command\": [\"--config\", \"c.yaml\"", "\"mix\": \"smallbank-uniform\"",
                "\"BAL\": 20", "\"twoAccountPercent\": 40", "\"remote\": 0.25", "\"loop\": \"closed\"",
                "\"setupLine\": {", "\"machine\": \"a machine\"");
        // 3 SEND_PAYMENTs: one committed, one contended, one unanswered - so 50% aborted of answered.
        assertThat(json).contains("\"SEND_PAYMENT\": {", "\"contended\": 1", "\"abortPercent\": 50",
                "\"twoAccountCrossShardPercent\": 66.6667", "\"writeCheckPenaltyPercent\": 100");
        assertThat(json).contains("\"response\": {", "\"service\": {", "\"percentilesMs\": {", "\"99.9\": ");
        // 100 BALANCEs carry a p50 but not a p95; 3 SEND_PAYMENTs carry nothing.
        assertThat(json).contains("\"thin\": [\"95\", \"99\", \"99.9\"]", "\"thin\": [\"50\", \"95\", \"99\", \"99.9\"]");
        assertThat(json).contains("\"money\": null", "\"savings\": null").doesNotContain("\"finished\"");
        // Only the selection's own knobs: a uniform run has no theta to be mistaken for a sweep.
        assertThat(json).doesNotContain("\"theta\"", "\"hotspotAccounts\"", "\"arrivals\"");
    }

    @Test
    @DisplayName("a finished run: status complete, the savings guard and the money check as numbers")
    void finishedRun() {
        ResultFiles files = files(DIR);
        files.addRepeat(sample(), 2.0, 0);
        MoneyTally tally = new MoneyTally(1);
        tally.record(new DepositChecking(1, 50), new ClientReply(new ClientRef(1, 1), Outcome.COMMITTED, null, null, false));
        files.finish(new BalanceScan(10, 1000, 1000), new BalanceScan(10, 700, 1350), tally);

        assertThat(files.json()).contains("\"status\": \"complete\"", "\"finished\": ",
                "\"changePercent\": -30", "\"warning\": true",
                "\"verdict\": \"OK\"", "\"committedFlow\": 50", "\"expectedLow\": 2050", "\"expectedHigh\": 2050");
    }

    @Test
    @DisplayName("a run that fails keeps the repeats it finished, and says why")
    void failedRunKeepsItsRepeats() {
        ResultFiles files = files(DIR);
        files.addRepeat(sample(), 2.0, 0);
        files.fail("java.lang.IllegalStateException: balance scan failed");
        assertThat(files.json()).contains("\"status\": \"failed\"",
                "\"failure\": \"java.lang.IllegalStateException: balance scan failed\"",
                "\"repeat\": 1", "\"money\": null");
    }

    @Test
    @DisplayName("parameters name the knobs the selection reads: theta for zipfian, the hot set for hotspot")
    void parametersFollowTheSelection() {
        String zipfian = files(DIR, "--selection", "zipfian", "--theta", "0.7").json();
        assertThat(zipfian).contains("\"selection\": \"zipfian\"", "\"theta\": 0.7").doesNotContain("\"hotspotAccounts\"");
        String hotspot = files(DIR, "--selection", "hotspot", "--rate", "50").json();
        assertThat(hotspot).contains("\"hotspotAccounts\": 100", "\"hotspotProbability\": 0.25",
                "\"loop\": \"open\"", "\"arrivals\": \"poisson\"").doesNotContain("\"theta\"");
    }

    @Test
    @DisplayName("ops.csv: one row per repeat and type plus an ALL row with no latency; parameters on every row")
    void opsCsv() {
        ResultFiles files = files(DIR, "--remote", "0.25");
        Results first = sample();
        files.addRepeat(first, 2.0, 0);
        files.addRepeat(sample(), 2.0, 0);
        List<String> lines = files.opsCsv().lines().toList();

        assertThat(lines.getFirst()).isEqualTo(String.join(",", ResultFiles.OPS_COLUMNS));
        // BALANCE, WRITE_CHECK, SEND_PAYMENT and ALL, twice.
        assertThat(lines).hasSize(1 + 4 * 2);
        int remote = ResultFiles.OPS_COLUMNS.indexOf("remote");
        int theta = ResultFiles.OPS_COLUMNS.indexOf("theta");
        int operation = ResultFiles.OPS_COLUMNS.indexOf("operation");
        int p50 = ResultFiles.OPS_COLUMNS.indexOf("resp_p50_ms");
        for (String line : lines.subList(1, lines.size())) {
            String[] cells = line.split(",", -1);
            assertThat(cells).as(line).hasSize(ResultFiles.OPS_COLUMNS.size());
            assertThat(cells[remote]).isEqualTo("0.250");
            assertThat(cells[theta]).as("no theta on a uniform run").isEmpty();
            if (cells[operation].equals("ALL")) {
                assertThat(cells[p50]).as("no blended latency").isEmpty();
            }
        }
        String balance = lines.get(1);
        assertThat(balance).startsWith("20261207-123000_smallbank-uniform,1,smallbank-uniform,uniform,");
        assertThat(balance.split(",")[p50])
                .isEqualTo(String.format(Locale.ROOT, "%.3f", first.percentileMillis(TxnType.BALANCE, false, 50)));
        String all = lines.get(4);
        assertThat(all.split(",", -1)[operation]).isEqualTo("ALL");
        assertThat(all).contains(",104,102,1,0,0,1,");
    }

    @Test
    @DisplayName("an open loop's late request: its wait is in the response columns and not in the service ones")
    void responseAndServiceKeptApart() {
        ResultFiles files = files(DIR, "--rate", "10");
        Results r = new Results();
        // Due at 0, every client busy until 8 ms, answered at 9 ms: response 9 ms, service 1 ms.
        r.record(TxnType.BALANCE, reply(Outcome.COMMITTED, false), false, new Timing(0, 8 * MS, 8 * MS, 9 * MS));
        files.addRepeat(r, 1.0, 0);

        String[] row = files.opsCsv().lines().toList().get(1).split(",", -1);
        assertThat(row[ResultFiles.OPS_COLUMNS.indexOf("resp_mean_ms")]).isEqualTo("9.000");
        assertThat(row[ResultFiles.OPS_COLUMNS.indexOf("svc_mean_ms")]).isEqualTo("1.000");
        String json = files.json();
        assertThat(json.indexOf("\"meanMs\": 9")).isPositive().isLessThan(json.indexOf("\"service\": {"));
        assertThat(json.indexOf("\"meanMs\": 1")).isGreaterThan(json.indexOf("\"service\": {"));
        assertThat(json).contains("\"late\": 1", "\"meanWaitMs\": 8");
    }

    @Test
    @DisplayName("percentiles.csv: each type's whole distribution, both kinds, climbing to 100% and every sample")
    void percentilesCsv() {
        ResultFiles files = files(DIR);
        files.addRepeat(sample(), 2.0, 0);
        List<String[]> rows = files.percentilesCsv().lines().skip(1).map(l -> l.split(",")).toList();

        assertThat(rows.stream().map(r -> r[1] + "/" + r[2]).distinct()).containsExactlyInAnyOrder(
                "BALANCE/response", "BALANCE/service", "WRITE_CHECK/response", "WRITE_CHECK/service",
                "SEND_PAYMENT/response", "SEND_PAYMENT/service");
        List<String[]> balance = rows.stream().filter(r -> r[1].equals("BALANCE") && r[2].equals("response")).toList();
        assertThat(balance.size()).isGreaterThan(10);
        double lastPercentile = -1;
        double lastValue = -1;
        for (String[] r : balance) {
            double percentile = Double.parseDouble(r[3]);
            double value = Double.parseDouble(r[4]);
            assertThat(percentile).isGreaterThanOrEqualTo(lastPercentile);
            assertThat(value).isGreaterThanOrEqualTo(lastValue);
            lastPercentile = percentile;
            lastValue = value;
        }
        assertThat(lastPercentile).isEqualTo(100.0);
        assertThat(balance.getLast()[5]).isEqualTo("100");
        assertThat(lastValue).isCloseTo(100.0, org.assertj.core.api.Assertions.within(0.1));
    }

    @Test
    @DisplayName("write: four whole files, no temporaries left; a second run in the same second gets -2")
    void writesFiles(@TempDir Path root) throws Exception {
        Path dir = ResultFiles.newRunDir(root, STARTED, "smallbank-uniform");
        assertThat(dir.getFileName().toString()).isEqualTo("20261207-123000_smallbank-uniform");
        assertThat(ResultFiles.newRunDir(root, STARTED, "smallbank-uniform").getFileName().toString())
                .isEqualTo("20261207-123000_smallbank-uniform-2");
        assertThat(ResultFiles.newRunDir(root, STARTED, "a/b c").getFileName().toString())
                .isEqualTo("20261207-123000_a_b_c");

        ResultFiles files = files(dir);
        files.addRepeat(sample(), 2.0, 0);
        PrintStream quiet = new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8);
        assertThat(files.write(quiet)).isTrue();
        files.fail("stopped");
        assertThat(files.write(quiet)).isTrue();

        try (Stream<Path> listed = Files.list(dir)) {
            assertThat(listed.map(p -> p.getFileName().toString()))
                    .containsExactlyInAnyOrder("run.json", "ops.csv", "percentiles.csv", "report.txt");
        }
        assertThat(Files.readString(dir.resolve("run.json"))).isEqualTo(files.json()).contains("\"status\": \"failed\"");
        assertThat(Files.readString(dir.resolve("report.txt"))).isEqualTo("the console said this\n");
    }

    @Test
    @DisplayName("a result directory that cannot be written warns once and does not stop the run")
    void unwritableWarnsOnce(@TempDir Path root) throws Exception {
        Path blocker = Files.writeString(root.resolve("a-file"), "x");
        ResultFiles files = files(blocker.resolve("run"));
        ByteArrayOutputStream said = new ByteArrayOutputStream();
        PrintStream out = new PrintStream(said, true, StandardCharsets.UTF_8);
        assertThat(files.write(out)).isFalse();
        assertThat(files.write(out)).isFalse();
        String text = said.toString(StandardCharsets.UTF_8);
        assertThat(text).contains("WARNING: could not write the results");
        assertThat(text.indexOf("WARNING")).isEqualTo(text.lastIndexOf("WARNING"));
    }

    @Test
    @DisplayName("csv cells are quoted only when they hold a comma, a quote or a line break")
    void csvQuoting() {
        assertThat(ResultFiles.csv("plain")).isEqualTo("plain");
        assertThat(ResultFiles.csv("a,b")).isEqualTo("\"a,b\"");
        assertThat(ResultFiles.csv("say \"hi\"")).isEqualTo("\"say \"\"hi\"\"\"");
    }

    @Test
    @DisplayName("the tee gives report.txt exactly what the console got")
    void tee() {
        ByteArrayOutputStream console = new ByteArrayOutputStream();
        ByteArrayOutputStream copy = new ByteArrayOutputStream();
        PrintStream out = new PrintStream(ResultFiles.tee(console, copy), true, StandardCharsets.UTF_8);
        out.println("savings: -30.0% über the run");
        out.printf(Locale.ROOT, "%d%n", 7);
        assertThat(copy.toByteArray()).isEqualTo(console.toByteArray());
        assertThat(copy.toString(StandardCharsets.UTF_8)).contains("über");
    }

    // ---- fixtures -----------------------------------------------------------------------------

    /**
     * 100 BALANCEs of 1..100 ms; a WRITE_CHECK that overdrew; three SEND_PAYMENTs - committed
     * cross-shard, contended, and unanswered cross-shard.
     */
    private static Results sample() {
        Results r = new Results();
        for (int i = 1; i <= 100; i++) r.record(TxnType.BALANCE, reply(Outcome.COMMITTED, false), false, closed(i));
        r.record(TxnType.WRITE_CHECK, reply(Outcome.COMMITTED, true), false, closed(3));
        r.record(TxnType.SEND_PAYMENT, reply(Outcome.COMMITTED, false), true, closed(20));
        r.record(TxnType.SEND_PAYMENT, reply(Outcome.ABORTED_CONTENDED, false), false, closed(5));
        r.record(TxnType.SEND_PAYMENT, null, true, closed(5000));
        return r;
    }

    private static ResultFiles files(Path dir, String... extra) {
        List<String> args = new ArrayList<>(List.of("--config", "c.yaml"));
        args.addAll(Arrays.asList(extra));
        BenchConfig cfg = BenchConfig.parse(args.toArray(String[]::new));
        AccountPicker picker = switch (cfg.selection()) {
            case UNIFORM -> AccountPicker.uniform(9000);
            case ZIPFIAN -> AccountPicker.zipfian(9000, cfg.zipfianTheta(), 1);
            case HOTSPOT -> AccountPicker.hotspot(9000, cfg.hotspotAccounts(), cfg.hotspotProbability(), 1);
        };
        Map<String, String> line = new LinkedHashMap<>();
        line.put("machine", "a machine");
        line.put("mix", "smallbank-uniform");
        Map<String, Object> setup = new LinkedHashMap<>();
        setup.put("benchJvm", "a JVM");
        return new ResultFiles(dir, cfg, MIXES.get(cfg.mix()), picker, setup, line, STARTED,
                () -> "the console said this\n");
    }

    private static Timing closed(long millis) {
        return Timing.unpaced(0, millis * MS);
    }

    private static ClientReply reply(Outcome outcome, boolean penaltyApplied) {
        return new ClientReply(new ClientRef(1, 1), outcome, null, null, penaltyApplied);
    }
}
