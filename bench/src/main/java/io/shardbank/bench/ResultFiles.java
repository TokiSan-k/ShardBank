package io.shardbank.bench;

import io.shardbank.core.op.TxnType;
import io.shardbank.core.types.message.Outcome;

import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.StringJoiner;
import java.util.function.Supplier;

/**
 * ROADMAP 7.5: one bench run as files, so that graphs and the README come from files and no
 * number is copied off a terminal by hand. Each run gets its own directory,
 * {@code <out>/<yyyyMMdd-HHmmss>_<mix>/}, holding:
 * <ul>
 *   <li><b>run.json</b> - everything: the command that makes the run again, the parameters,
 *       the setup and its setup line (7.7), each repeat's counts, means, percentiles and pool
 *       check, the savings guard (7.2) and the money check. scripts/plot.py reads this.</li>
 *   <li><b>ops.csv</b> - one row per repeat and operation type, with the run's parameters on
 *       every row, so the ops.csv files of a sweep concatenate into one table. Each repeat also
 *       has an ALL row with counts and goodput but NO latency: a latency over a whole mix is
 *       the blend ROADMAP 7.4 rules out.</li>
 *   <li><b>percentiles.csv</b> - each type's whole latency distribution, response and service
 *       time: the data of HdrHistogram's .hgrm files, for the percentile spectrum plot.</li>
 *   <li><b>report.txt</b> - what the console showed.</li>
 * </ul>
 *
 * <p>The files are written when the run starts, again after every repeat, and at the end, each
 * through a temporary file and a rename. So a run that dies part-way keeps the repeats it
 * finished, marked {@code incomplete} or {@code failed}: a run that broke is a result too
 * (ROADMAP 7.4's run 4 lost its first two repeats to a failed end scan).
 */
final class ResultFiles {

    /** Changes when a field changes meaning or goes away; scripts/plot.py checks it. */
    static final String FORMAT = "shardbank-bench/1";

    enum Status { INCOMPLETE, COMPLETE, FAILED }

    private record Repeat(Results results, double seconds, long unsent) {}

    private final Path dir;
    private final BenchConfig cfg;
    private final MixProfile mix;
    private final AccountPicker picker;
    private final Map<String, Object> setup;
    private final Map<String, String> setupLine;
    private final OffsetDateTime started;
    private final Supplier<String> transcript;
    private final List<Repeat> repeats = new ArrayList<>();

    private Status status = Status.INCOMPLETE;
    private String failure;
    private OffsetDateTime finished;
    private Map<String, Object> savings;
    private Map<String, Object> money;
    private boolean warnedOnce;

    /**
     * @param transcript what the console has shown so far, for report.txt
     */
    ResultFiles(Path dir, BenchConfig cfg, MixProfile mix, AccountPicker picker, Map<String, Object> setup,
                Map<String, String> setupLine, OffsetDateTime started, Supplier<String> transcript) {
        this.dir = dir;
        this.cfg = cfg;
        this.mix = mix;
        this.picker = picker;
        this.setup = setup;
        this.setupLine = setupLine;
        this.started = started.truncatedTo(ChronoUnit.SECONDS);
        this.transcript = transcript;
    }

    /**
     * Makes {@code root/<yyyyMMdd-HHmmss>_<mix>}, or with -2, -3 ... if two runs start in the
     * same second. Sorting the directory names sorts the runs by start time.
     */
    static Path newRunDir(Path root, OffsetDateTime started, String mix) throws IOException {
        Files.createDirectories(root);
        String base = started.format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss")) + "_"
                + mix.replaceAll("[^A-Za-z0-9._-]", "_");
        for (int n = 1; ; n++) {
            Path dir = root.resolve(n == 1 ? base : base + "-" + n);
            try {
                return Files.createDirectory(dir);
            } catch (FileAlreadyExistsException taken) {
                // try the next suffix
            }
        }
    }

    Path dir() {
        return dir;
    }

    void addRepeat(Results results, double seconds, long unsent) {
        repeats.add(new Repeat(results, seconds, unsent));
    }

    /** The end of a run that got as far as its second scan. */
    void finish(BalanceScan before, BalanceScan after, MoneyTally tally) {
        savings = new LinkedHashMap<>();
        savings.put("start", before.savings());
        savings.put("end", after.savings());
        if (before.savings() > 0) {
            double change = (double) (after.savings() - before.savings()) / before.savings();
            savings.put("changePercent", round(change * 100, 2));
            savings.put("warning", -change > BenchMain.SAVINGS_DROP_WARNING);
        }
        money = new LinkedHashMap<>();
        money.put("verdict", tally.verdict(before.total(), after.total()).name());
        money.put("start", before.total());
        money.put("end", after.total());
        money.put("committedFlow", tally.committedFlow());
        money.put("expectedLow", tally.expectedLow(before.total()));
        money.put("expectedHigh", tally.expectedHigh(before.total()));
        money.put("unanswered", tally.unknownRequests());
        money.put("unansweredTwoAccount", tally.unknownTwoAccount());
        status = Status.COMPLETE;
        finished = OffsetDateTime.now().truncatedTo(ChronoUnit.SECONDS);
    }

    void fail(String why) {
        status = Status.FAILED;
        failure = why;
        finished = OffsetDateTime.now().truncatedTo(ChronoUnit.SECONDS);
    }

    /**
     * Writes all four files. A failure to write is reported on {@code out} once and does not stop
     * the run: the console report still stands, and the money check still has to run.
     *
     * @return whether every file was written
     */
    boolean write(PrintStream out) {
        try {
            Files.createDirectories(dir);
            replace(dir.resolve("run.json"), json());
            replace(dir.resolve("ops.csv"), opsCsv());
            replace(dir.resolve("percentiles.csv"), percentilesCsv());
            replace(dir.resolve("report.txt"), transcript.get());
            return true;
        } catch (IOException | RuntimeException e) {
            if (!warnedOnce) {
                warnedOnce = true;
                out.println("WARNING: could not write the results to " + dir + ": " + e);
            }
            return false;
        }
    }

    /** Through a temporary file and a rename, so a reader never sees half a file. */
    private static void replace(Path file, String content) throws IOException {
        Path tmp = file.resolveSibling(file.getFileName() + ".tmp");
        Files.writeString(tmp, content, StandardCharsets.UTF_8);
        try {
            Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException notHere) {
            Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    // ---- run.json ---------------------------------------------------------------------------

    String json() {
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("format", FORMAT);
        root.put("run", dir.getFileName().toString());
        root.put("status", status.name().toLowerCase(Locale.ROOT));
        if (failure != null) root.put("failure", failure);
        // ISO_OFFSET_DATE_TIME always prints the seconds; toString() drops ":00".
        root.put("started", started.format(DateTimeFormatter.ISO_OFFSET_DATE_TIME));
        if (finished != null) root.put("finished", finished.format(DateTimeFormatter.ISO_OFFSET_DATE_TIME));
        if (!cfg.note().isEmpty()) root.put("note", cfg.note());
        root.put("command", cfg.args());
        root.put("parameters", parameters());
        root.put("setupLine", new LinkedHashMap<>(setupLine));
        root.put("setup", setup);
        List<Object> list = new ArrayList<>();
        for (int i = 0; i < repeats.size(); i++) list.add(repeat(i + 1, repeats.get(i)));
        root.put("repeats", list);
        root.put("savings", savings);
        root.put("money", money);
        return Json.write(root);
    }

    private Map<String, Object> parameters() {
        Map<String, Object> p = new LinkedHashMap<>();
        p.put("mix", mix.name());
        Map<String, Object> shares = new LinkedHashMap<>();
        for (TxnType type : MixProfile.OPERATIONS) shares.put(MixProfile.code(type), mix.weight(type));
        p.put("shares", shares);
        p.put("twoAccountPercent", mix.twoAccountPercent());
        p.put("selection", cfg.selection().name().toLowerCase(Locale.ROOT));
        // Only the knobs the chosen selection reads: a theta beside a uniform run would be a
        // parameter nobody varied, and a sweep plot could mistake it for one.
        if (cfg.selection() == BenchConfig.Selection.ZIPFIAN) p.put("theta", cfg.zipfianTheta());
        if (cfg.selection() == BenchConfig.Selection.HOTSPOT) {
            p.put("hotspotAccounts", cfg.hotspotAccounts());
            p.put("hotspotProbability", cfg.hotspotProbability());
        }
        p.put("accountPicker", picker.describe());
        p.put("remote", cfg.remotePartnerProbability());
        p.put("maxAmount", cfg.maxAmount());
        p.put("loop", cfg.paced() ? "open" : "closed");
        p.put("rate", cfg.targetRate());
        if (cfg.paced()) p.put("arrivals", cfg.arrivals().name().toLowerCase(Locale.ROOT));
        p.put("clients", cfg.clients());
        p.put("warmupSeconds", cfg.warmup().toSeconds());
        p.put("durationSeconds", cfg.duration().toSeconds());
        p.put("repeats", cfg.repeats());
        p.put("seed", cfg.seed());
        return p;
    }

    private static Map<String, Object> repeat(int number, Repeat repeat) {
        Results r = repeat.results();
        double seconds = repeat.seconds();
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("repeat", number);
        out.put("seconds", seconds);
        out.put("sent", r.sent());
        out.put("committed", r.committed());
        out.put("aborted", r.aborted());
        out.put("noReply", r.noReply());
        out.put("unsent", repeat.unsent());
        out.put("goodput", round(r.committed() / seconds, 3));
        out.put("abortPercent", round(r.abortPercent(), 4));
        out.put("twoAccountCrossShardPercent", r.twoAccountSent() == 0 ? null
                : round(Results.percent(r.twoAccountCrossShard(), r.twoAccountSent()), 4));
        long checks = r.count(TxnType.WRITE_CHECK, Outcome.COMMITTED);
        out.put("writeCheckPenaltyPercent", checks == 0 ? null
                : round(Results.percent(r.penalties(TxnType.WRITE_CHECK), checks), 4));
        Map<String, Object> pool = new LinkedHashMap<>();
        pool.put("meanBusyClients", round(r.meanBusyClients(seconds), 3));
        pool.put("late", r.late());
        pool.put("latePercent", round(Results.percent(r.late(), r.sent()), 4));
        pool.put("meanWaitMs", round(r.meanWaitMillis(), 3));
        pool.put("meanTimerLagMs", round(r.meanTimerLagMillis(), 3));
        pool.put("maxTimerLagMs", round(r.maxTimerLagMillis(), 3));
        out.put("pool", pool);
        Map<String, Object> ops = new LinkedHashMap<>();
        for (TxnType type : MixProfile.OPERATIONS) {
            if (r.sent(type) > 0) ops.put(type.name(), operation(r, type, seconds));
        }
        out.put("operations", ops);
        return out;
    }

    private static Map<String, Object> operation(Results r, TxnType type, double seconds) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("sent", r.sent(type));
        out.put("committed", r.count(type, Outcome.COMMITTED));
        out.put("contended", r.count(type, Outcome.ABORTED_CONTENDED));
        out.put("noFunds", r.count(type, Outcome.ABORTED_INSUFFICIENT_FUNDS));
        out.put("refused", r.count(type, Outcome.WRONG_SHARD) + r.count(type, Outcome.INVALID_ARGUMENT));
        out.put("noReply", r.noReply(type));
        out.put("crossShard", r.crossShard(type));
        out.put("penalties", r.penalties(type));
        out.put("committedPerSecond", round(r.count(type, Outcome.COMMITTED) / seconds, 3));
        out.put("abortPercent", round(r.abortPercent(type), 4));
        out.put("response", latency(r, type, false));
        out.put("service", latency(r, type, true));
        return out;
    }

    /**
     * Mean, percentiles and max in ms. "thin" names the percentiles with fewer than
     * {@link Results#THIN_TAIL} samples above them, which a plot should not draw as estimates.
     */
    private static Map<String, Object> latency(Results r, TxnType type, boolean service) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("meanMs", round(service ? r.meanServiceMillis(type) : r.meanResponseMillis(type), 3));
        Map<String, Object> percentiles = new LinkedHashMap<>();
        List<Object> thin = new ArrayList<>();
        for (double p : Results.PERCENTILES) {
            String key = Results.label(p).substring(1);
            percentiles.put(key, round(r.percentileMillis(type, service, p), 3));
            if (Results.thin(r.sent(type), p)) thin.add(key);
        }
        out.put("percentilesMs", percentiles);
        out.put("maxMs", round(r.maxMillis(type, service), 3));
        out.put("thin", thin);
        return out;
    }

    // ---- ops.csv ----------------------------------------------------------------------------

    static final List<String> OPS_COLUMNS = List.of("run", "repeat", "mix", "selection", "theta",
            "hotspot_accounts", "hotspot_probability", "remote", "loop", "rate", "clients", "seconds",
            "operation", "sent", "committed", "contended", "no_funds", "refused", "no_reply", "cross_shard",
            "penalties", "committed_per_s", "abort_pct",
            "resp_mean_ms", "resp_p50_ms", "resp_p95_ms", "resp_p99_ms", "resp_p99_9_ms", "resp_max_ms",
            "svc_mean_ms", "svc_p50_ms", "svc_p95_ms", "svc_p99_ms", "svc_p99_9_ms", "svc_max_ms");

    String opsCsv() {
        StringBuilder out = new StringBuilder(String.join(",", OPS_COLUMNS)).append('\n');
        boolean zipfian = cfg.selection() == BenchConfig.Selection.ZIPFIAN;
        boolean hotspot = cfg.selection() == BenchConfig.Selection.HOTSPOT;
        for (int i = 0; i < repeats.size(); i++) {
            Results r = repeats.get(i).results();
            double seconds = repeats.get(i).seconds();
            List<String> head = List.of(dir.getFileName().toString(), Integer.toString(i + 1), mix.name(),
                    cfg.selection().name().toLowerCase(Locale.ROOT),
                    zipfian ? num(cfg.zipfianTheta()) : "",
                    hotspot ? Integer.toString(cfg.hotspotAccounts()) : "",
                    hotspot ? num(cfg.hotspotProbability()) : "",
                    num(cfg.remotePartnerProbability()), cfg.paced() ? "open" : "closed",
                    num(cfg.targetRate()), Integer.toString(cfg.clients()), num(seconds));
            for (TxnType type : MixProfile.OPERATIONS) {
                if (r.sent(type) == 0) continue;
                List<String> row = new ArrayList<>(head);
                row.add(type.name());
                row.addAll(longs(r.sent(type), r.count(type, Outcome.COMMITTED),
                        r.count(type, Outcome.ABORTED_CONTENDED), r.count(type, Outcome.ABORTED_INSUFFICIENT_FUNDS),
                        r.count(type, Outcome.WRONG_SHARD) + r.count(type, Outcome.INVALID_ARGUMENT),
                        r.noReply(type), r.crossShard(type), r.penalties(type)));
                row.add(num(r.count(type, Outcome.COMMITTED) / seconds));
                row.add(num(r.abortPercent(type)));
                for (boolean service : new boolean[]{false, true}) {
                    row.add(num(service ? r.meanServiceMillis(type) : r.meanResponseMillis(type)));
                    for (double p : Results.PERCENTILES) row.add(num(r.percentileMillis(type, service, p)));
                    row.add(num(r.maxMillis(type, service)));
                }
                csvRow(out, row);
            }
            List<String> all = new ArrayList<>(head);
            all.add("ALL");
            all.addAll(longs(r.sent(), r.committed(),
                    total(r, Outcome.ABORTED_CONTENDED), total(r, Outcome.ABORTED_INSUFFICIENT_FUNDS),
                    total(r, Outcome.WRONG_SHARD) + total(r, Outcome.INVALID_ARGUMENT),
                    r.noReply(), r.twoAccountCrossShard(), r.penalties(TxnType.WRITE_CHECK)));
            all.add(num(r.committed() / seconds));
            all.add(num(r.abortPercent()));
            while (all.size() < OPS_COLUMNS.size()) all.add("");
            csvRow(out, all);
        }
        return out.toString();
    }

    // ---- percentiles.csv --------------------------------------------------------------------

    String percentilesCsv() {
        StringBuilder out = new StringBuilder("repeat,operation,kind,percentile,value_ms,count\n");
        for (int i = 0; i < repeats.size(); i++) {
            Results r = repeats.get(i).results();
            for (TxnType type : MixProfile.OPERATIONS) {
                if (r.sent(type) == 0) continue;
                for (boolean service : new boolean[]{false, true}) {
                    for (Results.Point point : r.spectrum(type, service)) {
                        csvRow(out, List.of(Integer.toString(i + 1), type.name(), service ? "service" : "response",
                                String.format(Locale.ROOT, "%.6f", point.percentile()), num(point.millis()),
                                Long.toString(point.count())));
                    }
                }
            }
        }
        return out.toString();
    }

    // ---- helpers ----------------------------------------------------------------------------

    private static long total(Results r, Outcome outcome) {
        long sum = 0;
        for (TxnType type : MixProfile.OPERATIONS) sum += r.count(type, outcome);
        return sum;
    }

    private static List<String> longs(long... values) {
        List<String> out = new ArrayList<>(values.length);
        for (long v : values) out.add(Long.toString(v));
        return out;
    }

    /** Three decimals: microseconds for a time in ms, and finer than any rate here needs. */
    private static String num(double value) {
        return String.format(Locale.ROOT, "%.3f", value);
    }

    private static double round(double value, int decimals) {
        if (!Double.isFinite(value)) return value;
        double scale = Math.pow(10, decimals);
        return Math.round(value * scale) / scale;
    }

    private static void csvRow(StringBuilder out, List<String> cells) {
        StringJoiner row = new StringJoiner(",");
        for (String cell : cells) row.add(csv(cell));
        out.append(row).append('\n');
    }

    /** Quoted only when it has to be: a comma, a quote or a line break. */
    static String csv(String cell) {
        if (cell.indexOf(',') < 0 && cell.indexOf('"') < 0 && cell.indexOf('\n') < 0 && cell.indexOf('\r') < 0) {
            return cell;
        }
        return '"' + cell.replace("\"", "\"\"") + '"';
    }

    /**
     * An OutputStream that writes to two: the console and the transcript report.txt is made
     * from. BenchMain prints through a PrintStream over this, so the file is exactly the screen.
     */
    static OutputStream tee(OutputStream console, OutputStream copy) {
        return new OutputStream() {
            @Override public void write(int b) throws IOException {
                console.write(b);
                copy.write(b);
            }

            @Override public void write(byte[] b, int off, int len) throws IOException {
                console.write(b, off, len);
                copy.write(b, off, len);
            }

            @Override public void flush() throws IOException {
                console.flush();
                copy.flush();
            }
        };
    }
}
