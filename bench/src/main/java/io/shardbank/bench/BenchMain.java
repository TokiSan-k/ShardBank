package io.shardbank.bench;

import io.shardbank.client.ShardBankClient;
import io.shardbank.core.config.Config;
import io.shardbank.core.config.ConfigLoader;
import io.shardbank.core.exception.ConfigException;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.shard.ShardMap;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.StringJoiner;
import java.util.TreeMap;

/**
 * The SmallBank load generator (ROADMAP M7, ARCHITECTURE 5 "bench/"). A client of the cluster
 * like the driver, never part of it: it decides what to send and how hard, and
 * {@link ShardBankClient} decides where.
 *
 * <pre>
 *   .\scripts\run-cluster.ps1 reset -Config config\cluster-3x3-bench.yaml
 *   .\scripts\run-cluster.ps1 start -Config config\cluster-3x3-bench.yaml
 *   java -jar bench/target/bench.jar --config config/cluster-3x3-bench.yaml
 *        --mix smallbank-canonical --selection zipfian --theta 0.9 --remote 0.5
 * </pre>
 *
 * In order: every check that needs only files, before connecting; a scan of every balance,
 * with the checks that need the cluster; the run; a second scan; the report. A run the bench
 * can tell is not what it claims to measure is refused before it starts, not footnoted after.
 * A run that starts is written to its own directory under --out ({@link ResultFiles}, ROADMAP
 * 7.5), and scripts/plot.py draws from there.
 *
 * <p>Exit status: 0 for a run whose money check did not fail; 1 if it FAILED, a bench thread
 * died, or the cluster could not be read; 2 for bad arguments or a refused setup.
 */
public final class BenchMain {

    /**
     * Below this mean per account, savings or checking looks like the demo profile (10), not
     * the bench one (100000): within seconds the abort rate would be the workload running dry,
     * not contention (ARCHITECTURE 4). Ten times the default largest amount.
     */
    static final long LOW_BALANCE = 1_000;
    /** ROADMAP 7.2's guard: warn when savings fell by more than this share over the run. */
    static final double SAVINGS_DROP_WARNING = 0.20;
    /** For the header: how many of the most popular accounts to place by cluster. */
    private static final int HOT_SET_SHOWN = 100;
    /** How long the cold start may take before the bench decides the cluster is not there. */
    static final Duration CONNECT_PATIENCE = Duration.ofSeconds(60);

    private BenchMain() {}

    public static void main(String[] args) throws InterruptedException {
        PrintStream out = new PrintStream(System.out, true, StandardCharsets.UTF_8);
        BenchConfig cfg;
        try {
            cfg = BenchConfig.parse(args);
        } catch (IllegalArgumentException bad) {
            System.err.println(bad.getMessage());
            System.err.print(BenchConfig.USAGE);
            System.exit(2);
            return;
        }
        int status;
        try {
            status = run(cfg, out);
        } catch (IllegalArgumentException | ConfigException refused) {
            System.err.println("refused: " + refused.getMessage());
            status = 2;
        } catch (RuntimeException failed) {
            // A cluster that is down fails the first scan here, before anything is measured.
            System.err.println("bench failed: " + failed.getMessage());
            status = 1;
        }
        out.flush();
        // gRPC's threads must not keep a finished bench alive.
        System.exit(status);
    }

    static int run(BenchConfig cfg, PrintStream console) throws InterruptedException {
        // Everything printed from here on is also kept for the run's report.txt (ROADMAP 7.5).
        ByteArrayOutputStream transcript = new ByteArrayOutputStream();
        PrintStream out = new PrintStream(ResultFiles.tee(console, transcript), true, StandardCharsets.UTF_8);

        // ---- 1. everything the files alone can refuse -------------------------------------
        try {
            Files.createDirectories(cfg.out());
        } catch (IOException e) {
            throw new IllegalArgumentException("cannot make the results directory " + cfg.out() + ": " + e, e);
        }
        Config config = ConfigLoader.load(cfg.clusterConfig());
        Config.SystemConfig sys = config.systemConfig();
        Map<String, MixProfile> mixes = MixProfile.load(cfg.mixesFile());
        MixProfile mix = mixes.get(cfg.mix());
        if (mix == null) {
            throw new IllegalArgumentException("no mix " + cfg.mix() + " in " + cfg.mixesFile()
                    + " - it has " + String.join(", ", mixes.keySet()));
        }
        if (mix.sends(TxnType.TRANSACT_SAVINGS) && !sys.enableTransactSavings()) {
            throw new IllegalArgumentException(cfg.mix() + " sends TRANSACT_SAVINGS, which " + cfg.clusterConfig()
                    + " turns off (system.enableTransactSavings): every one would come back"
                    + " INVALID_ARGUMENT. Use config/cluster-3x3-bench.yaml, or a mix with TS 0.");
        }
        if (!cfg.allowLowBalances() && (sys.initialSavings() < LOW_BALANCE || sys.initialChecking() < LOW_BALANCE)) {
            throw new IllegalArgumentException(cfg.clusterConfig() + " seeds savings " + sys.initialSavings()
                    + " and checking " + sys.initialChecking() + ": the demo profile. A benchmark on it"
                    + " measures accounts running dry, not the system (ARCHITECTURE 4). Use"
                    + " config/cluster-3x3-bench.yaml, or --allow-low-balances to run anyway.");
        }
        Topology topology = Topology.create(config);
        ShardMap map = ShardMap.create(config, topology);
        AccountPicker picker = switch (cfg.selection()) {
            case UNIFORM -> AccountPicker.uniform(map.accounts());
            case ZIPFIAN -> AccountPicker.zipfian(map.accounts(), cfg.zipfianTheta(), layoutSeed(cfg.seed()));
            case HOTSPOT -> AccountPicker.hotspot(map.accounts(), cfg.hotspotAccounts(),
                    cfg.hotspotProbability(), layoutSeed(cfg.seed()));
        };
        Workload workload = new Workload(mix, picker, map, cfg.remotePartnerProbability(), cfg.maxAmount(), cfg.seed());
        Setup.Machine machine = Setup.Machine.probe();
        Map<String, String> setupLine = Setup.line(config, machine, cfg, mix, picker);

        out.println("bench: " + cfg.describe(mix, picker));
        out.println("setup: " + Setup.joined(setupLine));
        out.println("cluster: " + cfg.clusterConfig() + ", " + map.accounts() + " accounts, "
                + "seeded " + sys.initialSavings() + "/" + sys.initialChecking());
        List<Integer> hot = picker.hottest(HOT_SET_SHOWN);
        if (!hot.isEmpty()) {
            out.println("hottest " + hot.size() + " accounts by cluster: " + byCluster(hot, map));
        }

        // ---- 2. connect, and check what the cluster actually holds -----------------------
        List<ShardBankClient> clients = new ArrayList<>();
        try {
            for (int i = 0; i < cfg.clients(); i++) {
                clients.add(new ShardBankClient(config, cfg.firstClientId() + i));
            }
            List<Integer> onePerCluster = new ArrayList<>();
            for (ClusterId cluster : topology.clusters()) {
                List<Integer> owned = map.accountsOf(cluster);
                if (!owned.isEmpty()) onePerCluster.add(owned.getFirst());
            }
            long connectMillis;
            try {
                connectMillis = BalanceScan.connect(clients, onePerCluster, CONNECT_PATIENCE);
            } catch (IllegalStateException unreachable) {
                // When the cold start never gets an answer, the cluster is almost always down
                // or still electing, and the client's "no reply" does not say so.
                throw new IllegalStateException(unreachable.getMessage() + System.lineSeparator()
                        + "  Is the cluster up, with a leader in every cluster? Check with:" + System.lineSeparator()
                        + "  .\\scripts\\run-cluster.ps1 status -Config " + cfg.clusterConfig(), unreachable);
            }
            out.println("connected " + clients.size() + " clients in " + connectMillis
                    + " ms (the JVM's cold start: not measured)");
            BalanceScan before = BalanceScan.read(clients, map.accounts());
            out.printf(Locale.ROOT, "start: savings %d, checking %d, total %d%n",
                    before.savings(), before.checking(), before.total());
            if (!cfg.allowLowBalances()
                    && (before.meanSavings() < LOW_BALANCE || before.meanChecking() < LOW_BALANCE)) {
                throw new IllegalArgumentException(String.format(Locale.ROOT,
                        "the cluster holds a mean of %.0f savings and %.0f checking per account, though %s"
                                + " seeds %d/%d. Nodes seed only an empty database: its data dir is left"
                                + " from an earlier run. Reset it (run-cluster.ps1 reset), or pass"
                                + " --allow-low-balances.",
                        before.meanSavings(), before.meanChecking(), cfg.clusterConfig(),
                        sys.initialSavings(), sys.initialChecking()));
            }
            long seededSavings = (long) sys.initialSavings() * map.accounts();
            long seededChecking = (long) sys.initialChecking() * map.accounts();
            if (before.savings() != seededSavings || before.checking() != seededChecking) {
                out.println("WARNING: not a fresh start - the balances are an earlier run's, not the seeded "
                        + seededSavings + "/" + seededChecking + ". Results depend on that run;"
                        + " reset the data dir before runs you mean to compare.");
            }

            // ---- 3. the run: each repeat reported, and written, as it ends -------------------
            // From here on the run is a result, whatever happens to it: the files are written
            // now, after every repeat, and at the end or the failure.
            OffsetDateTime started = OffsetDateTime.now();
            ResultFiles files;
            try {
                files = new ResultFiles(ResultFiles.newRunDir(cfg.out(), started, cfg.mix()), cfg, mix, picker,
                        Setup.describe(config, cfg.clusterConfig(), machine), setupLine, started,
                        () -> transcript.toString(StandardCharsets.UTF_8));
            } catch (IOException e) {
                throw new IllegalStateException("cannot make a result directory under " + cfg.out() + ": " + e, e);
            }
            out.println("results: " + files.dir() + " (written after each repeat)");
            files.write(out);
            try {
                MoneyTally tally = new MoneyTally(sys.penalty());
                double seconds = cfg.duration().toNanos() / 1e9;
                List<Results> runs = new ArrayList<>();
                long firstOp = 0;
                for (int repeat = 0; repeat < cfg.repeats(); repeat++) {
                    if (cfg.repeats() > 1) {
                        out.printf(Locale.ROOT, "%n==== repeat %d of %d ====%n", repeat + 1, cfg.repeats());
                    }
                    Runner runner = new Runner(cfg, workload, clients, tally, firstOp, repeat);
                    Results results;
                    try {
                        results = runner.run(out);
                    } catch (IllegalStateException crashed) {
                        out.println("RUN FAILED: " + crashed.getMessage());
                        files.fail("RUN FAILED: " + crashed.getMessage());
                        files.write(out);
                        return 1;
                    }
                    firstOp += runner.opsUsed();
                    runs.add(results);
                    report(out, results, runner, cfg, seconds);
                    files.addRepeat(results, seconds, runner.unsent());
                    files.write(out);
                }
                if (runs.size() > 1) {
                    out.println();
                    out.print(Results.repeatSummary(runs, seconds));
                }

                // ---- 4. the second scan, and the money check over every repeat -----------------
                if (tally.anyUnknown()) {
                    // An unanswered request may still be in a log. Give it the time a node gives a
                    // request before the scan, so fewer of them are caught half-applied.
                    long settle = config.timeoutConfig().clientRequestMs();
                    out.println();
                    out.println("waiting " + settle + " ms for unanswered requests to settle");
                    Thread.sleep(settle);
                }
                BalanceScan after = BalanceScan.read(clients, map.accounts());
                int status = 0;
                out.println();
                out.printf(Locale.ROOT, "end:   savings %d, checking %d, total %d%n",
                        after.savings(), after.checking(), after.total());
                out.println(savingsLine(before, after, mix));
                out.println(tally.report(before.total(), after.total()));
                if (tally.verdict(before.total(), after.total()) == MoneyTally.Verdict.FAILED) {
                    status = 1;
                }
                out.println("results: " + files.dir());
                files.finish(before, after, tally);
                files.write(out);
                return status;
            } catch (RuntimeException | InterruptedException e) {
                // A failed end scan (run 4) must not take the measured repeats with it.
                files.fail(e.toString());
                files.write(out);
                throw e;
            }
        } finally {
            clients.forEach(ShardBankClient::close);
        }
    }

    /** One repeat's report: outcomes, latency (7.4), then the pool check (7.3). */
    private static void report(PrintStream out, Results results, Runner runner, BenchConfig cfg, double seconds) {
        out.println();
        out.print(results.report(seconds));
        out.println();
        out.print(results.latencyReport(cfg.paced()));
        out.println();
        out.print(results.poolReport(seconds, cfg.clients(), cfg.paced()));
        long unsent = runner.unsent();
        if (unsent > 0) {
            out.println("WARNING: " + unsent + " operations due before the end were never sent: the pool"
                    + " fell over " + Runner.OVERRUN_LIMIT_SECONDS + " s behind. The cluster cannot carry"
                    + " this rate, or the pool is far too small for it.");
        }
    }

    /**
     * ROADMAP 7.2's guard. AMALGAMATE zeroes S(N1) and only TRANSACT_SAVINGS adds to savings,
     * so savings falls toward a level set by the mix - near zero without TS (ARCHITECTURE 7.2).
     * A large fall means the measured window was still on the way there: the workload was
     * not stationary, and the WRITE_CHECK penalty rate in particular depends on run length.
     */
    static String savingsLine(BalanceScan before, BalanceScan after, MixProfile mix) {
        if (before.savings() <= 0) {
            return "savings: none at the start - nothing to drain";
        }
        double change = (double) (after.savings() - before.savings()) / before.savings();
        double drop = -change;
        String line = String.format(Locale.ROOT, "savings: %+.1f%% over the run", change * 100);
        if (drop <= SAVINGS_DROP_WARNING) {
            return line;
        }
        String why = mix.sends(TxnType.TRANSACT_SAVINGS)
                ? "AMALGAMATE zeroes savings faster than TRANSACT_SAVINGS refills it at this mix"
                : "this mix has no TRANSACT_SAVINGS, the only operation that adds to savings";
        return line + String.format(Locale.ROOT, "%nWARNING: savings fell by over %.0f%%: %s, so the"
                + " workload changed as the run went on (ARCHITECTURE 7.2). Compare only runs of the"
                + " same mix, start state and length.", SAVINGS_DROP_WARNING * 100, why);
    }

    /** The hot set's placement, "c1 34, c2 33, c3 33": the check that skew did not become locality. */
    static String byCluster(List<Integer> accounts, ShardMap map) {
        Map<ClusterId, Integer> counts = new TreeMap<>();
        for (int account : accounts) counts.merge(map.owner(account), 1, Integer::sum);
        StringJoiner out = new StringJoiner(", ");
        counts.forEach((cluster, n) -> out.add(cluster + " " + n));
        return out.toString();
    }

    /** The popularity order's seed: from the run's seed, but not equal to it, so it is not operation 0's. */
    static long layoutSeed(long seed) {
        return Workload.mix64(seed ^ 0x5eed_1a40_07L);
    }
}
