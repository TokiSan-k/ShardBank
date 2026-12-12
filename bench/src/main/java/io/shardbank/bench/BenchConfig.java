package io.shardbank.bench;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * One run's parameters (ROADMAP 7.1, ARCHITECTURE 20): what to send, how hard, for how long.
 * Everything a result has to name so that someone else can produce it again.
 *
 * @param clusterConfig            the cluster's own YAML: the bench reads the shard map, the
 *                                 balances and enableTransactSavings from the same file the
 *                                 nodes were started with
 * @param mixesFile                config/mixes.yaml
 * @param mix                      a profile name in mixesFile
 * @param remotePartnerProbability P(a two-account operation's partner is in another cluster):
 *                                 the knob graph 1 sweeps (ARCHITECTURE 16)
 * @param maxAmount                amounts are drawn from 1..maxAmount
 * @param targetRate               operations per second on a schedule decided in advance (an
 *                                 open loop, ROADMAP 7.3); 0 sends each client's next request as
 *                                 soon as its last one is answered (a closed loop)
 * @param arrivals                 how a paced run spaces its operations; ignored unpaced
 * @param warmup                   run, but not counted: the time to fill caches, warm the JIT
 *                                 and reach a steady state
 * @param duration                 the measured window, after the warmup
 * @param repeats                  warmup + duration this many times, back to back, each one
 *                                 reported, then the median and range across them (ROADMAP 7.4)
 * @param clients                  ShardBankClients, each one request in flight (Little's law:
 *                                 in flight = rate x latency, ROADMAP 7.3)
 * @param firstClientId            clients use ids firstClientId.. - far from the driver's 1, as
 *                                 a node keeps one exactly-once session per id
 * @param allowLowBalances         run on balances that look like the demo profile anyway
 * @param out                      where each run's result directory is made (ROADMAP 7.5)
 * @param note                     free text kept with the result and printed in its setup
 *                                 line: what the bench cannot see for itself, such as the
 *                                 nodes' JVM flags or a cloud VM's type (ROADMAP 7.7)
 */
public record BenchConfig(Path clusterConfig, Path mixesFile, String mix,
                          Selection selection, double zipfianTheta,
                          int hotspotAccounts, double hotspotProbability,
                          double remotePartnerProbability, long maxAmount,
                          double targetRate, Arrivals arrivals, Duration warmup, Duration duration,
                          int repeats, int clients, int firstClientId, long seed, boolean allowLowBalances,
                          Path out, String note) {

    /**
     * ARCHITECTURE 20 also lists household, the affinity workload. It exists for the
     * resharding experiment and arrives with it (ROADMAP 8.10).
     */
    public enum Selection { UNIFORM, ZIPFIAN, HOTSPOT }

    /** How a paced run spaces its operations: see {@link Schedule}. */
    public enum Arrivals { POISSON, FIXED }

    public static final String USAGE = """
            usage: java -jar bench/target/bench.jar --config <cluster.yaml> [options]

              --config <path>              the cluster's config (required); the same file the nodes run
              --mixes <path>               mix profiles                    [config/mixes.yaml]
              --mix <name>                 profile from --mixes            [smallbank-uniform]
              --selection <s>              uniform | zipfian | hotspot     [uniform]
              --theta <t>                  zipfian skew, 0 <= t < 1        [0.9]
              --hotspot-accounts <n>       size of the hot set             [100]
              --hotspot-probability <p>    share of accesses it takes      [0.25]
              --remote <p>                 P(partner in another cluster)   [0.5]
              --max-amount <v>             amounts are 1..v                [100]
              --rate <ops/s>               open loop; 0 = closed loop      [0]
              --arrivals <a>               poisson | fixed, with --rate    [poisson]
              --warmup <s>                 seconds run but not counted     [10]
              --duration <s>               seconds measured after warmup   [60]
              --repeats <n>                warmup + duration, n times      [1]
              --clients <n>                ShardBankClients in parallel    [16]
              --first-client-id <id>       client ids start here           [100000]
              --seed <n>                   same seed, same operations      [1]
              --allow-low-balances         run on demo-sized balances anyway
              --out <dir>                  each run writes a directory here [results]
              --note <text>                kept with the result, e.g. "nodes -Xmx512m, IDE closed"
            """;

    private static final Set<String> VALUED = Set.of("--config", "--mixes", "--mix", "--selection",
            "--theta", "--hotspot-accounts", "--hotspot-probability", "--remote", "--max-amount",
            "--rate", "--arrivals", "--warmup", "--duration", "--repeats", "--clients", "--first-client-id",
            "--seed", "--out", "--note");

    public BenchConfig {
        Objects.requireNonNull(clusterConfig, "clusterConfig");
        Objects.requireNonNull(mixesFile, "mixesFile");
        Objects.requireNonNull(mix, "mix");
        Objects.requireNonNull(selection, "selection");
        Objects.requireNonNull(arrivals, "arrivals");
        Objects.requireNonNull(warmup, "warmup");
        Objects.requireNonNull(duration, "duration");
        // Written as !(in range) so that NaN, which every comparison rejects, is refused too.
        if (!(zipfianTheta >= 0 && zipfianTheta < 1)) {
            throw new IllegalArgumentException("--theta must be in [0, 1), got " + zipfianTheta);
        }
        if (hotspotAccounts < 1) throw new IllegalArgumentException("--hotspot-accounts must be at least 1");
        if (!(hotspotProbability >= 0 && hotspotProbability <= 1)) {
            throw new IllegalArgumentException("--hotspot-probability must be in [0, 1], got " + hotspotProbability);
        }
        if (!(remotePartnerProbability >= 0 && remotePartnerProbability <= 1)) {
            throw new IllegalArgumentException("--remote must be in [0, 1], got " + remotePartnerProbability);
        }
        if (maxAmount < 1) throw new IllegalArgumentException("--max-amount must be at least 1");
        if (!(targetRate >= 0 && targetRate < Double.POSITIVE_INFINITY)) {
            throw new IllegalArgumentException("--rate must be 0 or positive, got " + targetRate);
        }
        if (warmup.isNegative()) throw new IllegalArgumentException("--warmup cannot be negative");
        if (duration.isZero() || duration.isNegative()) throw new IllegalArgumentException("--duration must be positive");
        if (repeats < 1) throw new IllegalArgumentException("--repeats must be at least 1");
        if (clients < 1) throw new IllegalArgumentException("--clients must be at least 1");
        if (firstClientId < 1 || firstClientId > Integer.MAX_VALUE - clients) {
            throw new IllegalArgumentException("--first-client-id must be at least 1, with room for "
                    + clients + " ids from it");
        }
        Objects.requireNonNull(out, "out");
        Objects.requireNonNull(note, "note");
    }

    /**
     * This run as a command line, every option spelled out, defaults included: what a result
     * file records so the run can be made again even after a default changes. parse(args())
     * gives back an equal BenchConfig.
     */
    public List<String> args() {
        List<String> a = new ArrayList<>(List.of(
                "--config", slashes(clusterConfig), "--mixes", slashes(mixesFile), "--mix", mix,
                "--selection", selection.name().toLowerCase(Locale.ROOT),
                "--theta", Double.toString(zipfianTheta),
                "--hotspot-accounts", Integer.toString(hotspotAccounts),
                "--hotspot-probability", Double.toString(hotspotProbability),
                "--remote", Double.toString(remotePartnerProbability),
                "--max-amount", Long.toString(maxAmount),
                "--rate", Double.toString(targetRate)));
        // parse refuses --arrivals on a closed loop: it would label a run as what it is not.
        if (paced()) a.addAll(List.of("--arrivals", arrivals.name().toLowerCase(Locale.ROOT)));
        a.addAll(List.of(
                "--warmup", Long.toString(warmup.toSeconds()),
                "--duration", Long.toString(duration.toSeconds()),
                "--repeats", Integer.toString(repeats),
                "--clients", Integer.toString(clients),
                "--first-client-id", Integer.toString(firstClientId),
                "--seed", Long.toString(seed)));
        if (allowLowBalances) a.add("--allow-low-balances");
        a.addAll(List.of("--out", slashes(out)));
        if (!note.isEmpty()) a.addAll(List.of("--note", note));
        return a;
    }

    private static String slashes(Path path) {
        return path.toString().replace('\\', '/');
    }

    public boolean paced() {
        return targetRate > 0;
    }

    /** The parameters, on one line: the header of every report, and later of every result file (7.5). */
    public String describe(MixProfile profile, AccountPicker picker) {
        return String.format(Locale.ROOT,
                "mix %s (%s) | %s | remote partner %.2f | amounts 1..%d | %s | %d clients"
                        + " | warmup %d s, measured %d s%s | seed %d",
                mix, profile.shares(), picker.describe(), remotePartnerProbability, maxAmount,
                paced() ? String.format(Locale.ROOT, "open loop %.0f ops/s %s", targetRate,
                        arrivals.name().toLowerCase(Locale.ROOT)) : "closed loop",
                clients, warmup.toSeconds(), duration.toSeconds(),
                repeats > 1 ? ", " + repeats + " repeats" : "", seed);
    }

    /**
     * @throws IllegalArgumentException naming the argument at fault
     */
    public static BenchConfig parse(String[] args) {
        Map<String, String> values = new HashMap<>();
        boolean allowLow = false;
        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            if (arg.equals("--allow-low-balances")) {
                allowLow = true;
            } else if (VALUED.contains(arg)) {
                if (i + 1 >= args.length) throw new IllegalArgumentException(arg + " needs a value");
                if (values.put(arg, args[++i]) != null) throw new IllegalArgumentException(arg + " given twice");
            } else {
                throw new IllegalArgumentException("unknown argument " + arg);
            }
        }
        if (!values.containsKey("--config")) throw new IllegalArgumentException("--config is required");
        double rate = number(values, "--rate", 0);
        if (values.containsKey("--arrivals") && !(rate > 0)) {
            // A header saying "poisson" over a closed-loop run would be a run that is not what it says.
            throw new IllegalArgumentException("--arrivals spaces a paced run: it needs --rate above 0");
        }
        return new BenchConfig(
                Path.of(values.get("--config")),
                Path.of(values.getOrDefault("--mixes", "config/mixes.yaml")),
                values.getOrDefault("--mix", "smallbank-uniform"),
                selection(values.getOrDefault("--selection", "uniform")),
                number(values, "--theta", 0.9),
                whole(values, "--hotspot-accounts", 100),
                number(values, "--hotspot-probability", 0.25),
                number(values, "--remote", 0.5),
                whole(values, "--max-amount", 100),
                rate,
                arrivals(values.getOrDefault("--arrivals", "poisson")),
                Duration.ofSeconds(whole(values, "--warmup", 10)),
                Duration.ofSeconds(whole(values, "--duration", 60)),
                whole(values, "--repeats", 1),
                whole(values, "--clients", 16),
                whole(values, "--first-client-id", 100_000),
                whole(values, "--seed", 1),
                allowLow,
                Path.of(values.getOrDefault("--out", "results")),
                values.getOrDefault("--note", "").strip());
    }

    private static Selection selection(String raw) {
        return switch (raw.toLowerCase(Locale.ROOT)) {
            case "uniform" -> Selection.UNIFORM;
            case "zipfian" -> Selection.ZIPFIAN;
            case "hotspot" -> Selection.HOTSPOT;
            case "household" -> throw new IllegalArgumentException(
                    "--selection household is the resharding workload and arrives with it (ROADMAP 8.10)");
            default -> throw new IllegalArgumentException(
                    "--selection must be uniform, zipfian or hotspot, got " + raw);
        };
    }

    private static Arrivals arrivals(String raw) {
        return switch (raw.toLowerCase(Locale.ROOT)) {
            case "poisson" -> Arrivals.POISSON;
            case "fixed" -> Arrivals.FIXED;
            default -> throw new IllegalArgumentException("--arrivals must be poisson or fixed, got " + raw);
        };
    }

    private static double number(Map<String, String> values, String key, double fallback) {
        String raw = values.get(key);
        if (raw == null) return fallback;
        try {
            return Double.parseDouble(raw);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(key + " must be a number, got " + raw);
        }
    }

    private static int whole(Map<String, String> values, String key, int fallback) {
        String raw = values.get(key);
        if (raw == null) return fallback;
        try {
            return Integer.parseInt(raw);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(key + " must be a whole number, got " + raw);
        }
    }
}
