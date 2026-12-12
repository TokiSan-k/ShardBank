package io.shardbank.bench;

import io.shardbank.core.config.Config;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.StringJoiner;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

/**
 * What a result was measured on (ROADMAP 7.5 and 7.7: "every result file records its setup,
 * and every graph prints it under the plot"). Only what the bench can see for itself: the
 * machine it runs on, its own JVM, and the cluster's config file. The rest - the nodes' JVM
 * flags, what else the machine was running, a cloud VM's type - goes in --note.
 *
 * <p>{@link #line} is the setup line, as labelled parts. scripts/plot.py prints the parts that
 * all the plotted runs share under a graph, and names the ones that differ: across a sweep, a
 * part that changes besides the swept one is the confound ARCHITECTURE 16 warns about.
 */
final class Setup {

    private Setup() {}

    /** The machine the bench runs on. With every node on loopback, the nodes' machine too. */
    record Machine(String os, String arch, String cpu, int logicalCpus, double memoryGb) {

        static Machine probe() {
            return new Machine(System.getProperty("os.name", "?") + " " + System.getProperty("os.version", ""),
                    System.getProperty("os.arch", "?"), cpuModel(),
                    Runtime.getRuntime().availableProcessors(), totalMemoryGb());
        }

        Map<String, Object> toMap() {
            Map<String, Object> out = new LinkedHashMap<>();
            out.put("os", os);
            out.put("arch", arch);
            out.put("cpu", cpu);
            out.put("logicalCpus", logicalCpus);
            out.put("memoryGb", memoryGb);
            return out;
        }

        /** "Intel Core i5-9300H CPU @ 2.40GHz, 8 threads, 7.8 GB, Windows 11 10.0". */
        String describe() {
            String brief = cpu.replace("(R)", "").replace("(TM)", "").replaceAll("\\s+", " ").trim();
            return String.format(Locale.ROOT, "%s, %d threads, %.1f GB, %s", brief, logicalCpus, memoryGb, os.trim());
        }
    }

    static Map<String, Object> describe(Config config, Path configFile, Machine machine) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("benchMachine", machine.toMap());
        out.put("benchJvm", System.getProperty("java.vm.name", "?") + " " + System.getProperty("java.runtime.version", "?"));
        out.put("cluster", cluster(config, configFile));
        return out;
    }

    private static Map<String, Object> cluster(Config config, Path configFile) {
        Config.SystemConfig sys = config.systemConfig();
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("configFile", configFile.toString().replace('\\', '/'));
        out.put("clusters", sys.clusters());
        out.put("nodesPerCluster", sys.nodesPerCluster());
        out.put("f", sys.f());
        out.put("accounts", sys.accounts());
        out.put("initialSavings", sys.initialSavings());
        out.put("initialChecking", sys.initialChecking());
        out.put("penalty", sys.penalty());
        out.put("enableTransactSavings", sys.enableTransactSavings());
        Map<String, Integer> hosts = nodesByHost(config);
        out.put("nodesByHost", hosts);
        out.put("network", network(hosts));
        Map<String, Object> storage = new LinkedHashMap<>();
        storage.put("engine", config.storageConfig().engine());
        storage.put("synchronous", config.storageConfig().synchronous());
        out.put("storage", storage);
        Map<String, Object> consensus = new LinkedHashMap<>();
        consensus.put("twoPcPrepareOrder", config.consensusConfig().twoPcPrepareOrder().name().toLowerCase(Locale.ROOT));
        consensus.put("maxInFlightAccepts", config.consensusConfig().maxInFlightAccepts());
        consensus.put("batchMaxRequests", config.consensusConfig().batchMaxRequests());
        out.put("consensus", consensus);
        Config.TimeoutConfig t = config.timeoutConfig();
        Map<String, Object> timeouts = new LinkedHashMap<>();
        timeouts.put("heartbeatMs", t.heartbeatMs());
        timeouts.put("leaderSuspicionMs", t.leaderSuspicionMs());
        timeouts.put("prepareBackoffMs", t.prepareBackoffMs());
        timeouts.put("leaseDurationMs", t.leaseDurationMs());
        timeouts.put("clientRequestMs", t.clientRequestMs());
        timeouts.put("twoPcPrepareMs", t.twoPCPrepareMs());
        out.put("timeouts", timeouts);
        return out;
    }

    /**
     * The setup line, part by part, in the order it is printed. Every part is a plain string so
     * the plot script compares runs by equality alone.
     */
    static Map<String, String> line(Config config, Machine machine, BenchConfig cfg, MixProfile mix,
                                    AccountPicker picker) {
        Map<String, String> out = new LinkedHashMap<>();
        out.put("machine", machine.describe());
        Map<String, Integer> hosts = nodesByHost(config);
        int nodes = config.nodeConfigs().size();
        out.put("nodes", loopback(hosts)
                ? nodes + " nodes and the bench on this machine, loopback, no injected delay"
                : nodes + " nodes on " + hosts.size() + " hosts");
        String engine = config.storageConfig().engine();
        out.put("storage", "sqlite".equalsIgnoreCase(engine)
                ? "sqlite, synchronous " + config.storageConfig().synchronous()
                : engine);
        out.put("mix", mix.name() + " (" + mix.shares() + ")");
        out.put("accounts", picker.describe());
        out.put("partner", mix.twoAccountPercent() == 0
                ? "no two-account operations"
                : String.format(Locale.ROOT, "remote partner %.2f", cfg.remotePartnerProbability()));
        out.put("load", cfg.paced()
                ? String.format(Locale.ROOT, "open loop %s ops/s %s, %d clients", plain(cfg.targetRate()),
                        cfg.arrivals().name().toLowerCase(Locale.ROOT), cfg.clients())
                : "closed loop, " + cfg.clients() + " clients");
        out.put("window", "warmup " + cfg.warmup().toSeconds() + " s, measured " + cfg.duration().toSeconds() + " s"
                + (cfg.repeats() > 1 ? " x " + cfg.repeats() : ""));
        if (!cfg.note().isBlank()) out.put("note", cfg.note());
        return out;
    }

    static String joined(Map<String, String> line) {
        StringJoiner out = new StringJoiner(" | ");
        line.values().forEach(out::add);
        return out.toString();
    }

    static Map<String, Integer> nodesByHost(Config config) {
        Map<String, Integer> hosts = new TreeMap<>();
        for (Config.NodeConfig node : config.nodeConfigs()) hosts.merge(node.host(), 1, Integer::sum);
        return hosts;
    }

    /**
     * ROADMAP 7.7's point: on loopback a hop costs microseconds, which makes 2PC look cheap.
     * Until 7.7 adds an injected delay, "no injected delay" is simply true.
     */
    static String network(Map<String, Integer> hosts) {
        return loopback(hosts)
                ? "loopback: every node on the bench's machine, no injected delay"
                : hosts.size() + " hosts";
    }

    static boolean loopback(Map<String, Integer> hosts) {
        return !hosts.isEmpty() && hosts.keySet().stream().allMatch(Setup::isLoopback);
    }

    static boolean isLoopback(String host) {
        String h = host.toLowerCase(Locale.ROOT);
        return h.equals("localhost") || h.startsWith("127.") || h.equals("::1") || h.equals("[::1]");
    }

    /** 1000 -> "1000", 12.5 -> "12.5". */
    private static String plain(double value) {
        return value == Math.rint(value) ? Long.toString((long) value) : Double.toString(value);
    }

    private static double totalMemoryGb() {
        try {
            var os = (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
            // In GiB, as Windows and free -h count it: 8 GB of RAM shows as 7.8, not 8.4.
            return Math.round(os.getTotalMemorySize() / (1024.0 * 1024 * 1024) * 10) / 10.0;
        } catch (RuntimeException | LinkageError notHotSpot) {
            return 0;
        }
    }

    /**
     * The CPU's marketing name, which no Java API gives: /proc/cpuinfo on Linux, the registry on
     * Windows, sysctl on a Mac. "unknown" if none answers within a few seconds.
     */
    static String cpuModel() {
        try {
            Path cpuinfo = Path.of("/proc/cpuinfo");
            if (Files.isReadable(cpuinfo)) {
                for (String line : Files.readAllLines(cpuinfo)) {
                    if (line.startsWith("model name")) return line.substring(line.indexOf(':') + 1).trim();
                }
            }
            String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
            if (os.startsWith("windows")) {
                String reg = run("reg", "query", "HKLM\\HARDWARE\\DESCRIPTION\\System\\CentralProcessor\\0",
                        "/v", "ProcessorNameString");
                for (String line : reg.split("\\R")) {
                    int at = line.indexOf("REG_SZ");
                    if (line.contains("ProcessorNameString") && at >= 0) return line.substring(at + 6).trim();
                }
            } else if (os.contains("mac")) {
                String brand = run("sysctl", "-n", "machdep.cpu.brand_string").trim();
                if (!brand.isEmpty()) return brand;
            }
        } catch (IOException | RuntimeException ignored) {
            // A setup field, not a reason to stop a run.
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return "unknown";
    }

    private static String run(String... command) throws IOException, InterruptedException {
        Process p = new ProcessBuilder(command).redirectErrorStream(true).start();
        if (!p.waitFor(5, TimeUnit.SECONDS)) {
            p.destroyForcibly();
            return "";
        }
        return new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    }
}
