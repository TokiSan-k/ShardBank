package io.shardbank.bench;

import io.shardbank.core.config.Config;
import io.shardbank.core.config.ConfigLoader;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** The setup a result records and every graph prints under it (ROADMAP 7.5, 7.7). */
class SetupTest {

    private static final Path BENCH_CONFIG = Path.of("..", "config", "cluster-3x3-bench.yaml");
    private static final Config CONFIG = ConfigLoader.load(BENCH_CONFIG);
    private static final Map<String, MixProfile> MIXES = MixProfile.load(MixProfileTest.SHIPPED);
    private static final Setup.Machine LAPTOP = new Setup.Machine("Windows 11 10.0", "amd64",
            "Intel(R) Core(TM) i5-9300H CPU @ 2.40GHz", 8, 7.8);

    @Test
    @DisplayName("the shipped bench cluster: 9 nodes on loopback with the bench, sqlite NORMAL, every part labelled")
    void lineOfTheShippedCluster() {
        Map<String, String> line = line("--config", "c.yaml");
        assertThat(line).containsExactly(
                Map.entry("machine", "Intel Core i5-9300H CPU @ 2.40GHz, 8 threads, 7.8 GB, Windows 11 10.0"),
                Map.entry("nodes", "9 nodes and the bench on this machine, loopback, no injected delay"),
                Map.entry("storage", "sqlite, synchronous NORMAL"),
                Map.entry("mix", "smallbank-uniform (BAL 20 DEP 20 WC 20 SP 20 AMG 20 TS 0)"),
                Map.entry("accounts", "uniform"),
                Map.entry("partner", "remote partner 0.50"),
                Map.entry("load", "closed loop, 16 clients"),
                Map.entry("window", "warmup 10 s, measured 60 s"));
        assertThat(Setup.joined(line)).startsWith("Intel Core i5-9300H").contains(" | sqlite, synchronous NORMAL | ");
    }

    @Test
    @DisplayName("an open loop names its rate and arrivals; repeats, a note, and a mix with no partners each show")
    void lineFollowsTheRun() {
        Map<String, String> line = line("--config", "c.yaml", "--rate", "12.5", "--arrivals", "fixed",
                "--repeats", "3", "--note", "nodes -Xmx512m", "--mix", "single-shard-only");
        assertThat(line.get("load")).isEqualTo("open loop 12.5 ops/s fixed, 16 clients");
        assertThat(line.get("window")).isEqualTo("warmup 10 s, measured 60 s x 3");
        assertThat(line.get("note")).isEqualTo("nodes -Xmx512m");
        assertThat(line.get("partner")).isEqualTo("no two-account operations");
        assertThat(line("--config", "c.yaml", "--rate", "100").get("load")).isEqualTo("open loop 100 ops/s poisson, 16 clients");
    }

    @Test
    @DisplayName("describe: the bench machine, its JVM, and the cluster's shape, storage, 2PC order and timeouts")
    void describe() {
        String json = Json.write(Setup.describe(CONFIG, BENCH_CONFIG, LAPTOP));
        assertThat(json).contains("\"benchMachine\": {", "\"logicalCpus\": 8", "\"memoryGb\": 7.8", "\"benchJvm\": ",
                "\"configFile\": \"../config/cluster-3x3-bench.yaml\"", "\"nodesByHost\": {",
                "\"127.0.0.1\": 9", "\"network\": \"loopback: every node on the bench's machine, no injected delay\"",
                "\"engine\": \"sqlite\"", "\"synchronous\": \"NORMAL\"", "\"twoPcPrepareOrder\": \"parallel\"",
                "\"leaderSuspicionMs\": 1000", "\"initialSavings\": 100000", "\"enableTransactSavings\": true");
    }

    @Test
    @DisplayName("loopback is every node on 127.x, localhost or ::1; one real host makes it not")
    void loopback() {
        for (String host : List.of("127.0.0.1", "127.0.0.2", "localhost", "LOCALHOST", "::1", "[::1]")) {
            assertThat(Setup.isLoopback(host)).as(host).isTrue();
        }
        for (String host : List.of("10.0.0.5", "vm-1.internal", "128.0.0.1")) {
            assertThat(Setup.isLoopback(host)).as(host).isFalse();
        }
        assertThat(Setup.loopback(Map.of("127.0.0.1", 6, "10.0.0.5", 3))).isFalse();
        assertThat(Setup.network(Map.of("10.0.0.4", 3, "10.0.0.5", 3, "10.0.0.6", 3))).isEqualTo("3 hosts");
    }

    @Test
    @DisplayName("probing this machine never fails a run: at worst the CPU is 'unknown'")
    void probe() {
        Setup.Machine here = Setup.Machine.probe();
        assertThat(here.cpu()).isNotBlank();
        assertThat(here.logicalCpus()).isPositive();
        assertThat(here.describe()).contains("threads");
    }

    private static Map<String, String> line(String... args) {
        BenchConfig cfg = BenchConfig.parse(new ArrayList<>(Arrays.asList(args)).toArray(String[]::new));
        return Setup.line(CONFIG, LAPTOP, cfg, MIXES.get(cfg.mix()), AccountPicker.uniform(9000));
    }
}
