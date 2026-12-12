package io.shardbank.bench;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** ROADMAP 7.1's parameters, as BenchMain reads them. */
class BenchConfigTest {

    @Test
    @DisplayName("only --config is required; the rest default to ARCHITECTURE 20's values")
    void defaults() {
        BenchConfig cfg = BenchConfig.parse(new String[]{"--config", "c.yaml"});
        assertThat(cfg.clusterConfig()).isEqualTo(Path.of("c.yaml"));
        assertThat(cfg.mixesFile()).isEqualTo(Path.of("config/mixes.yaml"));
        assertThat(cfg.mix()).isEqualTo("smallbank-uniform");
        assertThat(cfg.selection()).isEqualTo(BenchConfig.Selection.UNIFORM);
        assertThat(cfg.zipfianTheta()).isEqualTo(0.9);
        assertThat(cfg.hotspotAccounts()).isEqualTo(100);
        assertThat(cfg.hotspotProbability()).isEqualTo(0.25);
        assertThat(cfg.remotePartnerProbability()).isEqualTo(0.5);
        assertThat(cfg.paced()).isFalse();
        assertThat(cfg.arrivals()).isEqualTo(BenchConfig.Arrivals.POISSON);
        assertThat(cfg.warmup()).isEqualTo(Duration.ofSeconds(10));
        assertThat(cfg.duration()).isEqualTo(Duration.ofSeconds(60));
        assertThat(cfg.repeats()).isEqualTo(1);
        assertThat(cfg.firstClientId()).isEqualTo(100_000);
        assertThat(cfg.allowLowBalances()).isFalse();
    }

    @Test
    @DisplayName("every option is read")
    void everyOption() {
        BenchConfig cfg = BenchConfig.parse(new String[]{"--config", "c.yaml", "--mixes", "m.yaml",
                "--mix", "cross-heavy", "--selection", "Zipfian", "--theta", "0.99", "--hotspot-accounts", "50",
                "--hotspot-probability", "0.5", "--remote", "0.1", "--max-amount", "7", "--rate", "1500",
                "--arrivals", "FIXED", "--warmup", "0", "--duration", "5", "--repeats", "3", "--clients", "64",
                "--first-client-id", "200",
                "--seed", "9", "--allow-low-balances"});
        assertThat(cfg.mix()).isEqualTo("cross-heavy");
        assertThat(cfg.selection()).isEqualTo(BenchConfig.Selection.ZIPFIAN);
        assertThat(cfg.zipfianTheta()).isEqualTo(0.99);
        assertThat(cfg.remotePartnerProbability()).isEqualTo(0.1);
        assertThat(cfg.maxAmount()).isEqualTo(7);
        assertThat(cfg.paced()).isTrue();
        assertThat(cfg.targetRate()).isEqualTo(1500);
        assertThat(cfg.arrivals()).isEqualTo(BenchConfig.Arrivals.FIXED);
        assertThat(cfg.warmup()).isZero();
        assertThat(cfg.repeats()).isEqualTo(3);
        assertThat(cfg.clients()).isEqualTo(64);
        assertThat(cfg.firstClientId()).isEqualTo(200);
        assertThat(cfg.seed()).isEqualTo(9);
        assertThat(cfg.allowLowBalances()).isTrue();
    }

    @Test
    @DisplayName("--arrivals spaces an open loop: without --rate it would label a closed loop wrongly, and is refused")
    void arrivalsNeedARate() {
        assertThatThrownBy(() -> BenchConfig.parse(new String[]{"--config", "c.yaml", "--arrivals", "fixed"}))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("needs --rate");
        assertThatThrownBy(() -> BenchConfig.parse(new String[]{"--config", "c.yaml", "--rate", "100", "--arrivals", "bursty"}))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("poisson or fixed");
    }

    @Test
    @DisplayName("household is named and sent to M8, not mistaken for a typo")
    void householdIsLater() {
        assertThatThrownBy(() -> BenchConfig.parse(new String[]{"--config", "c.yaml", "--selection", "household"}))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("8.10");
    }

    @Test
    @DisplayName("a missing --config, an unknown flag, a flag with no value or given twice: each refused by name")
    void badArguments() {
        assertThatThrownBy(() -> BenchConfig.parse(new String[]{}))
                .hasMessageContaining("--config is required");
        assertThatThrownBy(() -> BenchConfig.parse(new String[]{"--config", "c.yaml", "--sead", "1"}))
                .hasMessageContaining("unknown argument --sead");
        assertThatThrownBy(() -> BenchConfig.parse(new String[]{"--config", "c.yaml", "--seed"}))
                .hasMessageContaining("--seed needs a value");
        assertThatThrownBy(() -> BenchConfig.parse(new String[]{"--config", "a", "--config", "b"}))
                .hasMessageContaining("given twice");
        assertThatThrownBy(() -> BenchConfig.parse(new String[]{"--config", "c.yaml", "--clients", "many"}))
                .hasMessageContaining("whole number");
    }

    @Test
    @DisplayName("out-of-range values are refused before anything connects")
    void ranges() {
        assertThatThrownBy(() -> parse("--theta", "1")).hasMessageContaining("--theta");
        assertThatThrownBy(() -> parse("--remote", "1.5")).hasMessageContaining("--remote");
        assertThatThrownBy(() -> parse("--remote", "NaN")).hasMessageContaining("--remote");
        assertThatThrownBy(() -> parse("--rate", "-1")).hasMessageContaining("--rate");
        assertThatThrownBy(() -> parse("--duration", "0")).hasMessageContaining("--duration");
        assertThatThrownBy(() -> parse("--clients", "0")).hasMessageContaining("--clients");
        assertThatThrownBy(() -> parse("--repeats", "0")).hasMessageContaining("--repeats");
        assertThatThrownBy(() -> parse("--max-amount", "0")).hasMessageContaining("--max-amount");
    }

    @Test
    @DisplayName("results go under results/ with no note unless told otherwise (7.5)")
    void outAndNote() {
        BenchConfig plain = BenchConfig.parse(new String[]{"--config", "c.yaml"});
        assertThat(plain.out()).isEqualTo(Path.of("results"));
        assertThat(plain.note()).isEmpty();
        BenchConfig told = BenchConfig.parse(new String[]{"--config", "c.yaml", "--out", "runs/x",
                "--note", "  nodes -Xmx512m, IDE closed  "});
        assertThat(told.out()).isEqualTo(Path.of("runs/x"));
        assertThat(told.note()).isEqualTo("nodes -Xmx512m, IDE closed");
    }

    @Test
    @DisplayName("args(), the command a result file records, parses back to the same run - defaults spelled out")
    void argsRoundTrip() {
        BenchConfig defaults = BenchConfig.parse(new String[]{"--config", "c.yaml"});
        assertThat(defaults.args()).contains("--theta", "0.9", "--clients", "16", "--seed", "1")
                .doesNotContain("--arrivals", "--allow-low-balances", "--note");
        assertThat(BenchConfig.parse(defaults.args().toArray(String[]::new))).isEqualTo(defaults);

        BenchConfig everything = BenchConfig.parse(new String[]{"--config", "config/cluster-3x3-bench.yaml",
                "--mix", "cross-heavy", "--selection", "hotspot", "--hotspot-accounts", "50",
                "--hotspot-probability", "0.5", "--remote", "0.1", "--max-amount", "7", "--rate", "12.5",
                "--arrivals", "fixed", "--warmup", "0", "--duration", "5", "--repeats", "3", "--clients", "64",
                "--first-client-id", "200", "--seed", "9", "--allow-low-balances", "--out", "elsewhere",
                "--note", "a note, with \"quotes\""});
        assertThat(everything.args()).contains("--arrivals", "fixed", "--allow-low-balances");
        assertThat(BenchConfig.parse(everything.args().toArray(String[]::new))).isEqualTo(everything);
    }

    private static BenchConfig parse(String flag, String value) {
        return BenchConfig.parse(new String[]{"--config", "c.yaml", flag, value});
    }
}
