package io.shardbank.core.config;

import io.shardbank.core.exception.ConfigException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * ROADMAP 7.2's switch, system.enableTransactSavings: read from the shipped 1x5 config with
 * that one line changed. Surefire runs in the module directory, hence the {@code ..}.
 */
class ConfigLoaderTest {

    private static final Path SHIPPED = Path.of("..", "config", "cluster-1x5.yaml");
    private static final String OFF = "enableTransactSavings: false";

    @TempDir Path dir;

    @Test
    @DisplayName("the shipped config runs the five requested operations: TRANSACT_SAVINGS off")
    void shippedIsOff() {
        assertThat(ConfigLoader.load(SHIPPED).systemConfig().enableTransactSavings()).isFalse();
    }

    @Test
    @DisplayName("enableTransactSavings: true turns it on")
    void trueIsOn() throws IOException {
        assertThat(load(OFF, "enableTransactSavings: true").systemConfig().enableTransactSavings()).isTrue();
    }

    @Test
    @DisplayName("the key is required: a config that never mentions the sixth operation is refused, by name")
    void missingIsRefused() {
        assertThatThrownBy(() -> load(OFF, "")).isInstanceOf(ConfigException.class)
                .hasMessageContaining("enableTransactSavings");
    }

    @Test
    @DisplayName("a quoted \"true\" is a string, not a switch, and is refused rather than guessed at")
    void stringIsRefused() {
        assertThatThrownBy(() -> load(OFF, "enableTransactSavings: \"true\"")).isInstanceOf(ConfigException.class)
                .hasMessageContaining("must be true or false");
    }

    private Config load(String line, String replacement) throws IOException {
        String shipped = Files.readString(SHIPPED);
        assertThat(shipped).contains(line);
        Path copy = dir.resolve("cluster.yaml");
        Files.writeString(copy, shipped.replace(line, replacement));
        return ConfigLoader.load(copy);
    }
}
