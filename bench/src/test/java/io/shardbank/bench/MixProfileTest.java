package io.shardbank.bench;

import io.shardbank.core.op.TxnType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.EnumMap;
import java.util.Map;
import java.util.SplittableRandom;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

/** ROADMAP 7.1: config/mixes.yaml and the draw it drives. Surefire runs in bench/, hence the {@code ..}. */
class MixProfileTest {

    static final Path SHIPPED = Path.of("..", "config", "mixes.yaml");

    @Test
    @DisplayName("the shipped file holds ARCHITECTURE 20's five profiles, share for share")
    void shippedMatchesTheTable() {
        Map<String, MixProfile> mixes = MixProfile.load(SHIPPED);
        assertThat(mixes.keySet()).containsExactly("smallbank-uniform", "smallbank-canonical",
                "read-heavy", "cross-heavy", "single-shard-only");
        assertThat(mixes.get("smallbank-uniform").shares()).isEqualTo("BAL 20 DEP 20 WC 20 SP 20 AMG 20 TS 0");
        assertThat(mixes.get("smallbank-canonical").shares()).isEqualTo("BAL 15 DEP 15 WC 15 SP 25 AMG 15 TS 15");
        assertThat(mixes.get("read-heavy").shares()).isEqualTo("BAL 60 DEP 10 WC 10 SP 10 AMG 10 TS 0");
        assertThat(mixes.get("cross-heavy").shares()).isEqualTo("BAL 5 DEP 10 WC 10 SP 45 AMG 30 TS 0");
        assertThat(mixes.get("single-shard-only").shares()).isEqualTo("BAL 20 DEP 40 WC 40 SP 0 AMG 0 TS 0");
    }

    @Test
    @DisplayName("the control group can never produce a 2PC: no two-account operation at all")
    void controlHasNoTwoAccountOperation() {
        MixProfile control = MixProfile.load(SHIPPED).get("single-shard-only");
        assertThat(control.twoAccountPercent()).isZero();
        SplittableRandom random = new SplittableRandom(7);
        for (int i = 0; i < 10_000; i++) {
            assertThat(control.pick(random).arity()).isEqualTo(1);
        }
    }

    @Test
    @DisplayName("over 200k draws each operation's frequency is its share, within half a point")
    void drawsFollowTheShares() {
        MixProfile canonical = MixProfile.load(SHIPPED).get("smallbank-canonical");
        Map<TxnType, Integer> seen = new EnumMap<>(TxnType.class);
        SplittableRandom random = new SplittableRandom(42);
        int draws = 200_000;
        for (int i = 0; i < draws; i++) seen.merge(canonical.pick(random), 1, Integer::sum);
        for (TxnType type : MixProfile.OPERATIONS) {
            assertThat(100.0 * seen.getOrDefault(type, 0) / draws)
                    .as(type.name()).isCloseTo(canonical.weight(type), within(0.5));
        }
    }

    @Test
    @DisplayName("a zero share is never drawn")
    void zeroIsNever() {
        MixProfile uniform = MixProfile.load(SHIPPED).get("smallbank-uniform");
        SplittableRandom random = new SplittableRandom(1);
        for (int i = 0; i < 50_000; i++) {
            assertThat(uniform.pick(random)).isNotEqualTo(TxnType.TRANSACT_SAVINGS);
        }
    }

    @Test
    @DisplayName("shares that do not sum to 100 are refused, with the sum")
    void sumIsChecked() {
        assertThatThrownBy(() -> MixProfile.parse("m: {BAL: 20, DEP: 20, WC: 20, SP: 20, AMG: 19, TS: 0}", "test"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("sum to 99");
    }

    @Test
    @DisplayName("every operation needs a share, 0 included: a missing TS is refused by name")
    void missingIsRefused() {
        assertThatThrownBy(() -> MixProfile.parse("m: {BAL: 20, DEP: 20, WC: 20, SP: 20, AMG: 20}", "test"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("TS");
    }

    @Test
    @DisplayName("an unknown operation or a fractional share is refused rather than guessed at")
    void badEntriesAreRefused() {
        assertThatThrownBy(() -> MixProfile.parse("m: {BAL: 20, DEP: 20, WC: 20, SP: 20, AMG: 20, TS: 0, XX: 0}", "test"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("unknown operation XX");
        assertThatThrownBy(() -> MixProfile.parse("m: {BAL: 20.5, DEP: 19.5, WC: 20, SP: 20, AMG: 20, TS: 0}", "test"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("whole percent");
    }
}
