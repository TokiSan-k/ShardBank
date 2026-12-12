package io.shardbank.bench;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

/**
 * ROADMAP 7.1's account selection. Cluster placement is checked by the 3x3 layout's
 * arithmetic - accounts 1..3000 in c1, 3001..6000 in c2, 6001..9000 in c3 - so these tests
 * need no config.
 */
class AccountPickerTest {

    private static final int ACCOUNTS = 9000;
    private static final int DRAWS = 300_000;

    @Test
    @DisplayName("uniform: every draw in 1..n, and no account more than about twice as common as another")
    void uniformIsFlat() {
        int[] counts = draw(AccountPicker.uniform(ACCOUNTS), DRAWS, 3);
        assertThat(counts[0]).isZero();
        int[] used = Arrays.copyOfRange(counts, 1, ACCOUNTS + 1);
        assertThat(Arrays.stream(used).min().orElseThrow()).isGreaterThan(5);
        assertThat(Arrays.stream(used).max().orElseThrow()).isLessThan(80);
    }

    @Test
    @DisplayName("zipfian theta 0 is uniform")
    void zipfianZeroIsUniform() {
        int[] counts = draw(AccountPicker.zipfian(ACCOUNTS, 0, 11), DRAWS, 3);
        int[] used = Arrays.copyOfRange(counts, 1, ACCOUNTS + 1);
        assertThat(Arrays.stream(used).max().orElseThrow()).isLessThan(80);
    }

    @Test
    @DisplayName("zipfian 0.9: the favourite takes 1/zeta(n, theta) of the draws, and the top 1% over a third")
    void zipfianIsSkewed() {
        AccountPicker.Zipfian zipf = (AccountPicker.Zipfian) AccountPicker.zipfian(ACCOUNTS, 0.9, 11);
        int[] counts = draw(zipf, DRAWS, 5);
        List<Integer> top = zipf.hottest(ACCOUNTS / 100);
        assertThat((double) counts[top.get(0)] / DRAWS).isCloseTo(zipf.topShare(), within(0.005));
        long topOnePercent = top.stream().mapToLong(a -> counts[a]).sum();
        assertThat((double) topOnePercent / DRAWS).isGreaterThan(0.33);
        // Popularity follows rank: the favourite beats the tenth, which beats the hundredth's.
        assertThat(counts[top.get(0)]).isGreaterThan(counts[top.get(9)]);
        assertThat(counts[top.get(9)]).isGreaterThan(counts[zipf.hottest(100).get(99)]);
    }

    @Test
    @DisplayName("the hot accounts are spread over all three clusters, not piled into c1")
    void hotSetIsSpread() {
        for (AccountPicker picker : List.of(
                AccountPicker.zipfian(ACCOUNTS, 0.9, 3),
                AccountPicker.hotspot(ACCOUNTS, 300, 0.25, 3))) {
            int[] perCluster = new int[3];
            for (int account : picker.hottest(300)) perCluster[(account - 1) / 3000]++;
            // 100 each expected; a fair shuffle stays well inside 60..140.
            assertThat(Arrays.stream(perCluster).boxed().toList()).as(picker.describe())
                    .allSatisfy(n -> assertThat(n).isBetween(60, 140));
        }
    }

    @Test
    @DisplayName("hotspot: the hot set takes exactly its share, and only its members are hot")
    void hotspotShare() {
        AccountPicker hotspot = AccountPicker.hotspot(ACCOUNTS, 100, 0.25, 5);
        int[] counts = draw(hotspot, DRAWS, 9);
        List<Integer> hot = hotspot.hottest(1000);
        assertThat(hot).hasSize(100).doesNotHaveDuplicates();
        long hits = hot.stream().mapToLong(a -> counts[a]).sum();
        assertThat((double) hits / DRAWS).isCloseTo(0.25, within(0.005));
    }

    @Test
    @DisplayName("the same seed gives the same popularity order; another seed, another one")
    void layoutIsSeeded() {
        assertThat(AccountPicker.zipfian(ACCOUNTS, 0.9, 1).hottest(50))
                .isEqualTo(AccountPicker.zipfian(ACCOUNTS, 0.9, 1).hottest(50))
                .isNotEqualTo(AccountPicker.zipfian(ACCOUNTS, 0.9, 2).hottest(50));
    }

    @Test
    @DisplayName("theta 1 and above is refused: the method divides by 1 - theta")
    void thetaBelowOne() {
        assertThatThrownBy(() -> AccountPicker.zipfian(ACCOUNTS, 1.0, 1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountPicker.zipfian(ACCOUNTS, Double.NaN, 1)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("a hot set as large as the bank leaves nothing cold, and is refused")
    void hotSetSmallerThanTheBank() {
        assertThatThrownBy(() -> AccountPicker.hotspot(ACCOUNTS, ACCOUNTS, 0.25, 1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("tiny banks work: zipfian over one and two accounts draws only those")
    void tinyBanks() {
        SplittableRandom random = new SplittableRandom(1);
        AccountPicker one = AccountPicker.zipfian(1, 0.9, 1);
        AccountPicker two = AccountPicker.zipfian(2, 0.9, 1);
        for (int i = 0; i < 1000; i++) {
            assertThat(one.next(random)).isEqualTo(1);
            assertThat(two.next(random)).isBetween(1, 2);
        }
    }

    /** counts[account] after {@code draws} draws; index 0 is never an account. */
    private static int[] draw(AccountPicker picker, int draws, long seed) {
        int[] counts = new int[ACCOUNTS + 1];
        SplittableRandom random = new SplittableRandom(seed);
        for (int i = 0; i < draws; i++) {
            int account = picker.next(random);
            assertThat(account).isBetween(1, ACCOUNTS);
            counts[account]++;
        }
        return counts;
    }
}
