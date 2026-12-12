package io.shardbank.shard;

import io.shardbank.core.config.Config;
import io.shardbank.core.types.id.ClusterId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static io.shardbank.shard.ShardFixtures.C1;
import static io.shardbank.shard.ShardFixtures.C2;
import static io.shardbank.shard.ShardFixtures.C3;
import static io.shardbank.shard.ShardFixtures.THREE_RANGES;
import static io.shardbank.shard.ShardFixtures.defaultMap;
import static io.shardbank.shard.ShardFixtures.map;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** ROADMAP 3.1: who owns each account, and which maps are refused before a node starts. */
class ShardMapTest {

    @Test
    @DisplayName("every range boundary belongs to the range it closes or opens")
    void boundaries() {
        ShardMap map = defaultMap();

        assertThat(map.owner(1)).isEqualTo(C1);
        assertThat(map.owner(3000)).isEqualTo(C1);
        assertThat(map.owner(3001)).isEqualTo(C2);
        assertThat(map.owner(6000)).isEqualTo(C2);
        assertThat(map.owner(6001)).isEqualTo(C3);
        assertThat(map.owner(9000)).isEqualTo(C3);
    }

    @Test
    @DisplayName("an override beats the range it contradicts, and only for its own account")
    void overrideWins() {
        ShardMap map = map(THREE_RANGES, Map.of(47, C3));

        assertThat(map.owner(47)).isEqualTo(C3);
        assertThat(map.owner(46)).isEqualTo(C1);
        assertThat(map.owner(48)).isEqualTo(C1);
    }

    @Test
    @DisplayName("ranges listed out of order in the config still work")
    void rangeOrderInConfigDoesNotMatter() {
        ShardMap map = map(List.of(THREE_RANGES.get(2), THREE_RANGES.get(0), THREE_RANGES.get(1)), Map.of());

        assertThat(map.owner(3000)).isEqualTo(C1);
        assertThat(map.owner(3001)).isEqualTo(C2);
    }

    @Test
    @DisplayName("an account outside 1..accounts exists nowhere, and has no owner to ask for")
    void outsideTheAccountSpace() {
        ShardMap map = defaultMap();

        assertThat(map.contains(0)).isFalse();
        assertThat(map.contains(9001)).isFalse();
        assertThat(map.contains(1)).isTrue();
        assertThat(map.contains(9000)).isTrue();
        assertThatThrownBy(() -> map.owner(9001)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("withOwners returns a new map and leaves the old one as it was")
    void withOwnersIsCopyOnWrite() {
        ShardMap before = defaultMap();

        ShardMap after = before.withOwners(Map.of(47, C2));

        assertThat(after.owner(47)).isEqualTo(C2);
        assertThat(before.owner(47)).as("a map someone is routing with must not change underneath them")
                .isEqualTo(C1);
        assertThat(after.epoch()).as("a few corrected accounts are not the whole newer map")
                .isEqualTo(before.epoch());
    }

    @Test
    @DisplayName("an account moved back to its range's owner drops its override")
    void movingBackClearsTheOverride() {
        ShardMap moved = map(THREE_RANGES, Map.of(47, C3));

        ShardMap back = moved.withOwners(Map.of(47, C1));

        assertThat(back.owner(47)).isEqualTo(C1);
        assertThat(back.toString()).contains("overrides=0");
    }

    @Test
    @DisplayName("accountsOf lists exactly a cluster's accounts, overrides included and excluded")
    void accountsOfFollowsOverrides() {
        ShardMap map = map(THREE_RANGES, Map.of(47, C3, 7000, C1));

        assertThat(map.accountsOf(C1)).hasSize(3000).contains(1, 3000, 7000).doesNotContain(47);
        assertThat(map.accountsOf(C3)).hasSize(3000).contains(47).doesNotContain(7000);
        assertThat(map.accountsOf(C1)).isSorted();

        int total = map.accountsOf(C1).size() + map.accountsOf(C2).size() + map.accountsOf(C3).size();
        assertThat(total).as("every account in exactly one cluster (I8)").isEqualTo(ShardFixtures.ACCOUNTS);
    }

    // ---- maps that must never load --------------------------------------------

    @Test
    @DisplayName("refused: a gap between ranges leaves accounts with no owner")
    void gap() {
        List<Config.RangeConfig> ranges = List.of(
                new Config.RangeConfig(1, 3000, C1),
                new Config.RangeConfig(3002, 9000, C2));

        assertThatThrownBy(() -> map(ranges, Map.of()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("3001..3001 have no owner");
    }

    @Test
    @DisplayName("refused: overlapping ranges give one account two owners")
    void overlap() {
        List<Config.RangeConfig> ranges = List.of(
                new Config.RangeConfig(1, 3000, C1),
                new Config.RangeConfig(3000, 9000, C2));

        assertThatThrownBy(() -> map(ranges, Map.of()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("overlaps");
    }

    @Test
    @DisplayName("refused: ranges that do not start at account 1")
    void doesNotStartAtOne() {
        List<Config.RangeConfig> ranges = List.of(new Config.RangeConfig(2, 9000, C1));

        assertThatThrownBy(() -> map(ranges, Map.of()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("1..1 have no owner");
    }

    @Test
    @DisplayName("refused: ranges that stop short of, or run past, the last account")
    void wrongEnd() {
        List<Config.RangeConfig> shortOf = List.of(new Config.RangeConfig(1, 8999, C1));
        List<Config.RangeConfig> past = List.of(new Config.RangeConfig(1, 9001, C1));

        assertThatThrownBy(() -> map(shortOf, Map.of())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> map(past, Map.of())).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("refused: a range whose lo is above its hi")
    void emptyRange() {
        List<Config.RangeConfig> ranges = List.of(
                new Config.RangeConfig(1, 3000, C1),
                new Config.RangeConfig(3001, 3000, C2),
                new Config.RangeConfig(3001, 9000, C3));

        assertThatThrownBy(() -> map(ranges, Map.of()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("is empty");
    }

    @Test
    @DisplayName("refused: a cluster the topology does not have, in a range or an override")
    void unknownCluster() {
        ClusterId c4 = new ClusterId(4);
        List<Config.RangeConfig> ranges = List.of(
                new Config.RangeConfig(1, 3000, C1),
                new Config.RangeConfig(3001, 9000, c4));

        assertThatThrownBy(() -> map(ranges, Map.of()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("c4");
        assertThatThrownBy(() -> map(THREE_RANGES, Map.of(47, c4)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("c4");
    }

    @Test
    @DisplayName("refused: an override for an account that does not exist")
    void overrideOutsideTheAccountSpace() {
        assertThatThrownBy(() -> map(THREE_RANGES, Map.of(9001, C1)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("9001");
    }

    @Test
    @DisplayName("refused: no ranges, or an epoch below 1")
    void noRangesOrBadEpoch() {
        assertThatThrownBy(() -> map(List.of(), Map.of())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ShardMap.create(new Config.ShardMapConfig(0L, THREE_RANGES, Map.of()),
                ShardFixtures.ACCOUNTS, ShardFixtures.threeByThree()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("epoch");
    }
}
