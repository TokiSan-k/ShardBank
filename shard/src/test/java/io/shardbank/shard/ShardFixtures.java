package io.shardbank.shard;

import io.shardbank.core.config.Config;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** The default system (ARCHITECTURE 4): c1 owns 1..3000, c2 3001..6000, c3 6001..9000. */
final class ShardFixtures {

    static final ClusterId C1 = new ClusterId(1);
    static final ClusterId C2 = new ClusterId(2);
    static final ClusterId C3 = new ClusterId(3);
    static final int ACCOUNTS = 9000;

    static final List<Config.RangeConfig> THREE_RANGES = List.of(
            new Config.RangeConfig(1, 3000, C1),
            new Config.RangeConfig(3001, 6000, C2),
            new Config.RangeConfig(6001, 9000, C3));

    private ShardFixtures() {}

    /** Three clusters of three nodes: n1-n3 in c1, n4-n6 in c2, n7-n9 in c3. */
    static Topology threeByThree() {
        List<Config.NodeConfig> nodes = new ArrayList<>();
        for (int i = 1; i <= 9; i++) {
            nodes.add(new Config.NodeConfig(new NodeId(i), new ClusterId((i - 1) / 3 + 1),
                    "127.0.0.1", 9000 + i, 9100 + i));
        }
        return Topology.create(new Config(
                new Config.SystemConfig(1, 3, 3, ACCOUNTS, 10, 10, 1),
                new Config.TimeoutConfig(250, 1000, 150, 5000, 2000, 500, 200),
                new Config.StorageConfig("memory", "./data", "NORMAL", 64, 500),
                new Config.ConsensusConfig(256, 32, 100),
                nodes,
                new Config.ShardMapConfig(1L, THREE_RANGES, Map.of())));
    }

    static ShardMap map(List<Config.RangeConfig> ranges, Map<Integer, ClusterId> overrides) {
        return ShardMap.create(new Config.ShardMapConfig(1L, ranges, overrides), ACCOUNTS, threeByThree());
    }

    static ShardMap defaultMap() {
        return map(THREE_RANGES, Map.of());
    }
}
