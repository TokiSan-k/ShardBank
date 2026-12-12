package io.shardbank.replica;

import io.shardbank.core.config.Config;
import io.shardbank.core.config.ConfigLoader;
import io.shardbank.core.topology.NodeAddress;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.shard.ShardMap;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The config files we ship must load. Without this, {@code config/cluster-1x5.yaml} drifts
 * out of sync with {@code ConfigLoader} silently and the first person to notice is whoever
 * runs {@code run-cluster.sh} - which is exactly the M0 exit criterion.
 *
 * <p>Surefire runs with the module directory as the working directory, hence the {@code ..}.
 * The files live at the repo root because {@code run-cluster.sh} and the driver reference
 * them by the same path the ROADMAP writes, {@code config/cluster-1x5.yaml}.
 */
class ShippedConfigTest {

    private static final Path CLUSTER_1X5 = Path.of("..", "config", "cluster-1x5.yaml");
    private static final Path CLUSTER_3X3 = Path.of("..", "config", "cluster-3x3.yaml");

    @Test void theOneByFiveConfigExists() {
        assertThat(Files.exists(CLUSTER_1X5))
                .as("M0 exit criterion names config/cluster-1x5.yaml by path")
                .isTrue();
    }

    @Test void theOneByFiveConfigLoadsAndBuildsATopology() {
        Config config = ConfigLoader.load(CLUSTER_1X5);

        assertThat(config.systemConfig().f()).isEqualTo(2);
        assertThat(config.systemConfig().clusters()).isEqualTo(1);
        assertThat(config.systemConfig().nodesPerCluster()).isEqualTo(5);
        assertThat(config.nodeConfigs()).hasSize(5);

        Topology topology = Topology.create(config);
        ClusterId c1 = new ClusterId(1);
        assertThat(topology.clusters()).containsExactly(c1);
        assertThat(topology.nodesIn(c1)).hasSize(5);
        assertThat(topology.quorumSize(c1)).isEqualTo(3);
        assertThat(topology.f(c1)).isEqualTo(2);
    }

    @Test void everyNodeHasADistinctDataPortAndAdminPort() {
        Topology topology = Topology.create(ConfigLoader.load(CLUSTER_1X5));
        Set<Integer> seen = new HashSet<>();

        for (NodeId node : topology.nodesIn(new ClusterId(1))) {
            NodeAddress addr = topology.addressOf(node);
            // NodeAddress already refuses port == admin for one node; this catches the other
            // shape, an admin port that collides with a neighbour's data port.
            assertThat(seen.add(addr.port())).as("duplicate port %d", addr.port()).isTrue();
            assertThat(seen.add(addr.admin())).as("duplicate port %d", addr.admin()).isTrue();
        }
    }

    @Test void theShardMapCoversEveryAccount() {
        Config config = ConfigLoader.load(CLUSTER_1X5);

        // ShardMap.create refuses gaps, overlaps and unknown clusters - exactly what
        // ReplicaMain would otherwise refuse at startup.
        ShardMap map = ShardMap.create(config, Topology.create(config));
        assertThat(map.owner(1)).isEqualTo(new ClusterId(1));
        assertThat(map.owner(config.systemConfig().accounts())).isEqualTo(new ClusterId(1));
    }

    @Test void theThreeByThreeConfigSplitsAccountsAcrossThreeClusters() {
        Config config = ConfigLoader.load(CLUSTER_3X3);
        Topology topology = Topology.create(config);

        assertThat(topology.clusters()).containsExactly(new ClusterId(1), new ClusterId(2), new ClusterId(3));
        for (ClusterId c : topology.clusters()) {
            assertThat(topology.nodesIn(c)).hasSize(3);
            assertThat(topology.quorumSize(c)).isEqualTo(2);
        }

        ShardMap map = ShardMap.create(config, topology);
        assertThat(map.owner(3000)).isEqualTo(new ClusterId(1));
        assertThat(map.owner(3001)).isEqualTo(new ClusterId(2));
        assertThat(map.owner(6001)).isEqualTo(new ClusterId(3));
        assertThat(map.owner(9000)).isEqualTo(new ClusterId(3));
    }
}
