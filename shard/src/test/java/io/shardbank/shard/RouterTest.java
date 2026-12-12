package io.shardbank.shard;

import io.shardbank.core.op.Amalgamate;
import io.shardbank.core.op.Balance;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.SendPayment;
import io.shardbank.core.op.TransactSavings;
import io.shardbank.core.op.WriteCheck;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static io.shardbank.shard.ShardFixtures.C1;
import static io.shardbank.shard.ShardFixtures.C2;
import static io.shardbank.shard.ShardFixtures.C3;
import static io.shardbank.shard.ShardFixtures.THREE_RANGES;
import static io.shardbank.shard.ShardFixtures.defaultMap;
import static io.shardbank.shard.ShardFixtures.map;
import static org.assertj.core.api.Assertions.assertThat;

/** ROADMAP 3.2: an operation routes to one cluster or two, and always to N1's owner. */
class RouterTest {

    private final ShardMap map = defaultMap();

    @Test
    @DisplayName("an arity-1 operation is single-shard wherever its account lives")
    void arityOneIsAlwaysSingleShard() {
        assertThat(Router.route(map, new Balance(47))).isEqualTo(new Route.SingleShard(C1));
        assertThat(Router.route(map, new DepositChecking(4000, 5))).isEqualTo(new Route.SingleShard(C2));
        assertThat(Router.route(map, new WriteCheck(7000, 5))).isEqualTo(new Route.SingleShard(C3));
        assertThat(Router.route(map, new TransactSavings(3000, -5))).isEqualTo(new Route.SingleShard(C1));
    }

    @Test
    @DisplayName("an arity-2 operation with both accounts in one cluster is single-shard: no 2PC")
    void coLocatedArityTwoIsSingleShard() {
        assertThat(Router.route(map, new SendPayment(47, 2900, 5))).isEqualTo(new Route.SingleShard(C1));
        assertThat(Router.route(map, new Amalgamate(5000, 4000))).isEqualTo(new Route.SingleShard(C2));
    }

    @Test
    @DisplayName("split across two clusters, N1's owner coordinates - also when N1 > N2")
    void crossShardCoordinatorOwnsN1() {
        // N1 > N2 is the case that catches accounts().get(0): that would pick 47, i.e. N2.
        assertThat(Router.route(map, new SendPayment(4000, 47, 5)))
                .isEqualTo(new Route.CrossShard(C2, C1));
        assertThat(Router.route(map, new SendPayment(47, 4000, 5)))
                .isEqualTo(new Route.CrossShard(C1, C2));
        assertThat(Router.route(map, new Amalgamate(7000, 47)))
                .isEqualTo(new Route.CrossShard(C3, C1));
    }

    @Test
    @DisplayName("the request always goes to N1's owner; the shape only says whether 2PC follows")
    void targetIsAlwaysNOnesOwner() {
        assertThat(Router.route(map, new SendPayment(47, 2900, 5)).target()).isEqualTo(C1);
        assertThat(Router.route(map, new SendPayment(4000, 47, 5)).target()).isEqualTo(C2);
    }

    @Test
    @DisplayName("placement, not the operation, decides: moving one account makes a pair co-located")
    void overrideCanMakeAPairCoLocated() {
        Amalgamate op = new Amalgamate(47, 4000);
        assertThat(Router.route(map, op)).isInstanceOf(Route.CrossShard.class);

        ShardMap resharded = map(THREE_RANGES, Map.of(4000, C1));

        assertThat(Router.route(resharded, op)).isEqualTo(new Route.SingleShard(C1));
    }
}
