package io.shardbank.shard;

import io.shardbank.core.op.Operation;
import io.shardbank.core.types.id.ClusterId;

import java.util.NavigableSet;
import java.util.TreeSet;

/**
 * Routes an OPERATION, not a key (ROADMAP 3.2, ARCHITECTURE 13). The client runs it to
 * choose where to send; the leader runs it again with its own map to decide whether to
 * accept - never trusting a decision made against a map that may be stale.
 *
 * <p>Takes the map as an argument rather than holding one, because the map is what
 * changes: a client swaps in a corrected map after WRONG_SHARD, a node a newer epoch at M8.
 */
public final class Router {

    private Router() {}

    public static Route route(ShardMap map, Operation op) {
        NavigableSet<ClusterId> owners = new TreeSet<>();
        for (int account : op.accounts()) {
            owners.add(map.owner(account));
        }
        // decidingAccount(), never accounts().get(0): accounts() is ascending, so for
        // SEND_PAYMENT(4000, 47) its first entry is 47 - N2. That mistake passes every
        // test where N1 < N2 and then puts the coordinator where N1's balances are not.
        ClusterId coordinator = map.owner(op.decidingAccount());
        return switch (owners.size()) {
            case 1 -> new Route.SingleShard(coordinator);
            case 2 -> {
                owners.remove(coordinator);
                yield new Route.CrossShard(coordinator, owners.first());
            }
            default -> throw new IllegalStateException(op + " touches " + owners.size()
                    + " clusters " + owners + "; arity is at most 2 (ARCHITECTURE 13)");
        };
    }
}
