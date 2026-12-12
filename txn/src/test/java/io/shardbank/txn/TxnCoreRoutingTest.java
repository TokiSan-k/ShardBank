package io.shardbank.txn;

import io.shardbank.consensus.PaxosCore;
import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.config.Config;
import io.shardbank.core.op.Amalgamate;
import io.shardbank.core.op.Balance;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.Operation;
import io.shardbank.core.op.SendPayment;
import io.shardbank.core.op.TransactSavings;
import io.shardbank.core.time.ManualClock;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.core.types.message.Payload;
import io.shardbank.shard.Route;
import io.shardbank.shard.Router;
import io.shardbank.shard.ShardMap;
import io.shardbank.storage.memory.MemoryStorage;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * ROADMAP 3.2, the leader half: every request is routed again with the leader's own map,
 * and refused with WRONG_SHARD - naming every account it cannot serve - only when another
 * cluster should have received it. Three clusters, one elected leader in each.
 */
class TxnCoreRoutingTest {

    private static final ClusterId C1 = new ClusterId(1);
    private static final ClusterId C2 = new ClusterId(2);
    private static final ClusterId C3 = new ClusterId(3);
    private static final int ACCOUNTS = 9000;
    private static final Config.TimeoutConfig TIMEOUTS = new Config.TimeoutConfig(250, 1000, 150, 5000, 2000, 500, 200);
    /** c1 owns 1..3000, c2 3001..6000, c3 6001..9000 - config/cluster-3x3.yaml. */
    private static final Config.ShardMapConfig THREE_RANGES = new Config.ShardMapConfig(1L, List.of(
            new Config.RangeConfig(1, 3000, C1),
            new Config.RangeConfig(3001, 6000, C2),
            new Config.RangeConfig(6001, 9000, C3)), Map.of());

    private final Topology topology = threeByThree();
    private final ShardMap shardMap = ShardMap.create(THREE_RANGES, ACCOUNTS, topology);
    private final Map<ClusterId, TxnCore> leaders = new TreeMap<>();
    private int nextClientTs = 1;

    TxnCoreRoutingTest() {
        for (ClusterId cluster : topology.clusters()) {
            leaders.put(cluster, electedLeaderOf(cluster));
        }
    }

    // ---- misrouted: WRONG_SHARD ----------------------------------------------

    @Test
    @DisplayName("a request for another cluster's account is refused with its owner, and nothing is proposed")
    void misroutedArityOne() {
        List<Action> actions = send(C1, new DepositChecking(4000, 5));

        ClientReply reply = reply(actions);
        assertThat(reply.outcome()).isEqualTo(Outcome.WRONG_SHARD);
        assertThat(reply.wrongShard().owners()).containsExactly(Map.entry(4000, C2));
        assertThat(reply.wrongShard().mapEpoch()).isEqualTo(1L);
        assertThat(proposes(actions)).isFalse();
    }

    @Test
    @DisplayName("WRONG_SHARD names every account the cluster does not own, not just the first")
    void namesEveryForeignAccount() {
        ClientReply reply = reply(send(C1, new Amalgamate(7000, 5000)));

        assertThat(reply.outcome()).isEqualTo(Outcome.WRONG_SHARD);
        assertThat(reply.wrongShard().owners()).containsExactly(Map.entry(5000, C2), Map.entry(7000, C3));
    }

    @Test
    @DisplayName("owning N2 is not enough: the request belongs to N1's owner, and only N1 is named")
    void owningOnlyNTwoIsWrongShard() {
        ClientReply reply = reply(send(C1, new SendPayment(4000, 47, 5)));

        assertThat(reply.outcome()).isEqualTo(Outcome.WRONG_SHARD);
        assertThat(reply.wrongShard().owners()).containsExactly(Map.entry(4000, C2));
    }

    @Test
    @DisplayName("BALANCE of a foreign account is refused, not attempted against a row c1 does not have")
    void balanceOfAForeignAccount() {
        // c1 seeded only 1..3000 (3.4). Reaching the read would throw instead of redirecting.
        ClientReply reply = reply(send(C1, new Balance(4000)));

        assertThat(reply.outcome()).isEqualTo(Outcome.WRONG_SHARD);
        assertThat(reply.balance()).isNull();
    }

    // ---- correctly routed: not WRONG_SHARD -------------------------------------

    @Test
    @DisplayName("an account this cluster owns still takes the single-shard path")
    void ownAccountIsProposed() {
        assertThat(proposes(send(C1, new DepositChecking(47, 5)))).isTrue();
        assertThat(proposes(send(C2, new DepositChecking(4000, 5)))).isTrue();
        assertThat(proposes(send(C3, new DepositChecking(9000, 5)))).isTrue();
    }

    @Test
    @DisplayName("cross-shard at N1's owner is correctly routed: not WRONG_SHARD - c1 starts 2PC as coordinator")
    void crossShardAtTheCoordinator() {
        // WRONG_SHARD here would send the client back to c1 forever: its map is right.
        List<Action> actions = send(C1, new SendPayment(47, 4000, 5));

        assertThat(actions).noneMatch(a -> a instanceof Action.ReplyToClient);
        assertThat(proposes(actions)).isTrue();
        assertThat(actions).anyMatch(a -> a instanceof Action.Broadcast b && b.msg() instanceof Payload.TpcPrepare);
        assertThat(reply(send(C1, new DepositChecking(47, 1))).outcome())
                .as("47 is locked until the outcome").isEqualTo(Outcome.ABORTED_CONTENDED);
    }

    @Test
    @DisplayName("an account that exists nowhere is INVALID_ARGUMENT, not WRONG_SHARD")
    void invalidBeforeWrongShard() {
        assertThat(reply(send(C1, new DepositChecking(9001, 5))).outcome()).isEqualTo(Outcome.INVALID_ARGUMENT);
        assertThat(reply(send(C1, new SendPayment(4000, 4000, 5))).outcome())
                .as("malformed wherever it is sent").isEqualTo(Outcome.INVALID_ARGUMENT);
    }

    @Test
    @DisplayName("TRANSACT_SAVINGS is INVALID_ARGUMENT while it is disabled, not a throw inside the leader")
    void transactSavingsIsRefusedWhileDisabled() {
        assertThat(reply(send(C1, new TransactSavings(47, 5))).outcome()).isEqualTo(Outcome.INVALID_ARGUMENT);
    }

    // ---- not the leader: forward (ROADMAP 1.7) -------------------------------------

    @Test
    @DisplayName("a follower forwards to the leader it last heard from, and names none before it has heard one")
    void followerNamesItsLeader() {
        NodeId leader = topology.nodesIn(C1).get(0);
        NodeId me = topology.nodesIn(C1).get(1);
        MemoryStorage storage = new MemoryStorage(C1.value());
        storage.seedIfEmpty(shardMap.accountsOf(C1), 10, 10);
        PaxosCore paxos = new PaxosCore(header(me, C1), topology, storage, new ManualClock(), TIMEOUTS, () -> 0L);
        TxnCore follower = new TxnCore(paxos, new Resolver(storage, 1), storage, shardMap);
        Operation op = new DepositChecking(47, 5);

        // Mid-election: the node driver has nowhere to send it, so the client's retry recovers.
        assertThat(follower.onClientRequest(new ClientRef(1, 1), op))
                .containsExactly(new Action.SendClientRequestToLeader(new ClientRef(1, 1), op, null));

        paxos.onMessageRecieved(leader, new Payload.Heartbeat(header(leader, C1), new Ballot(1, leader), 0, 0));

        assertThat(follower.onClientRequest(new ClientRef(1, 2), op))
                .containsExactly(new Action.SendClientRequestToLeader(new ClientRef(1, 2), op, leader));
    }

    // ---- the M3 exit criterion ---------------------------------------------------

    @Test
    @DisplayName("an arity-2 operation misrouted on BOTH accounts reaches the right cluster in one retry")
    void oneRetryFixesBothAccounts() {
        // A client whose map is entirely wrong: it believes c1 owns everything.
        ShardMap clientMap = ShardMap.create(new Config.ShardMapConfig(1L,
                List.of(new Config.RangeConfig(1, ACCOUNTS, C1)), Map.of()), ACCOUNTS, topology);
        Operation op = new SendPayment(7000, 4000, 5);     // really: N1 in c3, N2 in c2

        Route first = Router.route(clientMap, op);
        assertThat(first.target()).isEqualTo(C1);
        ClientReply refused = reply(send(first.target(), op));
        assertThat(refused.outcome()).isEqualTo(Outcome.WRONG_SHARD);

        // Had c1 named only the first foreign account in accounts() order - 4000 - the
        // client would still believe N1 lives in c1 and come straight back.
        assertThat(Router.route(clientMap.withOwners(Map.of(4000, C2)), op).target()).isEqualTo(C1);

        clientMap = clientMap.withOwners(refused.wrongShard().owners());
        Route second = Router.route(clientMap, op);
        assertThat(second).isEqualTo(new Route.CrossShard(C3, C2));
        // c3 accepts it as coordinator: it starts 2PC instead of bouncing it again.
        assertThat(proposes(send(second.target(), op))).isTrue();
    }

    // ---- harness ----------------------------------------------------------------

    private List<Action> send(ClusterId cluster, Operation op) {
        return leaders.get(cluster).onClientRequest(new ClientRef(1, nextClientTs++), op);
    }

    /**
     * The first node of {@code cluster}, elected with its second node's promise - a quorum
     * of three - over storage seeded with only that cluster's accounts, as ReplicaMain does.
     */
    private TxnCore electedLeaderOf(ClusterId cluster) {
        NodeId me = topology.nodesIn(cluster).get(0);
        NodeId peer = topology.nodesIn(cluster).get(1);
        MemoryStorage storage = new MemoryStorage(cluster.value());
        storage.seedIfEmpty(shardMap.accountsOf(cluster), 10, 10);
        ManualClock clock = new ManualClock();
        PaxosCore paxos = new PaxosCore(header(me, cluster), topology, storage, clock, TIMEOUTS, () -> 0L);
        TxnCore txn = new TxnCore(paxos, new Resolver(storage, 1), storage, shardMap);

        Action.SetTimer suspicion = (Action.SetTimer) paxos.start().getFirst();
        // The period runs out on the clock, as in a real run - and so does start()'s promise (6.1).
        clock.advanceMillis(suspicion.delayMillis());
        Ballot ballot = paxos.onTimer(suspicion.timer()).stream()
                .filter(a -> a instanceof Action.Broadcast b && b.msg() instanceof Payload.Prepare)
                .map(a -> ((Payload.Prepare) ((Action.Broadcast) a).msg()).ballot())
                .findFirst().orElseThrow();
        paxos.onMessageRecieved(peer, new Payload.Promise(header(peer, cluster), ballot, List.of()));
        assertThat(paxos.isLeader()).as("%s leads %s", me, cluster).isTrue();
        return txn;
    }

    private Topology threeByThree() {
        List<Config.NodeConfig> nodes = new ArrayList<>();
        for (int i = 1; i <= 9; i++) {
            nodes.add(new Config.NodeConfig(new NodeId(i), new ClusterId((i - 1) / 3 + 1),
                    "127.0.0.1", 9000 + i, 9100 + i));
        }
        return Topology.create(new Config(
                new Config.SystemConfig(1, 3, 3, ACCOUNTS, 10, 10, 1), TIMEOUTS,
                new Config.StorageConfig("memory", "./data", "NORMAL", 64, 500),
                new Config.ConsensusConfig(256, 32, 100), nodes, THREE_RANGES));
    }

    private static Payload.MetaHeader header(NodeId node, ClusterId cluster) {
        return new Payload.MetaHeader(node.value(), cluster.value(), 1L);
    }

    private static ClientReply reply(List<Action> actions) {
        return actions.stream().filter(a -> a instanceof Action.ReplyToClient)
                .map(a -> ((Action.ReplyToClient) a).reply()).findFirst().orElseThrow();
    }

    private static boolean proposes(List<Action> actions) {
        return actions.stream().anyMatch(a -> a instanceof Action.Broadcast b && b.msg() instanceof Payload.Accept);
    }
}
