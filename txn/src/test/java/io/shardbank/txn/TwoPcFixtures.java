package io.shardbank.txn;

import io.shardbank.consensus.PaxosCore;
import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.config.Config;
import io.shardbank.core.time.ManualClock;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.Event;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Payload;
import io.shardbank.shard.ShardMap;
import io.shardbank.storage.memory.MemoryStorage;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Two clusters of three for the 2PC tests: c1 = n1..n3 owns accounts 1..100, c2 = n4..n6
 * owns 101..200, every account starting at S = 10, C = 10. A {@link Node} is wired the way
 * ReplicaMain wires one - PaxosCore, TxnCore and ReplicaCore over its own MemoryStorage - and
 * the test hands messages over one at a time.
 */
final class TwoPcFixtures {

    static final ClusterId C1 = new ClusterId(1);
    static final ClusterId C2 = new ClusterId(2);
    static final NodeId N1 = new NodeId(1);
    static final NodeId N2 = new NodeId(2);
    static final NodeId N3 = new NodeId(3);
    static final NodeId N4 = new NodeId(4);
    static final NodeId N5 = new NodeId(5);
    static final NodeId N6 = new NodeId(6);
    static final long INITIAL = 10;
    static final long PENALTY = 1;

    private static final Config.TimeoutConfig TIMEOUTS = new Config.TimeoutConfig(250, 1000, 150, 5000, 2000, 500, 200);
    private static final Config.ShardMapConfig MAP = new Config.ShardMapConfig(1L, List.of(
            new Config.RangeConfig(1, 100, C1), new Config.RangeConfig(101, 200, C2)), Map.of());
    static final Topology TOPOLOGY = topology();
    static final ShardMap SHARD_MAP = ShardMap.create(MAP, 200, TOPOLOGY);

    private TwoPcFixtures() {}

    static final class Node {
        final NodeId id;
        final ClusterId cluster;
        final MemoryStorage storage;
        /** Moves only when a test moves it: lead() does, by the suspicion period it waits out. */
        final ManualClock clock = new ManualClock();
        final PaxosCore paxos;
        final TxnCore txn;
        final ReplicaCore core;
        /** What winning the election produced: the NEW_VIEW, and whatever recovery sent with it. */
        List<Action> elected = List.of();

        Node(NodeId id) {
            this(id, Config.PrepareOrder.PARALLEL);
        }

        Node(NodeId id, Config.PrepareOrder prepareOrder) {
            this(id, new MemoryStorage(TOPOLOGY.clusterOf(id).value()), prepareOrder);
        }

        /** Fresh cores over {@code storage}: a restart, which keeps the log and nothing else. */
        Node(NodeId id, MemoryStorage storage) {
            this(id, storage, Config.PrepareOrder.PARALLEL);
        }

        /**
         * TRANSACT_SAVINGS admitted (ROADMAP 7.2), so a test can send all six operations.
         * TxnCoreRoutingTest pins the shipped default, which refuses it.
         */
        Node(NodeId id, MemoryStorage storage, Config.PrepareOrder prepareOrder) {
            this(id, storage, prepareOrder, true);
        }

        Node(NodeId id, MemoryStorage storage, Config.PrepareOrder prepareOrder, boolean transactSavings) {
            this.id = id;
            this.cluster = TOPOLOGY.clusterOf(id);
            this.storage = storage;
            storage.seedIfEmpty(SHARD_MAP.accountsOf(cluster), INITIAL, INITIAL);
            this.paxos = new PaxosCore(header(id), TOPOLOGY, storage, clock, TIMEOUTS, () -> 0L);
            this.txn = new TxnCore(paxos, new Resolver(storage, PENALTY), storage, SHARD_MAP, prepareOrder,
                    transactSavings);
            this.core = new ReplicaCore(paxos, txn);
        }

        /** Campaigns, and wins with one peer's promise: 2 of 3. */
        Node lead() {
            Action.SetTimer suspicion = (Action.SetTimer) core.start().getFirst();
            // The period runs out on the clock, as in a real run - and so does start()'s promise (6.1).
            clock.advanceMillis(suspicion.delayMillis());
            Ballot ballot = broadcasts(core.step(new Event.TimerFired(suspicion.timer())), Payload.Prepare.class)
                    .getFirst().ballot();
            NodeId peer = TOPOLOGY.nodesIn(cluster).stream().filter(n -> !n.equals(id)).findFirst().orElseThrow();
            elected = deliver(peer, new Payload.Promise(header(peer), ballot, List.of()));
            if (!paxos.isLeader()) {
                throw new AssertionError(id + " did not win its election");
            }
            return this;
        }

        /** {@code peer}'s ACCEPTED for {@code row}: with this leader's own, 2 of 3, so it commits and executes. */
        List<Action> quorum(NodeId peer, Payload.Accept row) {
            return deliver(peer, new Payload.Accepted(header(peer), row.ballot(), row.seq(), row.phase()));
        }

        List<Action> deliver(NodeId from, Payload msg) {
            return core.step(new Event.MessageRecieved(from, msg));
        }
    }

    static Payload.MetaHeader header(NodeId node) {
        return new Payload.MetaHeader(node.value(), TOPOLOGY.clusterOf(node).value(), 1L);
    }

    // ---- reading actions ----------------------------------------------------

    /** The payloads of every Broadcast of {@code type}, in order. */
    static <T extends Payload> List<T> broadcasts(List<Action> actions, Class<T> type) {
        return broadcastActions(actions, type).stream().map(b -> type.cast(b.msg())).toList();
    }

    /** Every Broadcast of {@code type} itself, for when who it went to matters. */
    static List<Action.Broadcast> broadcastActions(List<Action> actions, Class<? extends Payload> type) {
        List<Action.Broadcast> out = new ArrayList<>();
        for (Action a : actions) {
            if (a instanceof Action.Broadcast b && type.isInstance(b.msg())) {
                out.add(b);
            }
        }
        return out;
    }

    /** Every point-to-point Send carrying {@code type}. */
    static List<Action.Send> sends(List<Action> actions, Class<? extends Payload> type) {
        List<Action.Send> out = new ArrayList<>();
        for (Action a : actions) {
            if (a instanceof Action.Send s && type.isInstance(s.msg())) {
                out.add(s);
            }
        }
        return out;
    }

    static List<ClientReply> replies(List<Action> actions) {
        List<ClientReply> out = new ArrayList<>();
        for (Action a : actions) {
            if (a instanceof Action.ReplyToClient r) {
                out.add(r.reply());
            }
        }
        return out;
    }

    static <T> T only(List<T> items) {
        if (items.size() != 1) {
            throw new AssertionError("expected exactly one, got " + items);
        }
        return items.getFirst();
    }

    private static Topology topology() {
        List<Config.NodeConfig> nodes = new ArrayList<>();
        for (int i = 1; i <= 6; i++) {
            nodes.add(new Config.NodeConfig(new NodeId(i), i <= 3 ? C1 : C2, "127.0.0.1", 9000 + i, 9100 + i));
        }
        return Topology.create(new Config(
                new Config.SystemConfig(1, 2, 3, 200, (int) INITIAL, (int) INITIAL, (int) PENALTY), TIMEOUTS,
                new Config.StorageConfig("memory", "./data", "NORMAL", 64, 500),
                new Config.ConsensusConfig(256, 32, 100), nodes, MAP));
    }
}
