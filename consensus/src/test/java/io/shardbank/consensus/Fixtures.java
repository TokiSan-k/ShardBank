package io.shardbank.consensus;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.config.Config;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.ResolvedTxn;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.time.ManualClock;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.TimerId;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.message.Payload;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.random.RandomGenerator;

/** Shared test scaffolding: the M2 topology (C=1, f=2), timeouts, and log values. */
final class Fixtures {

    static final ClusterId C1 = new ClusterId(1);
    static final NodeId N1 = new NodeId(1);
    static final NodeId N2 = new NodeId(2);
    static final NodeId N3 = new NodeId(3);
    static final NodeId N4 = new NodeId(4);
    static final NodeId N5 = new NodeId(5);
    static final List<NodeId> ALL = List.of(N1, N2, N3, N4, N5);

    /** heartbeat 250, suspicion 1000, prepare backoff 150, lease 500, drift 200 ppm - the shipped cluster-1x5.yaml. */
    static final Config.TimeoutConfig TIMEOUTS = new Config.TimeoutConfig(250, 1000, 150, 5000, 2000, 500, 200);

    /** Every jitter draw is zero, so a suspicion period is exactly leaderSuspicionMs. */
    static final RandomGenerator NO_JITTER = () -> 0L;

    private Fixtures() {}

    // ---- time (ROADMAP 6.1) ---------------------------------------------------
    // These tests fire timers by hand, so a test's ManualClock moves only when the test moves
    // it. That matters since the follower promise: start() and every heartbeat promise not to
    // vote or campaign for leaseDurationMs, and a timer fired without moving the clock fires
    // inside that promise - which no real run can do, since every suspicion period is longer.

    /** Fires {@code set} as a real run would: once its delay has passed on {@code clock}. */
    static List<Action> fire(PaxosCore core, ManualClock clock, Action.SetTimer set) {
        clock.advanceMillis(set.delayMillis());
        return core.onTimer(set.timer());
    }

    /** Starts the node and lets its first suspicion period pass with nothing heard: it campaigns. */
    static List<Action> campaign(PaxosCore core, ManualClock clock) {
        return fire(core, clock, timer(core.start(), TimerId.Kind.SUSPICION));
    }

    /**
     * {@code actions} without the HeartbeatAck a follower sends for every heartbeat it accepts
     * (6.1), for asserting that a heartbeat produced nothing ELSE.
     */
    static List<Action> ignoringAcks(List<Action> actions) {
        return actions.stream()
                .filter(a -> !(a instanceof Action.Send s && s.msg() instanceof Payload.HeartbeatAck))
                .toList();
    }

    static Topology fiveNodes() {
        List<Config.NodeConfig> nodes = new ArrayList<>();
        for (NodeId id : ALL) {
            nodes.add(new Config.NodeConfig(id, C1, "127.0.0.1", 9000 + id.value(), 9100 + id.value()));
        }
        return Topology.create(new Config(
                new Config.SystemConfig(2, 1, 5, 100, 10, 10, 1),
                TIMEOUTS,
                new Config.StorageConfig("memory", "./data", "NORMAL", 64, 500),
                new Config.ConsensusConfig(256, 32, 100),
                List.copyOf(nodes),
                new Config.ShardMapConfig(1L, List.of(new Config.RangeConfig(1, 100, C1)), Map.of())));
    }

    static Payload.MetaHeader header(NodeId node) {
        return new Payload.MetaHeader(node.value(), C1.value(), 1L);
    }

    static Ballot ballot(int round, NodeId node) {
        return new Ballot(round, node);
    }

    /** A client DEPOSIT_CHECKING as some leader of {@code proposer} resolved it. */
    static LogValue deposit(Ballot proposer, long counter, int account, long amount) {
        ResolvedTxn resolved = new ResolvedTxn(TxnId.mint(proposer, counter), TxnType.DEPOSIT_CHECKING,
                List.of(AccountDelta.add(account, 0, amount)), 0);
        return LogValue.clientTxn(resolved, new DepositChecking(account, amount),
                new ClientRef(account, counter + 1));
    }

    // ---- reading actions ----------------------------------------------------

    /** The payloads of every Broadcast of type {@code type}, in order. */
    static <T extends Payload> List<T> broadcasts(List<Action> actions, Class<T> type) {
        List<T> out = new ArrayList<>();
        for (Action a : actions) {
            if (a instanceof Action.Broadcast b && type.isInstance(b.msg())) {
                out.add(type.cast(b.msg()));
            }
        }
        return out;
    }

    /** Every point-to-point Send carrying a payload of {@code type}. */
    static <T extends Payload> List<Action.Send> sends(List<Action> actions, Class<T> type) {
        List<Action.Send> out = new ArrayList<>();
        for (Action a : actions) {
            if (a instanceof Action.Send s && type.isInstance(s.msg())) {
                out.add(s);
            }
        }
        return out;
    }

    /** The one SetTimer of {@code kind} among {@code actions}; fails if there is not exactly one. */
    static Action.SetTimer timer(List<Action> actions, TimerId.Kind kind) {
        List<Action.SetTimer> found = new ArrayList<>();
        for (Action a : actions) {
            if (a instanceof Action.SetTimer t && t.timer().kind() == kind) {
                found.add(t);
            }
        }
        if (found.size() != 1) {
            throw new AssertionError("expected one " + kind + " timer, got " + found + " in " + actions);
        }
        return found.getFirst();
    }

    static boolean armsTimer(List<Action> actions, TimerId.Kind kind) {
        return actions.stream().anyMatch(a -> a instanceof Action.SetTimer t && t.timer().kind() == kind);
    }

    static <T> T only(List<T> items) {
        if (items.size() != 1) {
            throw new AssertionError("expected exactly one, got " + items);
        }
        return items.getFirst();
    }
}
