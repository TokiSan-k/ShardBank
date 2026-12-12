package io.shardbank.txn;

import io.shardbank.consensus.PaxosCore;
import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.config.Config;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.Amalgamate;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.LockMode;
import io.shardbank.core.op.Operation;
import io.shardbank.core.op.ResolvedTxn;
import io.shardbank.core.op.SendPayment;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.op.WriteCheck;
import io.shardbank.core.time.ManualClock;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.core.types.message.Payload;
import io.shardbank.shard.ShardMap;
import io.shardbank.storage.exception.StorageException;
import io.shardbank.storage.memory.MemoryStorage;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * ROADMAP 3.3 through TxnCore: what the locks are FOR. Resolution reads executed state
 * while earlier proposals are still in flight, and the lock - held from resolve until
 * execution - is the only thing stopping a second request deciding on a stale balance.
 * One cluster of three; n1 leads, and n2's ACCEPTED makes a quorum.
 */
class TxnCoreLockTest {

    private static final ClusterId C1 = new ClusterId(1);
    private static final NodeId N1 = new NodeId(1);
    private static final NodeId N2 = new NodeId(2);
    private static final Config.TimeoutConfig TIMEOUTS = new Config.TimeoutConfig(250, 1000, 150, 5000, 2000, 500, 200);
    private static final Config.ShardMapConfig ONE_RANGE =
            new Config.ShardMapConfig(1L, List.of(new Config.RangeConfig(1, 100, C1)), Map.of());
    private static final long PENALTY = 1;

    private final MemoryStorage storage = new MemoryStorage(C1.value());
    private final Topology topology = topology();
    private final ManualClock clock = new ManualClock();
    private final PaxosCore paxos = new PaxosCore(header(N1), topology, storage, clock, TIMEOUTS, () -> 0L);
    /** Fails the next resolve when set - a disk read that throws. */
    private boolean failNextResolve;
    private final TxnCore txn = new TxnCore(paxos, new Resolver(storage, PENALTY) {
        @Override
        public Resolution resolve(Operation op, TxnId txnId) {
            if (failNextResolve) {
                failNextResolve = false;
                throw new StorageException("disk read failed");
            }
            return super.resolve(op, txnId);
        }
    }, storage, ShardMap.create(ONE_RANGE, 100, topology));
    private final Ballot ballot;
    private int nextClientId = 1;

    TxnCoreLockTest() {
        storage.seedIfEmpty(1, 100, 10, 10);
        Action.SetTimer suspicion = (Action.SetTimer) paxos.start().getFirst();
        // The period runs out on the clock, as in a real run - and so does start()'s promise (6.1).
        clock.advanceMillis(suspicion.delayMillis());
        ballot = paxos.onTimer(suspicion.timer()).stream()
                .filter(a -> a instanceof Action.Broadcast b && b.msg() instanceof Payload.Prepare)
                .map(a -> ((Payload.Prepare) ((Action.Broadcast) a).msg()).ballot())
                .findFirst().orElseThrow();
        paxos.onMessageRecieved(N2, new Payload.Promise(header(N2), ballot, List.of()));
        assertThat(paxos.isLeader()).isTrue();
    }

    @Test
    @DisplayName("a second WRITE_CHECK cannot resolve against the balance the first is about to change")
    void lockPreventsAStaleRead() {
        // S=10, C=10. The first check sees 20 >= 15: no overdraft, C becomes -5 - once it executes.
        ResolvedTxn first = proposed(send(new WriteCheck(47, 15)));
        assertThat(first.chargedFee()).isFalse();

        // Storage still says S+C=20. Resolved now, this would ALSO skip the penalty.
        assertThat(outcome(send(new WriteCheck(47, 15)))).isEqualTo(Outcome.ABORTED_CONTENDED);

        decide(1);
        // Now S+C = 10 + (-5) = 5 < 15: the overdraft branch, as it should have been.
        ResolvedTxn retried = proposed(send(new WriteCheck(47, 15)));
        assertThat(retried.chargedFee()).isTrue();
        assertThat(retried.feeDelta()).isEqualTo(PENALTY);
    }

    @Test
    @DisplayName("an AMALGAMATE cannot freeze M while a deposit to N1 is still in flight")
    void lockPreventsAStaleAmalgamate() {
        // Proposed, not executed: storage still says S=10, C=10 for 47.
        send(new DepositChecking(47, 5));

        // Resolved now it would freeze M = 20, then zero 47 after the deposit lands: $5 gone.
        assertThat(outcome(send(new Amalgamate(47, 48)))).isEqualTo(Outcome.ABORTED_CONTENDED);

        decide(1);
        ResolvedTxn retried = proposed(send(new Amalgamate(47, 48)));
        assertThat(retried.deltas()).containsExactly(AccountDelta.set(47, 0, 0), AccountDelta.add(48, 0, 25));
    }

    @Test
    @DisplayName("an insufficient-funds SEND_PAYMENT releases both locks and proposes nothing")
    void insufficientFundsReleasesBothLocks() {
        List<Action> actions = send(new SendPayment(5, 7, 15));

        assertThat(outcome(actions)).isEqualTo(Outcome.ABORTED_INSUFFICIENT_FUNDS);
        assertThat(proposes(actions)).isFalse();
        assertThat(txn.heldLocks()).isEmpty();
        assertThat(proposes(send(new DepositChecking(7, 1)))).as("N2 is not stuck either").isTrue();
    }

    @Test
    @DisplayName("the lock table names the operation holding each account, until it executes")
    void heldLocksNameTheOperation() {
        send(new DepositChecking(5, 1));

        assertThat(txn.heldLocks()).hasSize(1);
        LockEntry held = txn.heldLocks().get(5);
        assertThat(held.type()).isEqualTo(TxnType.DEPOSIT_CHECKING);
        assertThat(held.mode()).isEqualTo(LockMode.EXCLUSIVE);

        decide(1);
        assertThat(txn.heldLocks()).as("released at execution").isEmpty();
    }

    @Test
    @DisplayName("a resolve that throws releases its locks: nothing was logged, so nothing else would")
    void failedResolveReleasesLocks() {
        failNextResolve = true;

        assertThatThrownBy(() -> send(new DepositChecking(5, 1))).isInstanceOf(StorageException.class);

        assertThat(txn.heldLocks()).isEmpty();
        assertThat(proposes(send(new DepositChecking(5, 1)))).as("5 is not stuck").isTrue();
    }

    @Test
    @DisplayName("SEND_PAYMENT(N, N) and AMALGAMATE(N, N) are INVALID_ARGUMENT before any lock is taken")
    void selfReferenceRefusedBeforeLocking() {
        assertThat(outcome(send(new SendPayment(9, 9, 1)))).isEqualTo(Outcome.INVALID_ARGUMENT);
        assertThat(outcome(send(new Amalgamate(9, 9)))).isEqualTo(Outcome.INVALID_ARGUMENT);

        assertThat(txn.heldLocks()).isEmpty();
        assertThat(proposes(send(new DepositChecking(9, 1)))).isTrue();
    }

    // ---- harness ----------------------------------------------------------------

    private List<Action> send(Operation op) {
        return txn.onClientRequest(new ClientRef(nextClientId++, 1), op);
    }

    /** n2 ACCEPTED seq under the ballot: with n1, a quorum of three, so it commits and executes. */
    private void decide(long seq) {
        paxos.onMessageRecieved(N2, new Payload.Accepted(header(N2), ballot, seq, Phase.SINGLE));
    }

    private static ResolvedTxn proposed(List<Action> actions) {
        return actions.stream()
                .filter(a -> a instanceof Action.Broadcast b && b.msg() instanceof Payload.Accept)
                .map(a -> ((Payload.Accept) ((Action.Broadcast) a).msg()).value().resolved())
                .findFirst().orElseThrow(() -> new AssertionError("nothing proposed: " + actions));
    }

    private static boolean proposes(List<Action> actions) {
        return actions.stream().anyMatch(a -> a instanceof Action.Broadcast b && b.msg() instanceof Payload.Accept);
    }

    private static Outcome outcome(List<Action> actions) {
        return actions.stream().filter(a -> a instanceof Action.ReplyToClient)
                .map(a -> ((Action.ReplyToClient) a).reply().outcome()).findFirst().orElseThrow();
    }

    private static Topology topology() {
        List<Config.NodeConfig> nodes = new ArrayList<>();
        for (int i = 1; i <= 3; i++) {
            nodes.add(new Config.NodeConfig(new NodeId(i), C1, "127.0.0.1", 9000 + i, 9100 + i));
        }
        return Topology.create(new Config(
                new Config.SystemConfig(1, 1, 3, 100, 10, 10, (int) PENALTY), TIMEOUTS,
                new Config.StorageConfig("memory", "./data", "NORMAL", 64, 500),
                new Config.ConsensusConfig(256, 32, 100), nodes, ONE_RANGE));
    }

    private static Payload.MetaHeader header(NodeId node) {
        return new Payload.MetaHeader(node.value(), C1.value(), 1L);
    }
}
