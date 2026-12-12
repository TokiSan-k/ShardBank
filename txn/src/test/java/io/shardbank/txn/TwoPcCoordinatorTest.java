package io.shardbank.txn;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.config.Config;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.Amalgamate;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.Operation;
import io.shardbank.core.op.SendPayment;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.Event;
import io.shardbank.core.types.TimerId;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.AbortReason;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.core.types.message.Payload;
import io.shardbank.core.types.message.TxnOutcome;
import io.shardbank.shard.Route;
import io.shardbank.shard.Router;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.shardbank.txn.TwoPcFixtures.C1;
import static io.shardbank.txn.TwoPcFixtures.C2;
import static io.shardbank.txn.TwoPcFixtures.N1;
import static io.shardbank.txn.TwoPcFixtures.N2;
import static io.shardbank.txn.TwoPcFixtures.N4;
import static io.shardbank.txn.TwoPcFixtures.N5;
import static io.shardbank.txn.TwoPcFixtures.N6;
import static io.shardbank.txn.TwoPcFixtures.SHARD_MAP;
import static io.shardbank.txn.TwoPcFixtures.broadcastActions;
import static io.shardbank.txn.TwoPcFixtures.broadcasts;
import static io.shardbank.txn.TwoPcFixtures.header;
import static io.shardbank.txn.TwoPcFixtures.only;
import static io.shardbank.txn.TwoPcFixtures.replies;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * ROADMAP 4.1 and 4.3, coordinator side, on c1's leader n1. The test plays c2: its votes
 * and ACKs go in through ReplicaCore, and "this row has executed" is reported straight to
 * the coordinator, so each input can be ordered by hand. TwoPcExecutionTest has the same
 * reports coming from real execution.
 */
class TwoPcCoordinatorTest {

    private static final Route.CrossShard C1_TO_C2 = new Route.CrossShard(C1, C2);

    private final TwoPcFixtures.Node n1 = new TwoPcFixtures.Node(N1).lead();
    private final TwoPcCoordinator coordinator = n1.txn.coordinator();
    private int nextClientId = 1;
    /** N1 of the next beginTransfer(): each its own, so one transfer's lock never refuses the next. */
    private int nextSource = 5;

    @Test
    @DisplayName("N1's half becomes c1's 'P', N2's half goes to every node of c2, and only N1 is locked here")
    void beginSplitsAtTheClusterBoundary() {
        SendPayment op = new SendPayment(5, 150, 3);
        ClientRef client = client();
        List<Action> out = coordinator.begin(client, op, C1_TO_C2);

        Payload.Accept p = only(broadcasts(out, Payload.Accept.class));
        assertThat(p.phase()).isEqualTo(Phase.PREPARE);
        assertThat(p.value().resolved().deltas()).containsExactly(AccountDelta.add(5, 0, -3));
        assertThat(p.value().origin()).isEqualTo(op);
        assertThat(p.value().client()).isEqualTo(client);

        Action.Broadcast toC2 = only(broadcastActions(out, Payload.TpcPrepare.class));
        assertThat(toC2.to()).as("c1 does not know which of them leads c2").containsExactly(N4, N5, N6);
        Payload.TpcPrepare prepare = (Payload.TpcPrepare) toC2.msg();
        assertThat(prepare.txnId()).isEqualTo(p.value().resolved().txnId());
        assertThat(prepare.opType()).isEqualTo(TxnType.SEND_PAYMENT);
        assertThat(prepare.deltas()).containsExactly(AccountDelta.add(150, 0, 3));
        assertThat(prepare.coordinatorCluster()).isEqualTo(C1);

        assertThat(n1.txn.heldLocks().keySet()).as("150 is c2's to lock, in c2's table").containsExactly(5);
        assertThat(replies(out)).as("the client waits for the outcome").isEmpty();
    }

    @Test
    @DisplayName("AMALGAMATE ships M frozen: N1 is set to zero in c1's 'P', and c2 is told to add S + C")
    void amalgamateShipsTheResolvedAmount() {
        List<Action> out = coordinator.begin(client(), new Amalgamate(5, 150), C1_TO_C2);

        assertThat(only(broadcasts(out, Payload.Accept.class)).value().resolved().deltas())
                .containsExactly(AccountDelta.set(5, 0, 0));
        assertThat(only(broadcasts(out, Payload.TpcPrepare.class)).deltas())
                .as("M = S(5) + C(5) = 20, already a number").containsExactly(AccountDelta.add(150, 0, 20));
    }

    @Test
    @DisplayName("insufficient funds is decided in c1: nothing proposed, nothing sent to c2, nothing left locked")
    void insufficientFundsNeverLeavesC1() {
        List<Action> out = coordinator.begin(client(), new SendPayment(5, 150, 11), C1_TO_C2);

        assertThat(only(replies(out)).outcome()).isEqualTo(Outcome.ABORTED_INSUFFICIENT_FUNDS);
        assertThat(broadcasts(out, Payload.Accept.class)).isEmpty();
        assertThat(broadcasts(out, Payload.TpcPrepare.class)).isEmpty();
        assertThat(n1.txn.heldLocks()).isEmpty();
        assertThat(coordinator.activeTxns()).isEmpty();
    }

    @Test
    @DisplayName("one lock table: a single-shard write and a cross-shard txn on N1 shut each other out")
    void sharesTheLockTableWithTxnCore() {
        n1.txn.onClientRequest(client(), new DepositChecking(5, 1));
        List<Action> blocked = coordinator.begin(client(), new SendPayment(5, 150, 3), C1_TO_C2);
        assertThat(only(replies(blocked)).outcome()).isEqualTo(Outcome.ABORTED_CONTENDED);
        assertThat(broadcasts(blocked, Payload.TpcPrepare.class)).as("refused before c2 hears of it").isEmpty();

        coordinator.begin(client(), new SendPayment(6, 150, 3), C1_TO_C2);
        assertThat(only(replies(n1.txn.onClientRequest(client(), new DepositChecking(6, 1)))).outcome())
                .isEqualTo(Outcome.ABORTED_CONTENDED);
    }

    @Test
    @DisplayName("4.3: a route that names N2's owner as coordinator is refused before anything is locked or logged")
    void routeMustNameNOnesOwner() {
        assertThatThrownBy(() -> coordinator.begin(client(), new SendPayment(5, 150, 3), new Route.CrossShard(C2, C1)))
                .isInstanceOf(IllegalStateException.class);

        assertThat(n1.txn.heldLocks()).isEmpty();
        assertThat(n1.storage.logEntriesBetween(1, Long.MAX_VALUE)).isEmpty();
    }

    @Test
    @DisplayName("4.3: c1 will not coordinate an AMALGAMATE whose N1 lives in c2 - it has no row to read M from")
    void onlyNOnesOwnerCoordinates() {
        Operation op = new Amalgamate(150, 5);
        Route.CrossShard route = (Route.CrossShard) Router.route(SHARD_MAP, op);
        assertThat(route.coordinator()).as("the router gets it right").isEqualTo(C2);

        assertThatThrownBy(() -> coordinator.begin(client(), op, route)).isInstanceOf(IllegalStateException.class);
        assertThat(n1.txn.heldLocks()).isEmpty();
    }

    @Test
    @DisplayName("the decision waits for both its own 'P' executing and the vote, whichever comes first")
    void decisionNeedsBothInputs() {
        Payload.Accept voteFirst = beginTransfer();
        assertThat(n1.deliver(N4, prepared(voteFirst))).isEmpty();
        Payload.Accept c = only(broadcasts(prepareExecuted(voteFirst), Payload.Accept.class));
        assertThat(c.phase()).isEqualTo(Phase.COMMIT);
        assertThat(c.seq()).isEqualTo(voteFirst.seq());

        Payload.Accept executedFirst = beginTransfer();
        assertThat(prepareExecuted(executedFirst)).isEmpty();
        Payload.Accept c2 = only(broadcasts(n1.deliver(N4, prepared(executedFirst)), Payload.Accept.class));
        assertThat(c2.phase()).isEqualTo(Phase.COMMIT);
        assertThat(c2.seq()).isEqualTo(executedFirst.seq());
    }

    @Test
    @DisplayName("YES: 'C' at the 'P''s seq; once it executes N1 is free and c2 is told, and once c2 ACKs the client hears COMMITTED")
    void commitPath() {
        Payload.Accept p = beginTransfer();
        prepareExecuted(p);
        Payload.Accept c = only(broadcasts(n1.deliver(N4, prepared(p)), Payload.Accept.class));

        assertThat(c.value().client()).as("executing this row ends the request: the session goes with it").isEqualTo(p.value().client());
        assertThat(c.value().origin()).isNull();
        assertThat(c.value().resolved().deltas()).as("it applies its 'P''s deltas, and has none of its own").isEmpty();
        assertThat(n1.txn.heldLocks()).as("held until the 'C' executes").containsOnlyKeys(5);

        List<Action> out = coordinator.onOutcomeExecuted(c.seq(), Phase.COMMIT, c.value());
        assertThat(replies(out)).as("not yet: N2 does not show the payment until c2's 'C' executes").isEmpty();
        Action.Broadcast commit = only(broadcastActions(out, Payload.TpcCommit.class));
        assertThat(commit.to()).containsExactly(N4, N5, N6);
        assertThat(n1.txn.heldLocks()).isEmpty();

        TxnId txn = txnOf(p);
        assertThat(coordinator.activeTxns()).as("until c2 has executed its 'C' too").containsExactly(txn);
        List<Action> acked = n1.deliver(N4, new Payload.TpcAck(header(N4), txn, TxnOutcome.COMMITTED));
        assertThat(only(replies(acked)).outcome()).isEqualTo(Outcome.COMMITTED);
        assertThat(coordinator.activeTxns()).isEmpty();
        assertThat(n1.deliver(N4, new Payload.TpcAck(header(N4), txn, TxnOutcome.COMMITTED)))
                .as("a second ACK answers nobody twice").isEmpty();
    }

    @Test
    @DisplayName("4.4: TPC_COMMIT goes again a full tick after it went, every tick until the ACK, and then the timer stops")
    void commitIsRetriedUntilAcked() {
        List<Action> begun = coordinator.begin(client(), new SendPayment(nextSource++, 150, 3), C1_TO_C2);
        Payload.Accept p = only(broadcasts(begun, Payload.Accept.class));
        TimerId first = tickTimer(begun);
        prepareExecuted(p);
        Payload.Accept c = only(broadcasts(n1.deliver(N4, prepared(p)), Payload.Accept.class));
        assertThat(coordinator.onOutcomeExecuted(c.seq(), Phase.COMMIT, c.value()))
                .as("the tick armed at begin is still running").noneMatch(a -> a instanceof Action.SetTimer);

        List<Action> tick1 = tick(first);
        assertThat(broadcasts(tick1, Payload.TpcCommit.class)).as("sent just before this tick: not yet").isEmpty();
        TimerId second = tickTimer(tick1);

        List<Action> tick2 = tick(second);
        assertThat(only(broadcastActions(tick2, Payload.TpcCommit.class)).to()).containsExactly(N4, N5, N6);
        assertThat(tick(first)).as("a stale firing changes nothing").isEmpty();

        n1.deliver(N4, new Payload.TpcAck(header(N4), txnOf(p), TxnOutcome.COMMITTED));
        assertThat(tick(tickTimer(tick2))).as("nothing held: no resend, and no re-arm").isEmpty();
    }

    @Test
    @DisplayName("4.5: no vote within twoPCPrepareMs is an ABORT; c2 is told with TPC_ABORT until it ACKs, and a late YES changes nothing")
    void silentParticipantTimesOut() {
        List<Action> begun = coordinator.begin(client(), new SendPayment(nextSource++, 150, 3), C1_TO_C2);
        Payload.Accept p = only(broadcasts(begun, Payload.Accept.class));
        prepareExecuted(p);

        TimerId timer = tickTimer(begun);
        for (int i = 0; i < voteTimeoutTicks(); i++) {
            List<Action> waiting = tick(timer);
            assertThat(broadcasts(waiting, Payload.Accept.class)).as("tick %d: still inside twoPCPrepareMs", i + 1).isEmpty();
            timer = tickTimer(waiting);
        }
        List<Action> timedOut = tick(timer);
        Payload.Accept a = only(broadcasts(timedOut, Payload.Accept.class));
        assertThat(a.phase()).isEqualTo(Phase.ABORT);
        assertThat(a.seq()).isEqualTo(p.seq());
        assertThat(n1.deliver(N4, prepared(p))).as("the YES lost the race").isEmpty();

        List<Action> out = coordinator.onOutcomeExecuted(a.seq(), Phase.ABORT, a.value());
        assertThat(only(replies(out)).outcome()).isEqualTo(Outcome.ABORTED_CONTENDED);
        assertThat(only(broadcastActions(out, Payload.TpcAbort.class)).to())
                .as("c2 may have prepared: its YES may be the message that was lost").containsExactly(N4, N5, N6);
        assertThat(n1.txn.heldLocks()).isEmpty();

        TimerId resend = tickTimer(tick(tickTimer(timedOut)));
        assertThat(broadcasts(tick(resend), Payload.TpcAbort.class)).as("re-sent until ACKed").hasSize(1);
        n1.deliver(N4, new Payload.TpcAck(header(N4), txnOf(p), TxnOutcome.ABORTED));
        assertThat(coordinator.activeTxns()).isEmpty();
    }

    @Test
    @DisplayName("4.5: once the vote is in, no timeout: the wait is for c1's own 'P', and only c1 could decide anyway")
    void noTimeoutOnceVoted() {
        List<Action> begun = coordinator.begin(client(), new SendPayment(nextSource++, 150, 3), C1_TO_C2);
        Payload.Accept p = only(broadcasts(begun, Payload.Accept.class));
        n1.deliver(N4, prepared(p));

        TimerId timer = tickTimer(begun);
        for (int i = 0; i < voteTimeoutTicks() + 5; i++) {
            List<Action> waiting = tick(timer);
            assertThat(broadcasts(waiting, Payload.Accept.class)).isEmpty();
            timer = tickTimer(waiting);
        }
        assertThat(only(broadcasts(prepareExecuted(p), Payload.Accept.class)).phase()).isEqualTo(Phase.COMMIT);
    }

    @Test
    @DisplayName("4.7 SERIAL: TPC_PREPARE goes only once c1's own 'P' has executed, and no vote is timed out before it")
    void serialSendsPrepareAfterItsOwnPrepare() {
        TwoPcFixtures.Node serial = new TwoPcFixtures.Node(N1, Config.PrepareOrder.SERIAL).lead();
        List<Action> begun = serial.txn.coordinator().begin(client(), new Amalgamate(5, 150), C1_TO_C2);
        Payload.Accept p = only(broadcasts(begun, Payload.Accept.class));
        assertThat(broadcasts(begun, Payload.TpcPrepare.class)).as("c1 has not agreed to its half yet").isEmpty();

        TimerId timer = tickTimer(begun);
        for (int i = 0; i < voteTimeoutTicks() + 5; i++) {
            List<Action> waiting = serial.core.step(new Event.TimerFired(timer));
            assertThat(broadcasts(waiting, Payload.Accept.class)).as("no vote has been asked for").isEmpty();
            timer = tickTimer(waiting);
        }

        List<Action> executed = serial.quorum(N2, p);
        Action.Broadcast prepare = only(broadcastActions(executed, Payload.TpcPrepare.class));
        assertThat(prepare.to()).containsExactly(N4, N5, N6);
        assertThat(((Payload.TpcPrepare) prepare.msg()).deltas()).containsExactly(AccountDelta.add(150, 0, 20));
        assertThat(only(broadcasts(serial.deliver(N4, prepared(p)), Payload.Accept.class)).phase()).isEqualTo(Phase.COMMIT);
    }

    @Test
    @DisplayName("NO: 'A' at the 'P''s seq; ABORTED_CONTENDED only once it executes, and nothing for c2, which holds nothing")
    void abortPath() {
        Payload.Accept p = beginTransfer();
        n1.deliver(N4, new Payload.TpcAbortVote(header(N4), txnOf(p), AbortReason.LOCK_CONFLICT));
        Payload.Accept a = only(broadcasts(prepareExecuted(p), Payload.Accept.class));

        assertThat(a.phase()).isEqualTo(Phase.ABORT);
        assertThat(a.seq()).as("beside the 'P' it cancels").isEqualTo(p.seq());
        assertThat(n1.txn.heldLocks()).as("N1 stays locked until the 'A' has executed").containsOnlyKeys(5);

        List<Action> out = coordinator.onOutcomeExecuted(a.seq(), Phase.ABORT, a.value());
        assertThat(only(replies(out)).outcome()).isEqualTo(Outcome.ABORTED_CONTENDED);
        assertThat(broadcasts(out, Payload.TpcAbort.class)).isEmpty();
        assertThat(n1.txn.heldLocks()).isEmpty();
        assertThat(coordinator.activeTxns()).isEmpty();
    }

    @Test
    @DisplayName("only the first vote counts, and only from a node of c2")
    void firstVoteFromTheParticipantWins() {
        Payload.Accept p = beginTransfer();
        prepareExecuted(p);

        assertThat(n1.deliver(N2, prepared(p))).as("n2 is c1's").isEmpty();
        assertThat(only(broadcasts(n1.deliver(N5, prepared(p)), Payload.Accept.class)).phase()).isEqualTo(Phase.COMMIT);
        assertThat(n1.deliver(N4, prepared(p))).isEmpty();
        assertThat(n1.deliver(N4, new Payload.TpcAbortVote(header(N4), txnOf(p), AbortReason.LOCK_CONFLICT)))
                .as("a NO after the YES decides nothing").isEmpty();
    }

    @Test
    @DisplayName("stepping down forgets every transaction: a late vote finds nothing to decide")
    void stepDownForgetsEverything() {
        Payload.Accept p = beginTransfer();
        prepareExecuted(p);

        Ballot higher = new Ballot(p.ballot().round() + 1, N2);
        n1.deliver(N2, new Payload.Prepare(header(N2), higher, Payload.Prepare.WHOLE_LOG));
        assertThat(n1.paxos.isLeader()).isFalse();

        assertThat(coordinator.activeTxns()).isEmpty();
        assertThat(n1.txn.heldLocks()).isEmpty();
        assertThat(n1.deliver(N4, prepared(p))).isEmpty();
    }

    // ---- harness ----------------------------------------------------------------

    private ClientRef client() {
        return new ClientRef(nextClientId++, 1);
    }

    /** SEND_PAYMENT(N1 -> 150, 3) started on n1, N1 = 5 the first time; returns the ACCEPT of its 'P'. */
    private Payload.Accept beginTransfer() {
        return only(broadcasts(coordinator.begin(client(), new SendPayment(nextSource++, 150, 3), C1_TO_C2),
                Payload.Accept.class));
    }

    /**
     * What execution reports once the 'P' has been applied - and an applied 'P' is chosen, so
     * it is marked committed first: PaxosCore.proposeOutcome refuses an outcome beside a 'P'
     * that is only accepted (bench run 4, ROADMAP 7.4).
     */
    private List<Action> prepareExecuted(Payload.Accept p) {
        n1.storage.markCommitted(p.seq(), p.phase(), p.ballot());
        return coordinator.onPrepareExecuted(p.seq(), p.value());
    }

    /** The TPC_TICK timer {@code actions} arm; fails unless there is exactly one. */
    private static TimerId tickTimer(List<Action> actions) {
        return only(actions.stream()
                .filter(a -> a instanceof Action.SetTimer t && t.timer().kind() == TimerId.Kind.TPC_TICK)
                .map(a -> ((Action.SetTimer) a).timer())
                .toList());
    }

    /** Ticks a vote may take before the timeout: twoPCPrepareMs in heartbeat periods. */
    private int voteTimeoutTicks() {
        return (int) Math.ceilDiv(n1.paxos.timeouts().twoPCPrepareMs(), n1.paxos.timeouts().heartbeatMs());
    }

    /** The timer fires, through ReplicaCore as the driver would deliver it. */
    private List<Action> tick(TimerId timer) {
        return n1.core.step(new Event.TimerFired(timer));
    }

    private static Payload.TpcPrepared prepared(Payload.Accept p) {
        return new Payload.TpcPrepared(header(N4), txnOf(p));
    }

    private static TxnId txnOf(Payload.Accept p) {
        return p.value().resolved().txnId();
    }
}
