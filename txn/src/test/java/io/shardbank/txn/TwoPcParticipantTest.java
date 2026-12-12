package io.shardbank.txn;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.ResolvedTxn;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.AbortReason;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.core.types.message.Payload;
import io.shardbank.core.types.message.TxnOutcome;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.shardbank.txn.TwoPcFixtures.C1;
import static io.shardbank.txn.TwoPcFixtures.C2;
import static io.shardbank.txn.TwoPcFixtures.N1;
import static io.shardbank.txn.TwoPcFixtures.N2;
import static io.shardbank.txn.TwoPcFixtures.N4;
import static io.shardbank.txn.TwoPcFixtures.N5;
import static io.shardbank.txn.TwoPcFixtures.broadcasts;
import static io.shardbank.txn.TwoPcFixtures.header;
import static io.shardbank.txn.TwoPcFixtures.only;
import static io.shardbank.txn.TwoPcFixtures.replies;
import static io.shardbank.txn.TwoPcFixtures.sends;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * ROADMAP 4.1, participant side, on c2's leader n4. The test plays c1's leader n1: its
 * messages go in through ReplicaCore, and "this row has executed" is reported straight to
 * the participant, so each input can be ordered by hand. TwoPcExecutionTest has the same
 * reports coming from real execution.
 */
class TwoPcParticipantTest {

    /** What c1's leader n1 would mint. */
    private static final TxnId TXN = TxnId.mint(new Ballot(1, N1), 0);
    private static final AccountDelta CREDIT_150 = AccountDelta.add(150, 0, 3);

    private final TwoPcFixtures.Node n4 = new TwoPcFixtures.Node(N4).lead();
    private final TwoPcParticipant participant = n4.txn.participant();

    @Test
    @DisplayName("TPC_PREPARE: N2 locked, the deltas proposed as c2's 'P' exactly as received, and no vote yet")
    void prepareProposesTheDeltasAsReceived() {
        List<Action> out = n4.deliver(N1, prepare(CREDIT_150));

        Payload.Accept p = only(broadcasts(out, Payload.Accept.class));
        assertThat(p.phase()).isEqualTo(Phase.PREPARE);
        assertThat(p.value()).as("no origin and no client: c2 never saw the request")
                .isEqualTo(LogValue.internal(new ResolvedTxn(TXN, TxnType.SEND_PAYMENT, List.of(CREDIT_150), 0)));
        assertThat(sends(out, Payload.class)).as("YES waits for the 'P' to execute").isEmpty();
        assertThat(n4.txn.heldLocks()).containsOnlyKeys(150);
        assertThat(n4.txn.heldLocks().get(150).txnId()).isEqualTo(TXN);
    }

    @Test
    @DisplayName("YES goes to the coordinator node once the 'P' has executed")
    void votesYesOnceThePrepareHasExecuted() {
        Payload.Accept p = only(broadcasts(n4.deliver(N1, prepare(CREDIT_150)), Payload.Accept.class));

        Action.Send yes = only(sends(prepareExecuted(p), Payload.TpcPrepared.class));
        assertThat(yes.to()).isEqualTo(N1);
        assertThat(((Payload.TpcPrepared) yes.msg()).txnId()).isEqualTo(TXN);
    }

    @Test
    @DisplayName("one lock table: N2 held by a single-shard write is a LOCK_CONFLICT NO, and a prepared N2 blocks writes")
    void sharesTheLockTableWithTxnCore() {
        n4.txn.onClientRequest(new ClientRef(1, 1), new DepositChecking(150, 1));
        List<Action> out = n4.deliver(N1, prepare(CREDIT_150));
        assertThat(abortReason(out)).isEqualTo(AbortReason.LOCK_CONFLICT);
        assertThat(broadcasts(out, Payload.Accept.class)).isEmpty();
        assertThat(n4.txn.heldLocks().get(150).type()).as("still the deposit's").isEqualTo(TxnType.DEPOSIT_CHECKING);

        n4.deliver(N1, prepare(TxnId.mint(new Ballot(1, N1), 1), AccountDelta.add(151, 0, 3)));
        assertThat(only(replies(n4.txn.onClientRequest(new ClientRef(2, 1), new DepositChecking(151, 1)))).outcome())
                .isEqualTo(Outcome.ABORTED_CONTENDED);
    }

    @Test
    @DisplayName("a NO that locks nothing: NOT_OWNER for c1's account, INVALID_DELTA for a malformed TPC_PREPARE")
    void refusesWhatItCannotApply() {
        assertThat(abortReason(n4.deliver(N1, prepare(AccountDelta.add(50, 0, 3))))).isEqualTo(AbortReason.NOT_OWNER);
        assertThat(abortReason(n4.deliver(N1, prepare()))).as("no deltas").isEqualTo(AbortReason.INVALID_DELTA);
        assertThat(abortReason(n4.deliver(N1, prepare(AccountDelta.add(999, 0, 3)))))
                .as("an account no cluster has").isEqualTo(AbortReason.INVALID_DELTA);
        assertThat(abortReason(n4.deliver(N1, prepare(AccountDelta.add(150, 0, 3), AccountDelta.add(150, 0, 1)))))
                .as("the same account twice").isEqualTo(AbortReason.INVALID_DELTA);
        assertThat(abortReason(n4.deliver(N1, prepare(AccountDelta.add(150, -11, 0)))))
                .as("S(150) = 10 would go negative").isEqualTo(AbortReason.INVALID_DELTA);
        assertThat(abortReason(n4.deliver(N1, new Payload.TpcPrepare(header(N1), TXN, TxnType.DEPOSIT_CHECKING,
                List.of(CREDIT_150), C1)))).as("a type that never runs 2PC").isEqualTo(AbortReason.INVALID_DELTA);

        assertThat(n4.txn.heldLocks()).isEmpty();
        assertThat(n4.storage.logEntriesBetween(1, Long.MAX_VALUE)).isEmpty();
    }

    @Test
    @DisplayName("only c2's leader acts: a backup that gets the same TPC_PREPARE stays silent")
    void backupsStaySilent() {
        TwoPcFixtures.Node n5 = new TwoPcFixtures.Node(N5);

        assertThat(n5.deliver(N1, prepare(CREDIT_150))).isEmpty();
        assertThat(n5.txn.heldLocks()).isEmpty();
    }

    @Test
    @DisplayName("a TPC_PREPARE from inside c2, or one naming c2 as its own coordinator, is dropped")
    void dropsMisroutedPrepares() {
        assertThat(n4.deliver(N5, prepare(CREDIT_150))).as("n5 is c2's").isEmpty();
        assertThat(n4.deliver(N1, new Payload.TpcPrepare(header(N1), TXN, TxnType.SEND_PAYMENT,
                List.of(CREDIT_150), C2))).as("n1 is not in the cluster it names").isEmpty();
        assertThat(n4.txn.heldLocks()).isEmpty();
    }

    @Test
    @DisplayName("a duplicate TPC_PREPARE gets the first copy's answer: nothing while preparing, YES again once prepared")
    void duplicatePrepare() {
        Payload.Accept p = only(broadcasts(n4.deliver(N1, prepare(CREDIT_150)), Payload.Accept.class));
        assertThat(n4.deliver(N1, prepare(CREDIT_150))).as("no second 'P'").isEmpty();

        prepareExecuted(p);
        assertThat(only(sends(n4.deliver(N1, prepare(CREDIT_150)), Payload.TpcPrepared.class)).to()).isEqualTo(N1);
    }

    @Test
    @DisplayName("TPC_COMMIT: 'C' at the 'P''s seq; once it executes N2 is released and ACK(COMMITTED) goes back")
    void commitPath() {
        Payload.Accept p = preparedTransfer();

        Payload.Accept c = only(broadcasts(n4.deliver(N1, new Payload.TpcCommit(header(N1), TXN)), Payload.Accept.class));
        assertThat(c.phase()).isEqualTo(Phase.COMMIT);
        assertThat(c.seq()).isEqualTo(p.seq());
        assertThat(n4.txn.heldLocks()).as("held until the 'C' executes").containsOnlyKeys(150);

        assertThat(ack(participant.onOutcomeExecuted(c.seq(), Phase.COMMIT, c.value()))).isEqualTo(TxnOutcome.COMMITTED);
        assertThat(n4.txn.heldLocks()).isEmpty();
        assertThat(participant.activeTxns()).isEmpty();
    }

    @Test
    @DisplayName("TPC_ABORT: 'A' at the 'P''s seq; once it executes N2 is released and ACK(ABORTED) goes back")
    void abortPath() {
        Payload.Accept p = preparedTransfer();

        Payload.Accept a = only(broadcasts(n4.deliver(N1, new Payload.TpcAbort(header(N1), TXN)), Payload.Accept.class));
        assertThat(a.phase()).isEqualTo(Phase.ABORT);
        assertThat(a.seq()).isEqualTo(p.seq());
        assertThat(n4.txn.heldLocks()).as("held until the 'A' has executed").containsOnlyKeys(150);

        assertThat(ack(participant.onOutcomeExecuted(a.seq(), Phase.ABORT, a.value()))).isEqualTo(TxnOutcome.ABORTED);
        assertThat(n4.txn.heldLocks()).isEmpty();
    }

    @Test
    @DisplayName("TPC_ABORT before c2's own 'P' executed: no YES is ever sent, and the 'A' follows the 'P'")
    void abortBeforeThePrepareExecuted() {
        Payload.Accept p = only(broadcasts(n4.deliver(N1, prepare(CREDIT_150)), Payload.Accept.class));
        assertThat(n4.deliver(N1, new Payload.TpcAbort(header(N1), TXN))).as("no seq to put the 'A' at yet").isEmpty();

        List<Action> out = prepareExecuted(p);
        assertThat(sends(out, Payload.TpcPrepared.class)).isEmpty();
        Payload.Accept a = only(broadcasts(out, Payload.Accept.class));
        assertThat(a.phase()).isEqualTo(Phase.ABORT);
        assertThat(a.seq()).isEqualTo(p.seq());
    }

    @Test
    @DisplayName("4.5 presumed abort: a TPC_ABORT for a transaction c2 never heard of is ACKed; a TPC_COMMIT is not")
    void presumedAbort() {
        Action.Send ack = only(sends(n4.deliver(N1, new Payload.TpcAbort(header(N1), TXN)), Payload.TpcAck.class));

        assertThat(ack.to()).isEqualTo(N1);
        assertThat(((Payload.TpcAck) ack.msg()).outcome()).isEqualTo(TxnOutcome.ABORTED);
        assertThat(n4.deliver(N1, new Payload.TpcCommit(header(N1), TXN)))
                .as("a commit needs c2's own YES, so one it cannot place stays unanswered").isEmpty();
        assertThat(n4.txn.heldLocks()).isEmpty();
    }

    @Test
    @DisplayName("deciding one transaction both ways fails loudly")
    void contradictoryDecisionsAreABug() {
        preparedTransfer();
        n4.deliver(N1, new Payload.TpcCommit(header(N1), TXN));

        assertThatThrownBy(() -> n4.deliver(N1, new Payload.TpcAbort(header(N1), TXN)))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    @DisplayName("a decision from outside c1, or for a transaction it never prepared, is ignored")
    void ignoresDecisionsItCannotPlace() {
        preparedTransfer();

        assertThat(n4.deliver(N5, new Payload.TpcCommit(header(N5), TXN))).as("n5 is c2's").isEmpty();
        assertThat(n4.deliver(N2, new Payload.TpcCommit(header(N2),
                TxnId.mint(new Ballot(1, N1), 99)))).as("never prepared here").isEmpty();
        assertThat(n4.txn.heldLocks()).containsOnlyKeys(150);
    }

    // ---- harness ----------------------------------------------------------------

    /**
     * What execution reports once c2's 'P' has been applied - and an applied 'P' is chosen, so
     * it is marked committed first: PaxosCore.proposeOutcome refuses an outcome beside a 'P'
     * that is only accepted (bench run 4, ROADMAP 7.4).
     */
    private List<Action> prepareExecuted(Payload.Accept p) {
        n4.storage.markCommitted(p.seq(), p.phase(), p.ballot());
        return participant.onPrepareExecuted(p.seq(), p.value());
    }

    /** Prepared and voted YES; returns the ACCEPT of c2's 'P'. */
    private Payload.Accept preparedTransfer() {
        Payload.Accept p = only(broadcasts(n4.deliver(N1, prepare(CREDIT_150)), Payload.Accept.class));
        prepareExecuted(p);
        return p;
    }

    private static Payload.TpcPrepare prepare(AccountDelta... deltas) {
        return prepare(TXN, deltas);
    }

    private static Payload.TpcPrepare prepare(TxnId txn, AccountDelta... deltas) {
        return new Payload.TpcPrepare(header(N1), txn, TxnType.SEND_PAYMENT, List.of(deltas), C1);
    }

    /** The reason of the one NO in {@code actions}, sent back to n1. */
    private static AbortReason abortReason(List<Action> actions) {
        Action.Send no = only(sends(actions, Payload.TpcAbortVote.class));
        assertThat(no.to()).isEqualTo(N1);
        return ((Payload.TpcAbortVote) no.msg()).reason();
    }

    /** The outcome of the one ACK in {@code actions}, sent back to n1. */
    private static TxnOutcome ack(List<Action> actions) {
        Action.Send ack = only(sends(actions, Payload.TpcAck.class));
        assertThat(ack.to()).isEqualTo(N1);
        return ((Payload.TpcAck) ack.msg()).outcome();
    }
}
