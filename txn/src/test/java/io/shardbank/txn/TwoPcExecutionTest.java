package io.shardbank.txn;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.SendPayment;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.AbortReason;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.core.types.message.Payload;
import io.shardbank.core.types.message.TxnOutcome;
import io.shardbank.shard.Route;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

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
 * ROADMAP 4.4: the 2PC halves hear about their rows from execution itself. Each cluster's
 * Paxos round is pushed to a quorum by hand - one peer's ACCEPTED makes 2 of 3 - and what
 * executing the row produces comes out of that same step. c1's leader n1 coordinates, c2's
 * leader n4 participates, and the test carries the messages between them.
 */
class TwoPcExecutionTest {

    private static final Route.CrossShard C1_TO_C2 = new Route.CrossShard(C1, C2);
    private static final ClientRef CLIENT = new ClientRef(1, 1);
    /** For the participant-only tests: what c1's leader n1 would mint. */
    private static final TxnId TXN = TxnId.mint(new Ballot(1, N1), 0);

    private final TwoPcFixtures.Node n1 = new TwoPcFixtures.Node(N1).lead();
    private final TwoPcFixtures.Node n4 = new TwoPcFixtures.Node(N4).lead();

    @Test
    @DisplayName("SEND_PAYMENT(5 -> 150, 3) end to end: each 'C' moves its half, both locks free, one reply once both have")
    void commitEndToEnd() {
        List<Action> begun = n1.txn.coordinator().begin(CLIENT, new SendPayment(5, 150, 3), C1_TO_C2);
        Payload.Accept p1 = only(broadcasts(begun, Payload.Accept.class));
        Payload.TpcPrepare prepare = only(broadcasts(begun, Payload.TpcPrepare.class));

        // c2: the YES comes out of its 'P' executing.
        Payload.Accept p4 = only(broadcasts(n4.deliver(N1, prepare), Payload.Accept.class));
        Payload.TpcPrepared yes = (Payload.TpcPrepared) only(sends(quorum(n4, N5, p4), Payload.TpcPrepared.class)).msg();
        assertThat(checking(n4, 150)).as("a 'P' only holds its deltas").isEqualTo(10);
        assertThat(n4.txn.heldLocks()).as("held until the outcome executes").containsOnlyKeys(150);

        // c1: the vote lands first, so the 'C' is proposed when c1's own 'P' executes.
        assertThat(n1.deliver(N4, yes)).isEmpty();
        List<Action> c1Prepared = quorum(n1, N2, p1);
        assertThat(replies(c1Prepared)).as("the 'P' carries the client, but nothing is decided yet").isEmpty();
        assertThat(n1.txn.heldLocks()).as("held until the outcome executes").containsOnlyKeys(5);
        Payload.Accept c1 = only(broadcasts(c1Prepared, Payload.Accept.class));
        assertThat(c1.phase()).isEqualTo(Phase.COMMIT);

        List<Action> c1Committed = quorum(n1, N2, c1);
        assertThat(replies(c1Committed)).as("N2 does not show it yet").isEmpty();
        assertThat(checking(n1, 5)).isEqualTo(7);
        assertThat(n1.txn.heldLocks()).isEmpty();
        assertThat(n1.storage.clientSession(CLIENT.clientId())).as("written by the 'C'").isPresent();

        // c2 again: TPC_COMMIT -> its 'C' -> the ACK.
        Payload.TpcCommit commit = only(broadcasts(c1Committed, Payload.TpcCommit.class));
        Payload.Accept c4 = only(broadcasts(n4.deliver(N1, commit), Payload.Accept.class));
        Payload.TpcAck ack = (Payload.TpcAck) only(sends(quorum(n4, N5, c4), Payload.TpcAck.class)).msg();
        assertThat(ack.outcome()).isEqualTo(TxnOutcome.COMMITTED);
        assertThat(ack.seq()).as("6.3: the seq c2's 'P' and 'C' share").isEqualTo(p4.seq());
        assertThat(checking(n4, 150)).isEqualTo(13);
        assertThat(n4.txn.heldLocks()).isEmpty();

        ClientReply answered = only(replies(n1.deliver(N4, ack)));
        assertThat(answered.outcome()).as("both halves applied: now the client hears").isEqualTo(Outcome.COMMITTED);
        assertThat(answered.seen()).as("6.3: a seq in each cluster, so the session token covers N1 and N2")
                .isEqualTo(Map.of(C1, p1.seq(), C2, p4.seq()));
        assertThat(n1.txn.coordinator().activeTxns()).isEmpty();
        assertThat(n4.txn.participant().activeTxns()).isEmpty();
    }

    @Test
    @DisplayName("NO: c1's 'A' comes out of its own 'P' executing; N1 never changes, one reply, no session")
    void coordinatorAbortsOnNo() {
        List<Action> begun = n1.txn.coordinator().begin(CLIENT, new SendPayment(5, 150, 3), C1_TO_C2);
        Payload.Accept p1 = only(broadcasts(begun, Payload.Accept.class));
        n1.deliver(N4, new Payload.TpcAbortVote(header(N4), p1.value().resolved().txnId(), AbortReason.LOCK_CONFLICT));

        Payload.Accept a = only(broadcasts(quorum(n1, N2, p1), Payload.Accept.class));
        assertThat(a.phase()).isEqualTo(Phase.ABORT);

        List<Action> aborted = quorum(n1, N2, a);
        assertThat(only(replies(aborted)).outcome()).isEqualTo(Outcome.ABORTED_CONTENDED);
        assertThat(checking(n1, 5)).isEqualTo(10);
        assertThat(n1.txn.heldLocks()).isEmpty();
        assertThat(n1.storage.clientSession(CLIENT.clientId())).as("free to retry with the same timestamp").isEmpty();
    }

    @Test
    @DisplayName("TPC_ABORT after the YES: c2's 'A' executes, N2 never changes, the lock frees, ACK(ABORTED)")
    void participantAborts() {
        Payload.Accept p4 = only(broadcasts(n4.deliver(N1, prepare(TXN)), Payload.Accept.class));
        quorum(n4, N5, p4);

        Payload.Accept a = only(broadcasts(n4.deliver(N1, new Payload.TpcAbort(header(N1), TXN)), Payload.Accept.class));
        List<Action> aborted = quorum(n4, N5, a);

        assertThat(((Payload.TpcAck) only(sends(aborted, Payload.TpcAck.class)).msg()).outcome())
                .isEqualTo(TxnOutcome.ABORTED);
        assertThat(checking(n4, 150)).isEqualTo(10);
        assertThat(n4.txn.heldLocks()).isEmpty();
    }

    @Test
    @DisplayName("4.4: a TPC_COMMIT repeated after c2 finished is answered from its log - the ACK goes again, to whoever asked")
    void repeatedCommitIsAckedFromTheLog() {
        Payload.Accept p4 = only(broadcasts(n4.deliver(N1, prepare(TXN)), Payload.Accept.class));
        quorum(n4, N5, p4);
        Payload.Accept c4 = only(broadcasts(n4.deliver(N1, new Payload.TpcCommit(header(N1), TXN)), Payload.Accept.class));
        quorum(n4, N5, c4);
        assertThat(n4.txn.participant().activeTxns()).as("finished, and forgotten").isEmpty();

        // c1 has a new leader by now, and it is the one retrying.
        Action.Send again = only(sends(n4.deliver(N2, new Payload.TpcCommit(header(N2), TXN)), Payload.TpcAck.class));

        assertThat(again.to()).isEqualTo(N2);
        assertThat(((Payload.TpcAck) again.msg()).outcome()).isEqualTo(TxnOutcome.COMMITTED);
        assertThat(((Payload.TpcAck) again.msg()).seq()).as("6.3: from the log - the cursor, at or past the 'C'")
                .isEqualTo(n4.storage.lastAppliedSeq()).isGreaterThanOrEqualTo(p4.seq());
        assertThat(checking(n4, 150)).as("answered, not applied again").isEqualTo(13);
        assertThat(n4.deliver(N5, new Payload.TpcCommit(header(N5), TXN))).as("n5 is c2's own").isEmpty();
        assertThatThrownBy(() -> n4.deliver(N1, new Payload.TpcAbort(header(N1), TXN)))
                .as("one transaction, one decision").isInstanceOf(IllegalStateException.class);
    }

    @Test
    @DisplayName("a backup of c2 applies the same 'P' and 'C', and its 2PC halves send nothing")
    void backupAppliesSilently() {
        TwoPcFixtures.Node n5 = new TwoPcFixtures.Node(N5);
        Payload.Accept p4 = only(broadcasts(n4.deliver(N1, prepare(TXN)), Payload.Accept.class));
        quorum(n4, N5, p4);
        Payload.Accept c4 = only(broadcasts(n4.deliver(N1, new Payload.TpcCommit(header(N1), TXN)), Payload.Accept.class));
        quorum(n4, N5, c4);

        List<Action> out = new ArrayList<>();
        for (Payload.Accept row : List.of(p4, c4)) {
            out.addAll(n5.deliver(N4, row));
            out.addAll(n5.deliver(N4, new Payload.Commit(header(N4), row.ballot(), row.seq(), row.phase())));
        }

        assertThat(checking(n5, 150)).isEqualTo(13);
        assertThat(out).as("only its ACCEPTEDs to the leader")
                .allMatch(a -> a instanceof Action.Send s && s.msg() instanceof Payload.Accepted);
    }

    // ---- harness ----------------------------------------------------------------

    /** {@code peer}'s ACCEPTED for the row: with the leader's own, 2 of 3 - the row commits and executes. */
    private static List<Action> quorum(TwoPcFixtures.Node leader, NodeId peer, Payload.Accept row) {
        return leader.deliver(peer, new Payload.Accepted(header(peer), row.ballot(), row.seq(), row.phase()));
    }

    private static Payload.TpcPrepare prepare(TxnId txn) {
        return new Payload.TpcPrepare(header(N1), txn, TxnType.SEND_PAYMENT, List.of(AccountDelta.add(150, 0, 3)), C1);
    }

    private static long checking(TwoPcFixtures.Node node, int account) {
        return node.storage.account(account).orElseThrow().checking();
    }
}
