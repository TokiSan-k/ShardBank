package io.shardbank.txn;

import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.Amalgamate;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.SendPayment;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.message.AbortReason;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.core.types.message.Payload;
import io.shardbank.core.types.message.TxnOutcome;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static io.shardbank.txn.TwoPcFixtures.C1;
import static io.shardbank.txn.TwoPcFixtures.N1;
import static io.shardbank.txn.TwoPcFixtures.N2;
import static io.shardbank.txn.TwoPcFixtures.N4;
import static io.shardbank.txn.TwoPcFixtures.broadcasts;
import static io.shardbank.txn.TwoPcFixtures.header;
import static io.shardbank.txn.TwoPcFixtures.only;
import static io.shardbank.txn.TwoPcFixtures.replies;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * ROADMAP 4.4, the entry point: a client's cross-shard request reaches the coordinator
 * through TxnCore, after the duplicate check, and exactly-once holds across the whole 2PC -
 * a retry in flight starts nothing, a retry after a commit gets the cached reply (but only
 * once c2 has ACKed: until then COMMITTED is not true of N2 yet), and a retry after an abort
 * runs again. c1's leader n1 coordinates; the test plays c2.
 */
class TxnCoreCrossShardTest {

    private static final SendPayment PAYMENT = new SendPayment(5, 150, 3);

    private final TwoPcFixtures.Node n1 = new TwoPcFixtures.Node(N1).lead();
    private final ClientRef client = new ClientRef(1, 1);

    @Test
    @DisplayName("a cross-shard SEND_PAYMENT starts 2PC: c1's 'P' and TPC_PREPARE go out, and the client waits")
    void startsTwoPhaseCommit() {
        List<Action> out = request();

        assertThat(only(broadcasts(out, Payload.Accept.class)).value().resolved().deltas()).hasSize(1);
        assertThat(broadcasts(out, Payload.TpcPrepare.class)).hasSize(1);
        assertThat(replies(out)).isEmpty();
        assertThat(n1.txn.heldLocks()).containsOnlyKeys(5);
    }

    @Test
    @DisplayName("a retry while the 2PC is in flight is a duplicate: no second 'P', and no answer yet")
    void retryInFlightStartsNothing() {
        request();

        assertThat(request()).isEmpty();
        assertThat(n1.txn.coordinator().activeTxns()).hasSize(1);
    }

    @Test
    @DisplayName("after c2's ACK, a retry gets the cached COMMITTED and starts nothing")
    void retryAfterCommitIsAnswered() {
        Payload.Accept p = only(broadcasts(request(), Payload.Accept.class));
        n1.deliver(N4, new Payload.TpcPrepared(header(N4), txnOf(p)));
        Payload.Accept c = only(broadcasts(quorum(p), Payload.Accept.class));
        assertThat(replies(quorum(c))).as("the 'C' executed, but c2 has not applied its half yet").isEmpty();
        assertThat(only(replies(ack(p))).outcome()).isEqualTo(Outcome.COMMITTED);

        List<Action> retry = request();

        ClientReply cached = only(replies(retry));
        assertThat(cached.outcome()).isEqualTo(Outcome.COMMITTED);
        assertThat(broadcasts(retry, Payload.Accept.class)).isEmpty();
        assertThat(cached.seen()).as("6.3: the cache keeps no seq - c1's cursor stands in, and c2's is unknown here")
                .isEqualTo(Map.of(C1, n1.storage.lastAppliedSeq()));
    }

    @Test
    @DisplayName("6.3: an ACK that carries no seq leaves c2 out of the COMMITTED's seen, rather than guessing")
    void ackWithoutSeqNamesOnlyC1() {
        Payload.Accept p = only(broadcasts(request(), Payload.Accept.class));
        n1.deliver(N4, new Payload.TpcPrepared(header(N4), txnOf(p)));
        quorum(only(broadcasts(quorum(p), Payload.Accept.class)));

        assertThat(only(replies(ack(p))).seen()).isEqualTo(Map.of(C1, p.seq()));
    }

    @Test
    @DisplayName("a retry between the 'C' and c2's ACK is not answered from the session: COMMITTED waits for the ACK")
    void retryBeforeTheAckWaitsForIt() {
        Payload.Accept p = only(broadcasts(request(), Payload.Accept.class));
        n1.deliver(N4, new Payload.TpcPrepared(header(N4), txnOf(p)));
        Payload.Accept c = only(broadcasts(quorum(p), Payload.Accept.class));
        quorum(c);
        assertThat(n1.storage.clientSession(client.clientId())).as("the 'C' wrote the session")
                .hasValueSatisfying(s -> assertThat(s.lastTs()).isEqualTo(client.timestamp()));

        List<Action> retry = request();

        assertThat(retry).as("no cached answer, and no second transaction").isEmpty();
        assertThat(only(replies(ack(p))).outcome()).isEqualTo(Outcome.COMMITTED);
    }

    @Test
    @DisplayName("after an 'A', the same timestamp runs again: an abort leaves no trace in the session")
    void retryAfterAbortRunsAgain() {
        Payload.Accept p = only(broadcasts(request(), Payload.Accept.class));
        n1.deliver(N4, new Payload.TpcAbortVote(header(N4), txnOf(p), AbortReason.LOCK_CONFLICT));
        Payload.Accept a = only(broadcasts(quorum(p), Payload.Accept.class));
        assertThat(only(replies(quorum(a))).outcome()).isEqualTo(Outcome.ABORTED_CONTENDED);

        Payload.Accept again = only(broadcasts(request(), Payload.Accept.class));

        assertThat(txnOf(again)).isNotEqualTo(txnOf(p));
    }

    @Test
    @DisplayName("insufficient funds is answered at once and leaves nothing in flight, so a retry is answered again")
    void insufficientFundsIsNotInFlight() {
        SendPayment tooMuch = new SendPayment(5, 150, 11);

        assertThat(only(replies(n1.txn.onClientRequest(client, tooMuch))).outcome())
                .isEqualTo(Outcome.ABORTED_INSUFFICIENT_FUNDS);
        assertThat(only(replies(n1.txn.onClientRequest(client, tooMuch))).outcome())
                .as("not swallowed as a duplicate").isEqualTo(Outcome.ABORTED_INSUFFICIENT_FUNDS);
    }

    @Test
    @DisplayName("4.7: a cross-shard AMALGAMATE starts 2PC with M frozen - N1 set to zero in c1's 'P', S + C for c2")
    void amalgamateStartsTwoPhaseCommit() {
        List<Action> out = n1.txn.onClientRequest(client, new Amalgamate(5, 150));

        assertThat(replies(out)).isEmpty();
        assertThat(only(broadcasts(out, Payload.Accept.class)).value().resolved().deltas())
                .containsExactly(AccountDelta.set(5, 0, 0));
        assertThat(only(broadcasts(out, Payload.TpcPrepare.class)).deltas())
                .as("M = S(5) + C(5), already a number").containsExactly(AccountDelta.add(150, 0, 20));
        assertThat(n1.txn.heldLocks()).containsOnlyKeys(5);
    }

    // ---- harness ----------------------------------------------------------------

    private List<Action> request() {
        return n1.txn.onClientRequest(client, PAYMENT);
    }

    /** n2's ACCEPTED for c1's row: 2 of 3, so it commits and executes. */
    private List<Action> quorum(Payload.Accept row) {
        return n1.deliver(N2, new Payload.Accepted(header(N2), row.ballot(), row.seq(), row.phase()));
    }

    /** c2's leader n4: its 'C' for the transaction of {@code p} has executed. */
    private List<Action> ack(Payload.Accept p) {
        return n1.deliver(N4, new Payload.TpcAck(header(N4), txnOf(p), TxnOutcome.COMMITTED));
    }

    private static TxnId txnOf(Payload.Accept p) {
        return p.value().resolved().txnId();
    }
}
