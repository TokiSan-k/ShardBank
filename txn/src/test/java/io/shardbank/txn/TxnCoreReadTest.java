package io.shardbank.txn;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.Balance;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.Operation;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.Event;
import io.shardbank.core.types.TimerId;
import io.shardbank.core.types.log.AccountState;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.core.types.message.Payload;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.SortedMap;

import static io.shardbank.txn.TwoPcFixtures.N1;
import static io.shardbank.txn.TwoPcFixtures.N2;
import static io.shardbank.txn.TwoPcFixtures.Node;
import static io.shardbank.txn.TwoPcFixtures.broadcasts;
import static io.shardbank.txn.TwoPcFixtures.header;
import static io.shardbank.txn.TwoPcFixtures.only;
import static io.shardbank.txn.TwoPcFixtures.replies;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * ROADMAP 6.5 and 6.2 through TxnCore. BALANCE takes no lock at any point of its life - answered
 * at once under the lease, or parked for the fallback - so no write ever waits on a read or
 * aborts because of one (ARCHITECTURE 12.3). And it is answered only when the leader can show its
 * state is current: under a lease, or once a heartbeat sent after it has been acked.
 *
 * <p>c1 = n1..n3 and n1 leads, so one follower's ack is the f = 1 a lease needs. Every account
 * starts at S = 10, C = 10.
 */
class TxnCoreReadTest {

    private final Node n1 = new Node(N1).lead();
    private Action.SetTimer nextBeat = heartbeatTimer(n1.elected);
    private int nextClientId = 1;

    @Test
    @DisplayName("6.5: under a lease, a BALANCE of an account an in-flight deposit holds is answered at once, from executed state, and leaves the lock table as it was")
    void leaseReadIgnoresTheLockTable() {
        leased();
        assertThat(proposes(send(new DepositChecking(7, 5)))).isTrue();
        SortedMap<Integer, LockEntry> before = n1.txn.heldLocks();

        ClientReply reply = only(replies(send(new Balance(7))));

        assertThat(reply.outcome()).isEqualTo(Outcome.COMMITTED);
        assertThat(reply.balance()).as("the deposit has not executed").isEqualTo(new AccountState(7, 10, 10));
        assertThat(n1.txn.heldLocks()).as("still the deposit's lock, and nothing else").isEqualTo(before);
    }

    @Test
    @DisplayName("6.5: a deposit straight after a BALANCE of the same account is not contended - the read left nothing behind")
    void depositAfterARead() {
        leased();
        assertThat(replies(send(new Balance(7)))).hasSize(1);

        assertThat(proposes(send(new DepositChecking(7, 5)))).isTrue();
    }

    @Test
    @DisplayName("6.5 + 6.2: a parked BALANCE holds nothing while it waits - a deposit on its account proposes and executes - and it answers with the state when it runs")
    void parkedReadHoldsNothing() {
        List<Action> read = send(new Balance(7));
        assertThat(replies(read)).as("elected, not yet leased: parked").isEmpty();
        assertThat(n1.paxos.parkedReadCount()).isEqualTo(1);
        assertThat(n1.txn.heldLocks()).isEmpty();

        List<Action> deposit = send(new DepositChecking(7, 5));
        assertThat(proposes(deposit)).as("not ABORTED_CONTENDED").isTrue();
        Payload.Accept accept = only(broadcasts(deposit, Payload.Accept.class));
        assertThat(only(replies(n1.quorum(N2, accept))).balance()).as("the deposit's own reply").isNull();
        assertThat(n1.paxos.parkedReadCount()).as("executing a write is no lease").isEqualTo(1);

        ClientReply answer = only(replies(ack(beat())));
        assertThat(answer.balance()).as("read when it ran, after the deposit").isEqualTo(new AccountState(7, 10, 15));
    }

    @Test
    @DisplayName("6.2: a leader that steps down drops its parked BALANCE - no answer at all, rather than one the next leader may already have contradicted")
    void steppingDownDropsTheRead() {
        assertThat(replies(send(new Balance(7)))).isEmpty();
        Payload.Heartbeat hb = beat();

        n1.deliver(N2, new Payload.Prepare(header(N2), Ballot.next(n1.paxos.currentBallot(), N2), Payload.Prepare.WHOLE_LOG));
        assertThat(n1.paxos.isLeader()).isFalse();

        assertThat(replies(ack(hb))).isEmpty();
        assertThat(n1.paxos.parkedReadCount()).isZero();
    }

    @Test
    @DisplayName("6.2: a BALANCE that reaches a follower is forwarded to the leader, never read from the follower's own state")
    void followerForwards() {
        Node n2 = new Node(N2);
        n2.core.start();

        List<Action> actions = n2.core.step(new Event.ClientRequest(new ClientRef(1, 1), new Balance(7)));

        assertThat(actions).singleElement().isInstanceOf(Action.SendClientRequestToLeader.class);
    }

    // ---- harness ------------------------------------------------------------------

    private List<Action> send(Operation op) {
        return n1.core.step(new Event.ClientRequest(new ClientRef(nextClientId++, 1), op));
    }

    /** Fires n1's next heartbeat, heartbeatMs after the last, on n1's clock. */
    private Payload.Heartbeat beat() {
        n1.clock.advanceMillis(nextBeat.delayMillis());
        List<Action> fired = n1.core.step(new Event.TimerFired(nextBeat.timer()));
        nextBeat = heartbeatTimer(fired);
        return only(broadcasts(fired, Payload.Heartbeat.class));
    }

    /** n2 acks {@code hb} straight away: with n1, f + 1 of three. */
    private List<Action> ack(Payload.Heartbeat hb) {
        return n1.deliver(N2, new Payload.HeartbeatAck(header(N2), hb.ballot(), hb.sentAtNanos()));
    }

    private void leased() {
        ack(beat());
        assertThat(n1.paxos.canServeLeaseRead()).isTrue();
    }

    private static boolean proposes(List<Action> actions) {
        return !broadcasts(actions, Payload.Accept.class).isEmpty();
    }

    private static Action.SetTimer heartbeatTimer(List<Action> actions) {
        return actions.stream()
                .filter(a -> a instanceof Action.SetTimer t && t.timer().kind() == TimerId.Kind.HEARTBEAT)
                .map(Action.SetTimer.class::cast)
                .findFirst().orElseThrow(() -> new AssertionError("no heartbeat armed: " + actions));
    }
}
