package io.shardbank.txn;

import io.shardbank.core.op.Balance;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.Operation;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.Event;
import io.shardbank.core.types.log.AccountState;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Consistency;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.core.types.message.Payload;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.SortedMap;

import static io.shardbank.txn.TwoPcFixtures.C1;
import static io.shardbank.txn.TwoPcFixtures.C2;
import static io.shardbank.txn.TwoPcFixtures.N1;
import static io.shardbank.txn.TwoPcFixtures.N2;
import static io.shardbank.txn.TwoPcFixtures.Node;
import static io.shardbank.txn.TwoPcFixtures.broadcasts;
import static io.shardbank.txn.TwoPcFixtures.header;
import static io.shardbank.txn.TwoPcFixtures.only;
import static io.shardbank.txn.TwoPcFixtures.replies;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * ROADMAP 6.3 and 6.4 through TxnCore: a SESSION or EVENTUAL BALANCE is answered by whichever
 * replica it reaches, follower included - never forwarded - and still takes no lock (6.5).
 *
 * <p>c1 = n1..n3. n1 leads; n2 is a follower that hears from n1 only when a test hands it
 * n1's messages, which is how a lagging replica is made. Every account starts at S = 10, C = 10.
 */
class TxnCoreWeakReadTest {

    private final Node n1 = new Node(N1).lead();
    private final Node n2 = new Node(N2);
    private int nextClientId = 1;

    TxnCoreWeakReadTest() {
        n2.core.start();
    }

    @Test
    @DisplayName("6.4: a follower answers an EVENTUAL BALANCE itself, at once - knowing no leader yet, it names none")
    void followerAnswersEventual() {
        List<Action> actions = send(n2, new Balance(7), Consistency.EVENTUAL);

        ClientReply reply = only(replies(actions));
        assertThat(actions).as("not forwarded").hasSize(1);
        assertThat(reply.outcome()).isEqualTo(Outcome.COMMITTED);
        assertThat(reply.balance()).isEqualTo(new AccountState(7, 10, 10));
        assertThat(reply.leaderHint()).isNull();
        assertThat(reply.ballot()).isNull();
        assertThat(reply.seen()).as("how far n2 had executed: nothing").isEqualTo(Map.of(C1, 0L));
    }

    @Test
    @DisplayName("a follower's answer names the leader it follows, with that leader's ballot, so the client still learns who leads")
    void followerNamesItsLeader() {
        n2.deliver(N1, new Payload.Heartbeat(header(N1), n1.paxos.currentBallot(), 0, 0));

        ClientReply reply = only(replies(send(n2, new Balance(7), Consistency.EVENTUAL)));

        assertThat(reply.leaderHint()).isEqualTo(N1);
        assertThat(reply.ballot()).isEqualTo(n1.paxos.currentBallot());
    }

    @Test
    @DisplayName("6.3 + 6.4 on a lagging follower: EVENTUAL shows the balance from before an answered deposit; SESSION, carrying the deposit's seq, waits for it")
    void readYourWritesAtAFollower() {
        Payload.Accept deposit = only(broadcasts(send(n1, new DepositChecking(7, 5), Consistency.LINEARIZABLE), Payload.Accept.class));
        ClientReply committed = only(replies(n1.quorum(N2, deposit)));
        assertThat(committed.seen()).as("where the deposit executed").isEqualTo(Map.of(C1, deposit.seq()));
        long token = committed.seen().get(C1);

        assertThat(only(replies(send(n2, new Balance(7), Consistency.EVENTUAL))).balance())
                .as("EVENTUAL: what n2 has, which is stale").isEqualTo(new AccountState(7, 10, 10));
        assertThat(send(n2, new Balance(7), Consistency.session(token))).as("SESSION: n2 is behind the token").isEmpty();
        assertThat(n2.paxos.waitingSessionReadCount()).isEqualTo(1);

        n2.deliver(N1, deposit);
        List<Action> caughtUp = n2.deliver(N1, new Payload.Commit(header(N1), deposit.ballot(), deposit.seq(), Phase.SINGLE));

        ClientReply read = only(replies(caughtUp));
        assertThat(read.balance()).as("the client's own deposit").isEqualTo(new AccountState(7, 10, 15));
        assertThat(read.seen()).isEqualTo(Map.of(C1, deposit.seq()));
    }

    @Test
    @DisplayName("a write is linearizable whatever level it asked for: a follower forwards it")
    void writesIgnoreTheLevel() {
        List<Action> actions = send(n2, new DepositChecking(7, 5), Consistency.EVENTUAL);

        assertThat(actions).singleElement().isInstanceOf(Action.SendClientRequestToLeader.class);
    }

    @Test
    @DisplayName("a weak read is checked on the replica that takes it, against that replica's map: a bad account and a foreign one are refused there")
    void followerRefusesLikeTheLeader() {
        ClientReply foreign = only(replies(send(n2, new Balance(150), Consistency.EVENTUAL)));
        ClientReply missing = only(replies(send(n2, new Balance(999), Consistency.session(0))));

        assertThat(foreign.outcome()).isEqualTo(Outcome.WRONG_SHARD);
        assertThat(foreign.wrongShard().owners()).isEqualTo(Map.of(150, C2));
        assertThat(missing.outcome()).isEqualTo(Outcome.INVALID_ARGUMENT);
    }

    @Test
    @DisplayName("6.5 at every level: on the leader, an EVENTUAL read of an account an in-flight deposit holds is answered at once, and a waiting SESSION read holds nothing")
    void weakReadsTakeNoLock() {
        List<Action> deposit = send(n1, new DepositChecking(7, 5), Consistency.LINEARIZABLE);
        assertThat(broadcasts(deposit, Payload.Accept.class)).hasSize(1);
        SortedMap<Integer, LockEntry> held = n1.txn.heldLocks();

        assertThat(only(replies(send(n1, new Balance(7), Consistency.EVENTUAL))).balance())
                .isEqualTo(new AccountState(7, 10, 10));
        assertThat(send(n1, new Balance(7), Consistency.session(99))).as("waits for seq 99").isEmpty();
        assertThat(n1.txn.heldLocks()).as("the deposit's lock, and nothing else").isEqualTo(held);

        Payload.Accept first = only(broadcasts(deposit, Payload.Accept.class));
        n1.quorum(N2, first);
        assertThat(broadcasts(send(n1, new DepositChecking(7, 1), Consistency.LINEARIZABLE), Payload.Accept.class))
                .as("not ABORTED_CONTENDED: the waiting read holds nothing").hasSize(1);
    }

    // ---- harness ------------------------------------------------------------------

    private List<Action> send(Node node, Operation op, Consistency consistency) {
        return node.core.step(new Event.ClientRequest(new ClientRef(nextClientId++, 1), op, consistency));
    }
}
