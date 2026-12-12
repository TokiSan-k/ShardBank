package io.shardbank.txn;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.SendPayment;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.Event;
import io.shardbank.core.types.TimerId;
import io.shardbank.core.types.log.AcceptLogEntry;
import io.shardbank.core.types.log.EntryStatus;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.core.types.message.Payload;
import io.shardbank.core.types.message.TxnOutcome;
import io.shardbank.shard.Route;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static io.shardbank.txn.TwoPcFixtures.C1;
import static io.shardbank.txn.TwoPcFixtures.C2;
import static io.shardbank.txn.TwoPcFixtures.N1;
import static io.shardbank.txn.TwoPcFixtures.N2;
import static io.shardbank.txn.TwoPcFixtures.N3;
import static io.shardbank.txn.TwoPcFixtures.N4;
import static io.shardbank.txn.TwoPcFixtures.N5;
import static io.shardbank.txn.TwoPcFixtures.N6;
import static io.shardbank.txn.TwoPcFixtures.broadcastActions;
import static io.shardbank.txn.TwoPcFixtures.broadcasts;
import static io.shardbank.txn.TwoPcFixtures.header;
import static io.shardbank.txn.TwoPcFixtures.only;
import static io.shardbank.txn.TwoPcFixtures.replies;
import static io.shardbank.txn.TwoPcFixtures.sends;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.groups.Tuple.tuple;

/**
 * ROADMAP 4.8: a leader restarts in the middle of a transaction - fresh cores over the same
 * log, which is all a crash leaves - wins the next election, and takes up what its
 * predecessor's memory held. And the coordinator's answers to a participant asking how a
 * transaction ended.
 */
class TwoPcRecoveryTest {

    private static final Route.CrossShard C1_TO_C2 = new Route.CrossShard(C1, C2);
    private static final ClientRef CLIENT = new ClientRef(1, 1);

    // ---- coordinator side ---------------------------------------------------------

    @Test
    @DisplayName("c1's 'P' executed, no vote yet, leader restarts: the new leader aborts it, tells c2, and answers the client")
    void undecidedPrepareIsAborted() {
        TwoPcFixtures.Node n1 = new TwoPcFixtures.Node(N1).lead();
        Payload.Accept p = only(broadcasts(n1.txn.coordinator().begin(CLIENT, new SendPayment(5, 150, 3), C1_TO_C2),
                Payload.Accept.class));
        n1.quorum(N2, p);

        TwoPcFixtures.Node restarted = new TwoPcFixtures.Node(N1, n1.storage).lead();

        Payload.Accept a = only(broadcasts(restarted.elected, Payload.Accept.class));
        assertThat(a.phase()).isEqualTo(Phase.ABORT);
        assertThat(a.seq()).isEqualTo(p.seq());
        assertThat(restarted.txn.heldLocks()).as("N1 held until the outcome").containsOnlyKeys(5);
        assertThat(restarted.txn.onClientRequest(CLIENT, new SendPayment(5, 150, 3)))
                .as("the client's retry is in flight, not a second transaction").isEmpty();

        List<Action> aborted = restarted.quorum(N2, a);
        assertThat(only(replies(aborted)).outcome()).isEqualTo(Outcome.ABORTED_CONTENDED);
        assertThat(only(broadcastActions(aborted, Payload.TpcAbort.class)).to())
                .as("nobody knows what c2 holds").containsExactly(N4, N5, N6);
        assertThat(restarted.txn.heldLocks()).isEmpty();
        assertThat(checking(restarted, 5)).isEqualTo(10);
    }

    @Test
    @DisplayName("c1's 'P' only accepted, leader restarts: the new leader proposes the 'A' once its NEW_VIEW has chosen the 'P', not before")
    void unchosenPrepareIsAbortedOnceChosen() {
        TwoPcFixtures.Node n1 = new TwoPcFixtures.Node(N1).lead();
        Payload.Accept p = only(broadcasts(n1.txn.coordinator().begin(CLIENT, new SendPayment(5, 150, 3), C1_TO_C2),
                Payload.Accept.class));
        // Nobody ACCEPTs it before n1 restarts: the 'P' is in n1's log, and chosen nowhere.

        TwoPcFixtures.Node restarted = new TwoPcFixtures.Node(N1, n1.storage).lead();

        assertThat(broadcasts(restarted.elected, Payload.Accept.class))
                .as("no 'A' beside a 'P' that could still lose its seq").isEmpty();
        assertThat(restarted.txn.heldLocks()).as("N1 held until the outcome").containsOnlyKeys(5);
        Payload.NewView view = only(broadcasts(restarted.elected, Payload.NewView.class));
        Payload.Accept reproposed = new Payload.Accept(header(N1), view.ballot(), p.seq(), Phase.PREPARE, p.value());

        Payload.Accept a = only(broadcasts(restarted.quorum(N2, reproposed), Payload.Accept.class));
        assertThat(a.phase()).as("the 'P' is chosen and has executed: now the 'A'").isEqualTo(Phase.ABORT);
        assertThat(a.seq()).isEqualTo(p.seq());

        List<Action> aborted = restarted.quorum(N2, a);
        assertThat(only(replies(aborted)).outcome()).isEqualTo(Outcome.ABORTED_CONTENDED);
        assertThat(only(broadcastActions(aborted, Payload.TpcAbort.class)).to()).containsExactly(N4, N5, N6);
        assertThat(restarted.txn.heldLocks()).isEmpty();
        assertThat(checking(restarted, 5)).isEqualTo(10);
    }

    /**
     * Bench run 4 (ROADMAP 7.4), replayed on c1's three nodes. In a storm of elections, c2's
     * log ended up with one transaction's 'P' and another's 'A' at seq 2188, chosen on every
     * replica. Storage refuses to execute that pair and execution is in order, so the cluster
     * never got past it. The interleaving:
     * <ol>
     *   <li>n1 leads and proposes X's 'P' at seq 1. Nobody else accepts it.</li>
     *   <li>n3 leads without hearing of X - n2 votes for it - and puts Y's 'P' at seq 1.
     *       Nobody else accepts that either.</li>
     *   <li>n2 leads with n1's vote, so its view holds X's 'P' and no outcome: it recovers X.
     *       It used to propose X's 'A' at once; that ACCEPT reached n3, and nothing else did.</li>
     *   <li>n1 leads with n3's vote. Y's 'P' beats X's - n3's ballot is the higher - and the
     *       merge kept X's 'A', because SOME 'P' was left at seq 1.</li>
     * </ol>
     * Now step 3 waits for X's 'P' to be chosen, so there is no 'A' to strand (and the merge
     * would drop one anyway), and step 4 ends as it should: seq 1 is Y's, Y is aborted (nobody
     * has its vote), and the cluster moves on. On the old code this test fails at step 4, with
     * Y's 'P' and X's 'A' in the view - the pair c2 stopped at.
     */
    @Test
    @DisplayName("bench run 4 replayed: through four elections, no transaction's outcome ends up beside another's 'P'")
    void electionsCannotStrandAnOutcome() {
        TwoPcFixtures.Node n1 = new TwoPcFixtures.Node(N1);
        TwoPcFixtures.Node n2 = new TwoPcFixtures.Node(N2);
        TwoPcFixtures.Node n3 = new TwoPcFixtures.Node(N3);
        ClientRef yClient = new ClientRef(2, 1);

        win(n1, n2);
        Payload.Accept x = only(broadcasts(n1.txn.coordinator().begin(CLIENT, new SendPayment(5, 150, 3), C1_TO_C2),
                Payload.Accept.class));

        win(n3, n2);
        Payload.Accept y = only(broadcasts(n3.txn.coordinator().begin(yClient, new SendPayment(6, 151, 3), C1_TO_C2),
                Payload.Accept.class));
        assertThat(y.seq()).as("n3 never heard of X, so seq 1 looks free to it").isEqualTo(x.seq());

        List<Action> n2Elected = win(new TwoPcFixtures.Node(N2, n2.storage), n1);
        assertThat(only(broadcasts(n2Elected, Payload.NewView.class)).entries())
                .as("n1's vote brought X's 'P' into n2's view")
                .anyMatch(e -> e.phase() == Phase.PREPARE && txnOf(e.value()).equals(txnOf(x)));
        // n2 is cut off from all but n3, and only for its ACCEPTs: whatever outcome it proposed
        // reaches n3, and its NEW_VIEW reaches nobody. Since the fix there is no such outcome.
        for (Payload.Accept outcome : broadcasts(n2Elected, Payload.Accept.class)) {
            n3.deliver(N2, outcome);
        }

        TwoPcFixtures.Node n1Again = new TwoPcFixtures.Node(N1, n1.storage);
        Payload.NewView view = only(broadcasts(win(n1Again, n3), Payload.NewView.class));
        assertThat(view.entries()).extracting(AcceptLogEntry::phase, e -> txnOf(e.value()))
                .as("Y's 'P' won seq 1, and nothing of X's sits beside it")
                .containsExactly(tuple(Phase.PREPARE, txnOf(y)));

        Payload.Accept a = only(broadcasts(roundTrip(n1Again, n3, view), Payload.Accept.class));
        assertThat(a.phase()).isEqualTo(Phase.ABORT);
        assertThat(txnOf(a)).as("Y's own outcome").isEqualTo(txnOf(y));
        List<Action> aborted = roundTrip(n1Again, n3, a);

        assertThat(only(replies(aborted)).client()).isEqualTo(yClient);
        assertThat(only(replies(aborted)).outcome()).isEqualTo(Outcome.ABORTED_CONTENDED);
        assertThat(n1Again.storage.lastAppliedSeq()).isEqualTo(1);
        assertThat(n1Again.storage.logEntry(1, Phase.ABORT).orElseThrow().status())
                .as("the cluster got past seq 1").isEqualTo(EntryStatus.EXECUTED);
        assertThat(n1Again.txn.heldLocks()).isEmpty();
    }

    @Test
    @DisplayName("c1's 'C' already in the log, leader restarts: the new leader proposes nothing new, and the 'C' finishes the job")
    void loggedCommitIsCarriedThrough() {
        TwoPcFixtures.Node n1 = new TwoPcFixtures.Node(N1).lead();
        Payload.Accept p = only(broadcasts(n1.txn.coordinator().begin(CLIENT, new SendPayment(5, 150, 3), C1_TO_C2),
                Payload.Accept.class));
        n1.quorum(N2, p);
        n1.deliver(N4, new Payload.TpcPrepared(header(N4), txnOf(p)));
        // Its 'C' is proposed - in n1's log - but n1 restarts before anyone ACCEPTs it.

        TwoPcFixtures.Node restarted = new TwoPcFixtures.Node(N1, n1.storage).lead();

        assertThat(broadcasts(restarted.elected, Payload.Accept.class)).as("no outcome of its own").isEmpty();
        Payload.NewView view = only(broadcasts(restarted.elected, Payload.NewView.class));
        assertThat(view.entries()).anyMatch(e -> e.seq() == p.seq() && e.phase() == Phase.COMMIT);

        Payload.Accept c = new Payload.Accept(header(N1), view.ballot(), p.seq(), Phase.COMMIT,
                view.entries().stream().filter(e -> e.phase() == Phase.COMMIT).findFirst().orElseThrow().value());
        List<Action> committed = restarted.quorum(N2, c);
        assertThat(replies(committed)).as("owed until c2 ACKs").isEmpty();
        assertThat(broadcasts(committed, Payload.TpcCommit.class)).hasSize(1);
        assertThat(checking(restarted, 5)).isEqualTo(7);
        assertThat(restarted.txn.heldLocks()).isEmpty();
        List<Action> acked = restarted.deliver(N4, new Payload.TpcAck(header(N4), txnOf(p), TxnOutcome.COMMITTED));
        assertThat(only(replies(acked)).outcome()).as("the client the old leader never answered").isEqualTo(Outcome.COMMITTED);
    }

    @Test
    @DisplayName("status answers come from the log: done, still running, never chosen, or not this leader's to say")
    void statusAnswers() {
        TwoPcFixtures.Node n1 = new TwoPcFixtures.Node(N1).lead();
        Payload.Accept done = only(broadcasts(n1.txn.coordinator().begin(CLIENT, new SendPayment(5, 150, 3), C1_TO_C2),
                Payload.Accept.class));
        n1.quorum(N2, done);
        Payload.Accept c = only(broadcasts(n1.deliver(N4, new Payload.TpcPrepared(header(N4), txnOf(done))),
                Payload.Accept.class));
        n1.quorum(N2, c);
        TwoPcFixtures.Node restarted = new TwoPcFixtures.Node(N1, n1.storage).lead();
        Payload.Accept running = only(broadcasts(restarted.txn.coordinator().begin(new ClientRef(2, 1),
                new SendPayment(6, 151, 3), C1_TO_C2), Payload.Accept.class));
        int round = restarted.paxos.currentBallot().round();

        assertThat(status(restarted, txnOf(done))).isEqualTo(TxnOutcome.COMMITTED);
        assertThat(status(restarted, txnOf(running))).isEqualTo(TxnOutcome.UNKNOWN);
        assertThat(status(restarted, TxnId.mint(new Ballot(round - 1, N2), 7)))
                .as("minted under an outbid ballot, and not in the log").isEqualTo(TxnOutcome.ABORTED);
        assertThat(status(restarted, TxnId.mint(new Ballot(round + 1, N2), 7)))
                .as("minted by a newer leader: not ours to say").isEqualTo(TxnOutcome.UNKNOWN);
        assertThat(restarted.deliver(N2, new Payload.TpcStatusReq(header(N2), txnOf(done))))
                .as("only another cluster asks").isEmpty();
    }

    // ---- participant side -----------------------------------------------------------

    @Test
    @DisplayName("c2 voted YES, leader restarts: the new leader says YES again, asks c1 at once, and commits on COMMITTED")
    void inDoubtParticipantAsksAndCommits() {
        TxnId txn = TxnId.mint(new Ballot(1, N1), 0);
        TwoPcFixtures.Node n4 = new TwoPcFixtures.Node(N4).lead();
        Payload.Accept p = only(broadcasts(n4.deliver(N1, prepare(txn)), Payload.Accept.class));
        n4.quorum(N5, p);

        TwoPcFixtures.Node restarted = new TwoPcFixtures.Node(N4, n4.storage).lead();

        assertThat(only(broadcastActions(restarted.elected, Payload.TpcPrepared.class)).to())
                .as("c1 may still be waiting for the vote, and nobody knows which node leads it")
                .containsExactlyElementsOf(TwoPcFixtures.TOPOLOGY.nodesIn(C1));
        assertThat(restarted.txn.heldLocks()).as("N2 held until the outcome").containsOnlyKeys(150);

        List<Action> tick = restarted.core.step(new Event.TimerFired(statusTimer(restarted.elected)));
        assertThat(only(broadcasts(tick, Payload.TpcStatusReq.class)).txnId()).isEqualTo(txn);

        assertThat(restarted.deliver(N2, new Payload.TpcStatusResp(header(N2), txn, TxnOutcome.UNKNOWN)))
                .as("not decided yet: ask again next tick").isEmpty();
        Payload.Accept c = only(broadcasts(restarted.deliver(N2, new Payload.TpcStatusResp(header(N2), txn,
                TxnOutcome.COMMITTED)), Payload.Accept.class));
        assertThat(c.phase()).isEqualTo(Phase.COMMIT);

        List<Action> committed = restarted.quorum(N5, c);
        Action.Send ack = only(sends(committed, Payload.TpcAck.class));
        assertThat(ack.to()).as("to the node that answered").isEqualTo(N2);
        assertThat(checking(restarted, 150)).isEqualTo(13);
        assertThat(restarted.txn.heldLocks()).isEmpty();
    }

    // ---- harness ----------------------------------------------------------------

    /**
     * {@code candidate} starts, waits out its suspicion period, campaigns, and wins with
     * {@code voter}'s real PROMISE, log and all: 2 of 3. A candidate is always a freshly built
     * Node, over a new log or an existing one (a restart). That is the simplest way to make a
     * node campaign on demand, and its log is all the replay turns on.
     */
    private static List<Action> win(TwoPcFixtures.Node candidate, TwoPcFixtures.Node voter) {
        Action.SetTimer suspicion = (Action.SetTimer) candidate.core.start().getFirst();
        candidate.clock.advanceMillis(suspicion.delayMillis());
        Payload.Prepare prepare = only(broadcasts(candidate.core.step(new Event.TimerFired(suspicion.timer())),
                Payload.Prepare.class));
        // Past any promise the voter has made: at its start (6.1), or to a leader it heard.
        voter.clock.advanceMillis(voter.paxos.timeouts().leaseDurationMs() + 1);
        Payload.Promise promise = (Payload.Promise) only(sends(voter.deliver(candidate.id, prepare),
                Payload.Promise.class)).msg();
        List<Action> elected = candidate.deliver(voter.id, promise);
        assertThat(candidate.paxos.isLeader()).as(candidate.id + " wins").isTrue();
        return elected;
    }

    /** {@code msg} from {@code leader} to {@code follower}, and the follower's ACCEPTEDs back: what the leader does next. */
    private static List<Action> roundTrip(TwoPcFixtures.Node leader, TwoPcFixtures.Node follower, Payload msg) {
        List<Action> next = new ArrayList<>();
        for (Action.Send accepted : sends(follower.deliver(leader.id, msg), Payload.Accepted.class)) {
            next.addAll(leader.deliver(follower.id, accepted.msg()));
        }
        return next;
    }

    private static TxnOutcome status(TwoPcFixtures.Node coordinator, TxnId txn) {
        Action.Send answer = only(sends(coordinator.deliver(N4, new Payload.TpcStatusReq(header(N4), txn)),
                Payload.TpcStatusResp.class));
        return ((Payload.TpcStatusResp) answer.msg()).outcome();
    }

    private static TimerId statusTimer(List<Action> actions) {
        return only(actions.stream()
                .filter(a -> a instanceof Action.SetTimer t && t.timer().kind() == TimerId.Kind.TPC_STATUS)
                .map(a -> ((Action.SetTimer) a).timer())
                .toList());
    }

    private static Payload.TpcPrepare prepare(TxnId txn) {
        return new Payload.TpcPrepare(header(N1), txn, TxnType.SEND_PAYMENT, List.of(AccountDelta.add(150, 0, 3)), C1);
    }

    private static TxnId txnOf(Payload.Accept p) {
        return txnOf(p.value());
    }

    private static TxnId txnOf(LogValue value) {
        return value.resolved().txnId();
    }

    private static long checking(TwoPcFixtures.Node node, int account) {
        return node.storage.account(account).orElseThrow().checking();
    }
}
