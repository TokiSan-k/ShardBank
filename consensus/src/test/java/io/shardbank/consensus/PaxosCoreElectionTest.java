package io.shardbank.consensus;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.time.ManualClock;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.TimerId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.AcceptLogEntry;
import io.shardbank.core.types.log.EntryStatus;
import io.shardbank.core.types.log.LogEntry;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.Payload;
import io.shardbank.storage.StorageEngine;
import io.shardbank.storage.exception.StorageException;
import io.shardbank.storage.memory.MemoryStorage;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;

import static io.shardbank.consensus.Fixtures.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * ROADMAP 2.1-2.3 against the core alone: feed events, assert the returned actions and
 * what reached storage (ARCHITECTURE 6). No network, no threads; time is a ManualClock that
 * moves only when a test fires a timer through {@link Fixtures#fire}.
 */
class PaxosCoreElectionTest {

    private final Topology topology = fiveNodes();
    private final ManualClock clock = new ManualClock();

    private PaxosCore core(NodeId id, StorageEngine storage) {
        return new PaxosCore(header(id), topology, storage, clock, TIMEOUTS, NO_JITTER);
    }

    /**
     * A core whose restart promise (6.1) has run out, so it may vote. That promise starts at
     * construction; PaxosCoreLeaseTest pins it, and these tests are about the vote itself.
     */
    private PaxosCore voter(NodeId id, StorageEngine storage) {
        PaxosCore core = core(id, storage);
        clock.advanceMillis(TIMEOUTS.leaseDurationMs());
        return core;
    }

    /** Starts the node and ends its first suspicion period with nothing heard: it campaigns. */
    private List<Action> campaign(PaxosCore core) {
        return Fixtures.campaign(core, clock);
    }

    /** Campaigns and collects promises from {@code voters}; returns the last step's actions. */
    private List<Action> elect(PaxosCore core, NodeId... voters) {
        Ballot ballot = only(broadcasts(campaign(core), Payload.Prepare.class)).ballot();
        List<Action> last = List.of();
        for (NodeId voter : voters) {
            last = core.onMessageRecieved(voter, new Payload.Promise(header(voter), ballot, List.of()));
        }
        return last;
    }

    /** sentAt is a reading of the leader's clock, which a follower only echoes: any value will do. */
    private static Payload.Heartbeat heartbeat(Ballot ballot) {
        return new Payload.Heartbeat(header(ballot.node()), ballot, 0L, 0L);
    }

    private static final class RecordingListener implements ExecutionListener {
        int steppedDown;
        @Override public List<Action> onExecuted(long seq, Phase phase, LogValue value) { return List.of(); }
        @Override public void onSteppedDown() { steppedDown++; }
        @Override public List<Action> onBecameLeader(List<LogEntry> pending) { return List.of(); }
    }

    // =========================================================================
    @Nested
    @DisplayName("2.1 suspicion, backoff and heartbeats")
    class Suspicion {

        @Test
        @DisplayName("every suspicion period is leaderSuspicionMs plus up to half of it again")
        void periodsAreJittered() {
            PaxosCore n3 = new PaxosCore(header(N3), topology, new MemoryStorage(1), clock, TIMEOUTS,
                    new SplittableRandom(7));
            List<Long> periods = new ArrayList<>();
            Action.SetTimer next = timer(n3.start(), TimerId.Kind.SUSPICION);
            for (int i = 0; i < 50; i++) {
                periods.add(next.delayMillis());
                n3.onMessageRecieved(N1, heartbeat(ballot(1, N1)));    // keep it a follower
                next = timer(n3.onTimer(next.timer()), TimerId.Kind.SUSPICION);
            }
            assertThat(periods).allSatisfy(p -> assertThat(p).isBetween(1000L, 1500L));
            assertThat(periods.stream().distinct().count()).as("jitter actually varies").isGreaterThan(10);
        }

        @Test
        @DisplayName("a period with no leader message in it starts a campaign one round above the promise")
        void silenceStartsACampaign() {
            MemoryStorage storage = new MemoryStorage(1);
            PaxosCore n3 = core(N3, storage);

            List<Action> actions = campaign(n3);

            Payload.Prepare prepare = only(broadcasts(actions, Payload.Prepare.class));
            assertThat(prepare.ballot()).isEqualTo(ballot(1, N3));
            assertThat(storage.promisedBallot()).as("voted for itself, durably").isEqualTo(ballot(1, N3));
            assertThat(n3.isCandidate()).isTrue();
            assertThat(timer(actions, TimerId.Kind.SUSPICION).delayMillis()).isEqualTo(1000L);
            Action.Broadcast cast = (Action.Broadcast) actions.stream()
                    .filter(a -> a instanceof Action.Broadcast).findFirst().orElseThrow();
            assertThat(cast.to()).containsExactly(N1, N2, N4, N5);
        }

        @Test
        @DisplayName("hearing the leader once in a period is enough; the next silent period campaigns")
        void theFlagIsReadThenCleared() {
            PaxosCore n3 = core(N3, new MemoryStorage(1));
            Action.SetTimer first = timer(n3.start(), TimerId.Kind.SUSPICION);

            n3.onMessageRecieved(N1, heartbeat(ballot(1, N1)));
            List<Action> quiet = fire(n3, clock, first);
            assertThat(broadcasts(quiet, Payload.Prepare.class)).isEmpty();
            assertThat(n3.leaderHint()).isEqualTo(N1);

            List<Action> silent = fire(n3, clock, timer(quiet, TimerId.Kind.SUSPICION));
            assertThat(only(broadcasts(silent, Payload.Prepare.class)).ballot())
                    .as("above the leader it stopped hearing from")
                    .isEqualTo(ballot(2, N3));
        }

        @Test
        @DisplayName("a heartbeat from a higher leader raises the durable promise")
        void heartbeatRaisesThePromise() {
            MemoryStorage storage = new MemoryStorage(1);
            PaxosCore n3 = core(N3, storage);
            n3.start();

            n3.onMessageRecieved(N5, heartbeat(ballot(7, N5)));

            assertThat(storage.promisedBallot()).isEqualTo(ballot(7, N5));
        }

        @Test
        @DisplayName("a heartbeat from a deposed leader does not count as hearing from the leader")
        void deposedLeaderDoesNotCount() {
            MemoryStorage storage = new MemoryStorage(1);
            storage.promise(ballot(5, N4));
            PaxosCore n3 = core(N3, storage);
            Action.SetTimer first = timer(n3.start(), TimerId.Kind.SUSPICION);

            n3.onMessageRecieved(N1, heartbeat(ballot(2, N1)));
            List<Action> actions = fire(n3, clock, first);

            assertThat(only(broadcasts(actions, Payload.Prepare.class)).ballot()).isEqualTo(ballot(6, N3));
            assertThat(n3.leaderHint()).isNull();
        }

        @Test
        @DisplayName("a PREPARE promised within prepareBackoffMs holds back this node's own campaign")
        void recentPrepareBacksOff() {
            PaxosCore n3 = core(N3, new MemoryStorage(1));
            TimerId suspicion = timer(n3.start(), TimerId.Kind.SUSPICION).timer();
            // start()'s promise (6.1) has run out; the first suspicion period has not.
            clock.advanceMillis(TIMEOUTS.leaseDurationMs());

            List<Action> promised = n3.onMessageRecieved(N2, new Payload.Prepare(header(N2), ballot(1, N2), Payload.Prepare.WHOLE_LOG));
            Action.SetTimer quiet = timer(promised, TimerId.Kind.PREPARE_QUIET);
            assertThat(quiet.delayMillis()).isEqualTo(150L);

            List<Action> heldBack = n3.onTimer(suspicion);
            assertThat(broadcasts(heldBack, Payload.Prepare.class)).as("n2 is already running").isEmpty();

            assertThat(n3.onTimer(quiet.timer())).isEmpty();
            List<Action> campaign = n3.onTimer(timer(heldBack, TimerId.Kind.SUSPICION).timer());
            assertThat(only(broadcasts(campaign, Payload.Prepare.class)).ballot()).isEqualTo(ballot(2, N3));
        }

        @Test
        @DisplayName("a firing from a timer that has since been re-armed does nothing")
        void staleTimersAreIgnored() {
            PaxosCore n3 = core(N3, new MemoryStorage(1));
            TimerId first = timer(n3.start(), TimerId.Kind.SUSPICION).timer();
            n3.onMessageRecieved(N1, heartbeat(ballot(1, N1)));
            n3.onTimer(first);                                   // re-arms: first is now stale

            assertThat(n3.onTimer(first)).isEmpty();
            assertThat(n3.isCandidate()).isFalse();
        }

        @Test
        @DisplayName("the leader heartbeats every heartbeatMs until it steps down, then stops")
        void leaderHeartbeats() {
            PaxosCore n1 = core(N1, new MemoryStorage(1));
            Action.SetTimer beat = timer(elect(n1, N2, N3), TimerId.Kind.HEARTBEAT);
            assertThat(beat.delayMillis()).isEqualTo(250L);

            List<Action> fired = n1.onTimer(beat.timer());
            assertThat(only(broadcasts(fired, Payload.Heartbeat.class)).ballot()).isEqualTo(n1.currentBallot());
            Action.SetTimer again = timer(fired, TimerId.Kind.HEARTBEAT);

            n1.onMessageRecieved(N4, new Payload.Prepare(header(N4), ballot(9, N4), Payload.Prepare.WHOLE_LOG));
            assertThat(n1.onTimer(again.timer())).as("the chain ends with the leadership").isEmpty();
        }

        @Test
        @DisplayName("a leader never suspects itself")
        void leaderDoesNotSuspectItself() {
            PaxosCore n1 = core(N1, new MemoryStorage(1));
            List<Action> prepare = campaign(n1);
            Ballot ballot = only(broadcasts(prepare, Payload.Prepare.class)).ballot();
            n1.onMessageRecieved(N2, new Payload.Promise(header(N2), ballot, List.of()));
            n1.onMessageRecieved(N3, new Payload.Promise(header(N3), ballot, List.of()));

            List<Action> next = n1.onTimer(timer(prepare, TimerId.Kind.SUSPICION).timer());

            assertThat(broadcasts(next, Payload.Prepare.class)).isEmpty();
            assertThat(n1.isLeader()).isTrue();
        }
    }

    // =========================================================================
    @Nested
    @DisplayName("2.2 PREPARE and PROMISE")
    class PrepareAndPromise {

        @Test
        @DisplayName("a higher PREPARE is promised on disk and answered with the whole accept log")
        void higherPrepareIsPromised() {
            MemoryStorage storage = new MemoryStorage(1);
            Ballot old = ballot(1, N1);
            storage.accept(1, Phase.SINGLE, old, deposit(old, 0, 5, 10));
            storage.accept(2, Phase.SINGLE, old, deposit(old, 1, 6, 20));
            PaxosCore n2 = voter(N2, storage);

            List<Action> actions = n2.onMessageRecieved(N3, new Payload.Prepare(header(N3), ballot(2, N3), Payload.Prepare.WHOLE_LOG));

            Action.Send reply = only(sends(actions, Payload.Promise.class));
            assertThat(reply.to()).isEqualTo(N3);
            Payload.Promise promise = (Payload.Promise) reply.msg();
            assertThat(promise.ballot()).isEqualTo(ballot(2, N3));
            assertThat(promise.acceptLog()).containsExactly(
                    new AcceptLogEntry(1, Phase.SINGLE, old, deposit(old, 0, 5, 10)),
                    new AcceptLogEntry(2, Phase.SINGLE, old, deposit(old, 1, 6, 20)));
            assertThat(storage.promisedBallot()).isEqualTo(ballot(2, N3));
        }

        @Test
        @DisplayName("no PROMISE exists unless the promise reached the disk first")
        void promiseIsDurableBeforeTheReply() {
            MemoryStorage refusing = new MemoryStorage(1) {
                @Override public void promise(Ballot ballot) {
                    throw new StorageException("disk full");
                }
            };
            PaxosCore n2 = voter(N2, refusing);

            assertThatThrownBy(() -> n2.onMessageRecieved(N3, new Payload.Prepare(header(N3), ballot(1, N3), Payload.Prepare.WHOLE_LOG)))
                    .isInstanceOf(StorageException.class);
            // Nor did it come away believing it promised: had the in-memory promise moved
            // first, a retried PREPARE would look like a duplicate of a durable promise and
            // be answered without any write at all.
            assertThatThrownBy(() -> n2.onMessageRecieved(N3, new Payload.Prepare(header(N3), ballot(1, N3), Payload.Prepare.WHOLE_LOG)))
                    .isInstanceOf(StorageException.class);
        }

        @Test
        @DisplayName("a lower PREPARE gets silence; a duplicate gets the same PROMISE without a second write")
        void lowerIgnoredDuplicateAnswered() {
            List<Ballot> writes = new ArrayList<>();
            MemoryStorage counting = new MemoryStorage(1) {
                @Override public void promise(Ballot ballot) {
                    writes.add(ballot);
                    super.promise(ballot);
                }
            };
            PaxosCore n2 = voter(N2, counting);
            n2.onMessageRecieved(N4, new Payload.Prepare(header(N4), ballot(3, N4), Payload.Prepare.WHOLE_LOG));

            assertThat(n2.onMessageRecieved(N3, new Payload.Prepare(header(N3), ballot(2, N3), Payload.Prepare.WHOLE_LOG))).isEmpty();
            assertThat(counting.promisedBallot()).isEqualTo(ballot(3, N4));

            List<Action> again = n2.onMessageRecieved(N4, new Payload.Prepare(header(N4), ballot(3, N4), Payload.Prepare.WHOLE_LOG));
            assertThat(only(sends(again, Payload.Promise.class)).to()).isEqualTo(N4);
            assertThat(writes).containsExactly(ballot(3, N4));
        }

        @Test
        @DisplayName("f+1 promises counting its own make a leader; duplicates and other ballots do not count")
        void majorityCountingItself() {
            PaxosCore n1 = core(N1, new MemoryStorage(1));
            Ballot b = only(broadcasts(campaign(n1), Payload.Prepare.class)).ballot();

            n1.onMessageRecieved(N2, new Payload.Promise(header(N2), b, List.of()));
            n1.onMessageRecieved(N2, new Payload.Promise(header(N2), b, List.of()));
            n1.onMessageRecieved(N3, new Payload.Promise(header(N3), ballot(99, N3), List.of()));
            assertThat(n1.isCandidate()).isTrue();
            assertThat(n1.isLeader()).isFalse();

            n1.onMessageRecieved(N3, new Payload.Promise(header(N3), b, List.of()));
            assertThat(n1.isLeader()).isTrue();
            assertThat(n1.isCandidate()).isFalse();
            assertThat(n1.currentBallot()).isEqualTo(b);
            assertThat(n1.leaderHint()).isEqualTo(N1);
        }

        @Test
        @DisplayName("a leader promising a higher PREPARE steps down and tells the layer above")
        void leaderStepsDownOnHigherPrepare() {
            PaxosCore n1 = core(N1, new MemoryStorage(1));
            RecordingListener listener = new RecordingListener();
            n1.setExecutionListener(listener);
            elect(n1, N2, N3);

            List<Action> actions = n1.onMessageRecieved(N4, new Payload.Prepare(header(N4), ballot(5, N4), Payload.Prepare.WHOLE_LOG));

            assertThat(only(sends(actions, Payload.Promise.class)).to()).isEqualTo(N4);
            assertThat(n1.isLeader()).isFalse();
            assertThat(n1.leaderHint()).as("n4 is only a candidate so far").isNull();
            assertThat(listener.steppedDown).isEqualTo(1);
        }

        @Test
        @DisplayName("a candidate that promises a higher ballot abandons its campaign for good")
        void candidateAbandonsCampaign() {
            PaxosCore n1 = core(N1, new MemoryStorage(1));
            Ballot mine = only(broadcasts(campaign(n1), Payload.Prepare.class)).ballot();

            n1.onMessageRecieved(N2, new Payload.Prepare(header(N2), ballot(1, N2), Payload.Prepare.WHOLE_LOG));
            n1.onMessageRecieved(N3, new Payload.Promise(header(N3), mine, List.of()));
            n1.onMessageRecieved(N4, new Payload.Promise(header(N4), mine, List.of()));

            assertThat(n1.isCandidate()).isFalse();
            assertThat(n1.isLeader()).as("late promises for an abandoned ballot count for nothing").isFalse();
        }

        @Test
        @DisplayName("a heartbeat from a higher leader ends a campaign and is followed")
        void heartbeatEndsCampaign() {
            PaxosCore n1 = core(N1, new MemoryStorage(1));
            campaign(n1);

            n1.onMessageRecieved(N5, heartbeat(ballot(4, N5)));

            assertThat(n1.isCandidate()).isFalse();
            assertThat(n1.leaderHint()).isEqualTo(N5);
        }
    }

    // =========================================================================
    @Nested
    @DisplayName("2.3 NEW_VIEW")
    class NewView {

        /**
         * n1 campaigns above (2,n4) and hears from n2 and n3:
         *   seq 1  both have it at (1,n5)                -> kept
         *   seq 2  n2 has vA at (1,n5), n3 vB at (2,n4)  -> vB, the higher ballot
         *   seq 3  nobody                                -> no-op
         *   seq 4  only n3, at (1,n5)                    -> kept: one acceptor was enough
         */
        private final Ballot b1 = ballot(1, N5);
        private final Ballot b2 = ballot(2, N4);
        private final LogValue v1 = deposit(b1, 0, 1, 10);
        private final LogValue vA = deposit(b1, 1, 2, 20);
        private final LogValue vB = deposit(b2, 0, 2, 30);
        private final LogValue v4 = deposit(b1, 3, 4, 40);

        private MemoryStorage storage;
        private PaxosCore n1;
        private Ballot won;
        private List<Action> becameLeader;

        private void electWithHistory() {
            storage = new MemoryStorage(1);
            storage.promise(b2);
            n1 = core(N1, storage);
            won = only(broadcasts(campaign(n1), Payload.Prepare.class)).ballot();
            n1.onMessageRecieved(N2, new Payload.Promise(header(N2), won, List.of(
                    new AcceptLogEntry(1, Phase.SINGLE, b1, v1),
                    new AcceptLogEntry(2, Phase.SINGLE, b1, vA))));
            becameLeader = n1.onMessageRecieved(N3, new Payload.Promise(header(N3), won, List.of(
                    new AcceptLogEntry(1, Phase.SINGLE, b1, v1),
                    new AcceptLogEntry(2, Phase.SINGLE, b2, vB),
                    new AcceptLogEntry(4, Phase.SINGLE, b1, v4))));
        }

        @Test
        @DisplayName("highest ballot wins per slot, holes become no-ops, and everything is re-proposed under the new ballot")
        void mergeRules() {
            electWithHistory();
            assertThat(won).isEqualTo(ballot(3, N1));

            Payload.NewView view = only(broadcasts(becameLeader, Payload.NewView.class));
            assertThat(view.ballot()).isEqualTo(won);
            assertThat(view.entries()).extracting(AcceptLogEntry::seq).containsExactly(1L, 2L, 3L, 4L);
            assertThat(view.entries()).allSatisfy(e -> assertThat(e.ballot()).isEqualTo(won));
            assertThat(view.entries().get(0).value()).isEqualTo(v1);
            assertThat(view.entries().get(1).value()).isEqualTo(vB);
            assertThat(view.entries().get(2).value().resolved().type()).isEqualTo(TxnType.NOOP);
            assertThat(view.entries().get(3).value()).isEqualTo(v4);
        }

        @Test
        @DisplayName("a no-op was sent by no client and carries a txn id from the new ballot")
        void noopShape() {
            electWithHistory();
            LogValue noop = only(broadcasts(becameLeader, Payload.NewView.class)).entries().get(2).value();

            assertThat(noop.origin()).isNull();
            assertThat(noop.client()).isNull();
            assertThat(noop.resolved().deltas()).isEmpty();
            assertThat(noop.resolved().txnId().node()).isEqualTo(N1);
            assertThat(noop.resolved().txnId().ballotRound()).isEqualTo(won.round());
        }

        @Test
        @DisplayName("the leader accepts the view itself before sending it, and proposes after it")
        void leaderAcceptsTheViewFirst() {
            electWithHistory();

            for (long seq = 1; seq <= 4; seq++) {
                LogEntry stored = storage.logEntry(seq, Phase.SINGLE).orElseThrow();
                assertThat(stored.ballot()).isEqualTo(won);
                assertThat(stored.status()).isEqualTo(EntryStatus.ACCEPTED);
            }
            List<Action> next = n1.propose(Phase.SINGLE, deposit(won, 50, 9, 1));
            assertThat(only(broadcasts(next, Payload.Accept.class)).seq()).isEqualTo(5L);
        }

        @Test
        @DisplayName("NEW_VIEW goes to every peer, promised or not, and starts the heartbeat")
        void viewGoesToEveryone() {
            electWithHistory();

            Action.Broadcast cast = (Action.Broadcast) becameLeader.stream()
                    .filter(a -> a instanceof Action.Broadcast b && b.msg() instanceof Payload.NewView)
                    .findFirst().orElseThrow();
            assertThat(cast.to()).containsExactly(N2, N3, N4, N5);
            assertThat(armsTimer(becameLeader, TimerId.Kind.HEARTBEAT)).isTrue();
        }

        @Test
        @DisplayName("a slot this leader already executed is not proposed again, and keeps its value and its EXECUTED status")
        void executedSlotsAreConfirmedNotChanged() {
            MemoryStorage mine = new MemoryStorage(1);
            mine.seedIfEmpty(1, 100, 10, 10);
            Ballot old = ballot(1, N2);
            LogValue done = deposit(old, 0, 7, 5);
            mine.accept(1, Phase.SINGLE, old, done);
            mine.markCommitted(1, Phase.SINGLE, old);
            mine.execute(1, Phase.SINGLE);
            PaxosCore n1 = core(N1, mine);
            Ballot b = only(broadcasts(campaign(n1), Payload.Prepare.class)).ballot();
            n1.onMessageRecieved(N3, new Payload.Promise(header(N3), b, List.of()));
            List<Action> actions = n1.onMessageRecieved(N4, new Payload.Promise(header(N4), b, List.of()));

            // Below the PREPARE's fromSeq since ROADMAP 2.8. An executed slot that IS proposed
            // again - above a 'P' still awaiting its outcome - is in PaxosCoreElectionCostTest.
            Payload.NewView view = only(broadcasts(actions, Payload.NewView.class));
            assertThat(view.entries()).isEmpty();
            assertThat(mine.logEntry(1, Phase.SINGLE).orElseThrow().logValue()).isEqualTo(done);
            assertThat(mine.logEntry(1, Phase.SINGLE).orElseThrow().status()).isEqualTo(EntryStatus.EXECUTED);
            assertThat(mine.account(7).orElseThrow().checking()).as("not applied twice").isEqualTo(15);
        }

        @Test
        @DisplayName("a fresh cluster's first leader sends an empty view and proposes at seq 1")
        void emptyView() {
            PaxosCore n1 = core(N1, new MemoryStorage(1));

            List<Action> actions = elect(n1, N2, N3);

            assertThat(only(broadcasts(actions, Payload.NewView.class)).entries()).isEmpty();
            assertThat(only(broadcasts(n1.propose(Phase.SINGLE, deposit(n1.currentBallot(), 0, 1, 1)),
                    Payload.Accept.class)).seq()).isEqualTo(1L);
        }

        @Test
        @DisplayName("a follower that receives NEW_VIEW follows its sender")
        void followerFollowsTheView() {
            PaxosCore n2 = core(N2, new MemoryStorage(1));
            TimerId suspicion = timer(n2.start(), TimerId.Kind.SUSPICION).timer();

            n2.onMessageRecieved(N1, new Payload.NewView(header(N1), ballot(1, N1), List.of()));

            assertThat(n2.leaderHint()).isEqualTo(N1);
            assertThat(broadcasts(n2.onTimer(suspicion), Payload.Prepare.class)).isEmpty();
        }
    }
}
