package io.shardbank.consensus;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.ResolvedTxn;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.time.ManualClock;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.TimerId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.AcceptLogEntry;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.core.types.message.Payload;
import io.shardbank.storage.StorageEngine;
import io.shardbank.storage.memory.MemoryStorage;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

import static io.shardbank.consensus.Fixtures.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * ROADMAP 6.1, both halves of a leader lease, and 6.2, the read they are for - against the core
 * alone (M6 steps 4, 5 and 6).
 *
 * <p>The follower's half: a heartbeat it accepts is a promise, timed on its own clock, to vote
 * for no one and campaign for no one until leaseDurationMs after it arrived - and it acks the
 * heartbeat by echoing the leader's sentAt. The leader's half: the lease runs from the sentAt
 * of the newest heartbeat that f followers have all acked, less a margin for drift, and a
 * lease alone does not make a local read correct until the view it took over has executed. The
 * read itself runs at once under a lease, and otherwise waits for the fallback: a heartbeat sent
 * after it arrived, acked by f followers.
 *
 * <p>Five nodes, so f = 2: the leader plus two acks is the f+1 that every rival quorum must meet.
 * The clock starts at a NEGATIVE reading, as a monotonic origin may (Clock, VirtualClock): a
 * deadline left at its default of 0 is then in the future, not safely past, and shows up.
 */
class PaxosCoreLeaseTest {

    private static final long ORIGIN_NANOS = -400_000_000_000L;

    /** leaseDurationMs (500) as a follower times its promise, on its own clock. */
    private static final long LEASE_NANOS = TIMEOUTS.leaseDurationMs() * 1_000_000L;

    /**
     * What the leader may count of it on ITS clock: less twice clockDriftPpm (200 ppm), rounded
     * up - 500 ms x 2 x 200 / 10^6 = 0.2 ms. Written out rather than computed, so that a wrong
     * formula in PaxosCore cannot agree with itself here.
     */
    private static final long LEASE_AFTER_DRIFT_NANOS = 500_000_000L - 200_000L;

    private final ManualClock clock = new ManualClock(ORIGIN_NANOS, 0L);

    private PaxosCore core(NodeId id, StorageEngine storage) {
        return new PaxosCore(header(id), fiveNodes(), storage, clock, TIMEOUTS, NO_JITTER);
    }

    private long now() {
        return clock.monotonicNanos();
    }

    /** Moves the clock forward to {@code nanos}, a reading of this same clock. */
    private void at(long nanos) {
        clock.advanceNanos(nanos - now());
    }

    private static MemoryStorage seeded() {
        MemoryStorage storage = new MemoryStorage(C1.value());
        storage.seedIfEmpty(1, 100, 10, 10);
        return storage;
    }

    /** A campaign's PREPARE, from the node whose ballot it is. */
    private static Payload.Prepare prepare(Ballot ballot) {
        return new Payload.Prepare(header(ballot.node()), ballot, Payload.Prepare.WHOLE_LOG);
    }

    // ---- a leader, for the leader-side groups --------------------------------

    private PaxosCore n1;
    private Action.SetTimer nextBeat;

    /** n1 wins with n2's and n3's promises, n2 reporting {@code n2Log}: 3 of 5. */
    private void elect(MemoryStorage storage, List<AcceptLogEntry> n2Log) {
        n1 = core(N1, storage);
        Ballot b = only(broadcasts(campaign(n1, clock), Payload.Prepare.class)).ballot();
        n1.onMessageRecieved(N2, new Payload.Promise(header(N2), b, n2Log));
        List<Action> won = n1.onMessageRecieved(N3, new Payload.Promise(header(N3), b, List.of()));
        assertThat(n1.isLeader()).isTrue();
        nextBeat = timer(won, TimerId.Kind.HEARTBEAT);
    }

    /** Fires n1's next heartbeat, heartbeatMs after the last one. */
    private Payload.Heartbeat beat() {
        List<Action> fired = fire(n1, clock, nextBeat);
        nextBeat = timer(fired, TimerId.Kind.HEARTBEAT);
        return only(broadcasts(fired, Payload.Heartbeat.class));
    }

    /** {@code from}'s ack echoing {@code echoedSentAt}, and whatever n1 does about it. */
    private List<Action> deliverAck(NodeId from, Ballot ballot, long echoedSentAt) {
        return n1.onMessageRecieved(from, new Payload.HeartbeatAck(header(from), ballot, echoedSentAt));
    }

    private List<Action> deliverAck(NodeId from, Payload.Heartbeat heartbeat) {
        return deliverAck(from, heartbeat.ballot(), heartbeat.sentAtNanos());
    }

    // =========================================================================
    @Nested
    @DisplayName("follower: an accepted heartbeat is a promise (step 4)")
    class FollowerPromise {

        private final Ballot b = ballot(1, N1);

        /** n1's heartbeat. sentAt is a reading of n1's clock: the follower only echoes it. */
        private Payload.Heartbeat heartbeat(Ballot ballot, long sentAt) {
            return new Payload.Heartbeat(header(ballot.node()), ballot, 0L, sentAt);
        }

        @Test
        @DisplayName("it acks the heartbeat to its sender, echoing the leader's own sentAt and ballot")
        void heartbeatIsAcked() {
            PaxosCore n2 = core(N2, new MemoryStorage(1));

            List<Action> actions = n2.onMessageRecieved(N1, heartbeat(b, 123_456_789L));

            Action.Send ack = only(sends(actions, Payload.HeartbeatAck.class));
            assertThat(ack.to()).isEqualTo(N1);
            assertThat(ack.msg()).isEqualTo(new Payload.HeartbeatAck(header(N2), b, 123_456_789L));
        }

        @Test
        @DisplayName("a deposed leader's heartbeat gets no ack and buys no promise")
        void deposedHeartbeatPromisesNothing() {
            MemoryStorage storage = new MemoryStorage(1);
            storage.promise(ballot(5, N4));
            PaxosCore n2 = core(N2, storage);
            clock.advanceNanos(LEASE_NANOS);                // past its restart promise

            assertThat(n2.onMessageRecieved(N1, heartbeat(ballot(2, N1), now()))).isEmpty();

            assertThat(only(sends(n2.onMessageRecieved(N3, prepare(ballot(6, N3))), Payload.Promise.class)).to())
                    .as("a PREPARE straight after is promised: nothing was holding the vote")
                    .isEqualTo(N3);
        }

        @Test
        @DisplayName("no vote until leaseDurationMs after the heartbeat arrived: silent 1 ns before, promised at it")
        void noVoteInsideThePromise() {
            MemoryStorage storage = new MemoryStorage(1);
            PaxosCore n2 = core(N2, storage);
            n2.onMessageRecieved(N1, heartbeat(b, 0L));

            clock.advanceNanos(LEASE_NANOS - 1);
            assertThat(n2.onMessageRecieved(N3, prepare(ballot(2, N3)))).as("silence, not a refusal").isEmpty();
            assertThat(storage.promisedBallot()).as("and nothing written").isEqualTo(b);

            clock.advanceNanos(1);
            assertThat(only(sends(n2.onMessageRecieved(N3, prepare(ballot(2, N3))), Payload.Promise.class)).to())
                    .isEqualTo(N3);
            assertThat(storage.promisedBallot()).isEqualTo(ballot(2, N3));
        }

        @Test
        @DisplayName("each heartbeat starts the promise again, from its own arrival")
        void eachHeartbeatRenewsIt() {
            PaxosCore n2 = core(N2, new MemoryStorage(1));
            n2.onMessageRecieved(N1, heartbeat(b, 0L));
            clock.advanceMillis(400);
            n2.onMessageRecieved(N1, heartbeat(b, 0L));

            clock.advanceMillis(200);                       // 600 ms after the first, 200 after the second
            assertThat(n2.onMessageRecieved(N3, prepare(ballot(2, N3)))).isEmpty();

            clock.advanceMillis(300);                       // 500 after the second
            assertThat(sends(n2.onMessageRecieved(N3, prepare(ballot(2, N3))), Payload.Promise.class)).hasSize(1);
        }

        @Test
        @DisplayName("a restarted node votes for no one for leaseDurationMs: the promise it made before the crash was only in memory")
        void restartPromises() {
            MemoryStorage storage = new MemoryStorage(1);
            storage.promise(b);                             // it was following n1 when it died
            PaxosCore n2 = core(N2, storage);
            n2.start();

            clock.advanceNanos(LEASE_NANOS - 1);
            assertThat(n2.onMessageRecieved(N3, prepare(ballot(2, N3)))).isEmpty();

            clock.advanceNanos(1);
            assertThat(sends(n2.onMessageRecieved(N3, prepare(ballot(2, N3))), Payload.Promise.class)).hasSize(1);
        }

        @Test
        @DisplayName("the restart promise holds from construction: a PREPARE that reaches the core before start() is not answered")
        void restartPromiseNeedsNoStart() {
            // Node once opened its transport before starting the core, so a PREPARE could
            // arrive in between. The promise must not depend on the driver getting that right.
            MemoryStorage storage = new MemoryStorage(1);
            storage.promise(b);                             // it was following n1 when it died
            PaxosCore n2 = core(N2, storage);

            clock.advanceNanos(LEASE_NANOS - 1);
            assertThat(n2.onMessageRecieved(N3, prepare(ballot(2, N3)))).as("silence, not a vote").isEmpty();
            assertThat(storage.promisedBallot()).as("and nothing written").isEqualTo(b);

            clock.advanceNanos(1);
            assertThat(sends(n2.onMessageRecieved(N3, prepare(ballot(2, N3))), Payload.Promise.class)).hasSize(1);
        }

        @Test
        @DisplayName("no campaign inside the promise either - not even a vote for itself on disk")
        void noCampaignInsideThePromise() {
            MemoryStorage storage = new MemoryStorage(1);
            PaxosCore n2 = core(N2, storage);
            Action.SetTimer suspicion = timer(n2.start(), TimerId.Kind.SUSPICION);

            // Fired where start() left the clock. A real period always outlasts the lease
            // (TimeoutConfig refuses otherwise), so this pins the guard itself, not the timeouts.
            List<Action> early = n2.onTimer(suspicion.timer());
            assertThat(broadcasts(early, Payload.Prepare.class)).isEmpty();
            assertThat(n2.isCandidate()).isFalse();
            assertThat(storage.promisedBallot()).isEqualTo(Ballot.NONE);

            List<Action> onTime = fire(n2, clock, timer(early, TimerId.Kind.SUSPICION));
            assertThat(only(broadcasts(onTime, Payload.Prepare.class)).ballot()).isEqualTo(ballot(1, N2));
        }
    }

    // =========================================================================
    @Nested
    @DisplayName("leader: the lease, and when it is enough to read (step 5)")
    class LeaderLease {

        private void ack(NodeId from, Payload.Heartbeat heartbeat) {
            ack(from, heartbeat.ballot(), heartbeat.sentAtNanos());
        }

        private void ack(NodeId from, Ballot ballot, long echoedSentAt) {
            assertThat(deliverAck(from, ballot, echoedSentAt)).as("with no read parked, an ack answers nothing").isEmpty();
        }

        @Test
        @DisplayName("a new leader holds no lease; f-1 acks give it none, the f-th does")
        void fAcksMakeALease() {
            elect(new MemoryStorage(1), List.of());
            assertThat(n1.canServeLeaseRead()).as("elected is not leased").isFalse();

            Payload.Heartbeat hb = beat();
            assertThat(hb.sentAtNanos()).as("stamped from the leader's own clock as it goes").isEqualTo(now());

            ack(N2, hb);
            assertThat(n1.canServeLeaseRead()).as("n1 and n2 are 2 of 5: n3, n4 and n5 could still elect a rival")
                    .isFalse();

            ack(N3, hb);
            assertThat(n1.canServeLeaseRead()).isTrue();
        }

        @Test
        @DisplayName("it runs from the heartbeat's sentAt, not from when the acks came back, less twice the drift")
        void leaseRunsFromSentAt() {
            elect(new MemoryStorage(1), List.of());
            Payload.Heartbeat hb = beat();
            clock.advanceMillis(100);                       // slow acks
            ack(N2, hb);
            ack(N3, hb);

            at(hb.sentAtNanos() + LEASE_AFTER_DRIFT_NANOS - 1);
            assertThat(n1.canServeLeaseRead()).isTrue();

            at(hb.sentAtNanos() + LEASE_AFTER_DRIFT_NANOS);
            assertThat(n1.canServeLeaseRead())
                    .as("0.2 ms short of the followers' promise, in case this clock runs 200 ppm slow and theirs fast")
                    .isFalse();
        }

        @Test
        @DisplayName("the f-th freshest ack sets it: one follower with a newer ack cannot stretch it alone")
        void fthFreshestAck() {
            elect(new MemoryStorage(1), List.of());
            Payload.Heartbeat first = beat();
            Payload.Heartbeat second = beat();
            ack(N2, second);
            ack(N3, first);

            at(first.sentAtNanos() + LEASE_AFTER_DRIFT_NANOS);
            assertThat(n1.canServeLeaseRead()).as("n3 promised only from first").isFalse();

            ack(N4, second);
            assertThat(n1.canServeLeaseRead()).as("n2 and n4 both promised from second").isTrue();
        }

        @Test
        @DisplayName("an ack overtaken by a newer one from the same follower cannot pull the lease back")
        void olderAckDoesNotShrinkIt() {
            elect(new MemoryStorage(1), List.of());
            Payload.Heartbeat first = beat();
            Payload.Heartbeat second = beat();
            ack(N2, second);
            ack(N3, second);
            ack(N2, first);                                 // late out of the network

            at(first.sentAtNanos() + LEASE_AFTER_DRIFT_NANOS);
            assertThat(n1.canServeLeaseRead()).isTrue();
        }

        @Test
        @DisplayName("an ack under any other ballot is a promise to another leadership, and counts for nothing")
        void ackUnderAnotherBallot() {
            MemoryStorage storage = new MemoryStorage(1);
            Ballot earlier = ballot(3, N1);
            storage.promise(earlier);                       // n1 led round 3 before a restart
            elect(storage, List.of());
            assertThat(n1.currentBallot()).isEqualTo(ballot(4, N1));
            Payload.Heartbeat hb = beat();

            ack(N2, earlier, hb.sentAtNanos());
            ack(N3, earlier, hb.sentAtNanos());

            assertThat(n1.canServeLeaseRead()).isFalse();
        }

        @Test
        @DisplayName("a node that is not leading holds no lease, whatever acks reach it")
        void followerIgnoresAcks() {
            PaxosCore n2 = core(N2, new MemoryStorage(1));
            n2.start();

            assertThat(n2.onMessageRecieved(N3, new Payload.HeartbeatAck(header(N3), ballot(1, N2), now()))).isEmpty();
            assertThat(n2.onMessageRecieved(N4, new Payload.HeartbeatAck(header(N4), ballot(1, N2), now()))).isEmpty();

            assertThat(n2.canServeLeaseRead()).isFalse();
        }

        @Test
        @DisplayName("stepping down ends it at once, with time still left on it")
        void stepDownEndsIt() {
            elect(new MemoryStorage(1), List.of());
            Payload.Heartbeat hb = beat();
            ack(N2, hb);
            ack(N3, hb);
            assertThat(n1.canServeLeaseRead()).isTrue();

            n1.onMessageRecieved(N4, prepare(ballot(9, N4)));

            assertThat(n1.isLeader()).isFalse();
            assertThat(n1.canServeLeaseRead()).isFalse();
        }

        @Test
        @DisplayName("a lease is not enough while a view row above the cursor has not run: it may be a write the old leader answered")
        void viewRowsRunFirst() {
            MemoryStorage storage = seeded();
            Ballot old = ballot(1, N5);
            storage.promise(old);
            elect(storage, List.of(new AcceptLogEntry(1, Phase.SINGLE, old, deposit(old, 0, 7, 5))));
            Ballot b = n1.currentBallot();
            Payload.Heartbeat hb = beat();
            ack(N2, hb);
            ack(N3, hb);
            assertThat(n1.canServeLeaseRead()).as("leased, but account 7 may lack a deposit").isFalse();

            n1.onMessageRecieved(N2, new Payload.Accepted(header(N2), b, 1, Phase.SINGLE));
            n1.onMessageRecieved(N3, new Payload.Accepted(header(N3), b, 1, Phase.SINGLE));

            assertThat(storage.lastAppliedSeq()).isEqualTo(1);
            assertThat(n1.canServeLeaseRead()).isTrue();
        }

        @Test
        @DisplayName("nor while the view holds the outcome of a 'P' that already ran here: the cursor is past it, the balance is not")
        void awaitedOutcomeRunsFirst() {
            MemoryStorage storage = seeded();
            Ballot old = ballot(1, N5);
            TxnId txn = TxnId.mint(old, 0);
            LogValue p = LogValue.internal(new ResolvedTxn(txn, TxnType.SEND_PAYMENT,
                    List.of(AccountDelta.add(3, 0, -6)), 0));
            LogValue c = LogValue.internal(new ResolvedTxn(txn, TxnType.SEND_PAYMENT, List.of(), 0));
            storage.promise(old);
            storage.accept(1, Phase.PREPARE, old, p);
            storage.markCommitted(1, Phase.PREPARE, old);
            storage.execute(1, Phase.PREPARE);              // ran here before the old leader died

            elect(storage, List.of(new AcceptLogEntry(1, Phase.PREPARE, old, p),
                    new AcceptLogEntry(1, Phase.COMMIT, old, c)));
            Ballot b = n1.currentBallot();
            Payload.Heartbeat hb = beat();
            ack(N2, hb);
            ack(N3, hb);
            assertThat(storage.lastAppliedSeq()).as("the cursor is already past seq 1").isEqualTo(1);
            assertThat(n1.canServeLeaseRead()).as("account 3 still lacks the 'C''s -6").isFalse();

            n1.onMessageRecieved(N2, new Payload.Accepted(header(N2), b, 1, Phase.COMMIT));
            n1.onMessageRecieved(N3, new Payload.Accepted(header(N3), b, 1, Phase.COMMIT));

            assertThat(storage.account(3).orElseThrow().checking()).isEqualTo(4);
            assertThat(n1.canServeLeaseRead()).isTrue();
        }
    }

    // =========================================================================
    @Nested
    @DisplayName("a linearizable read: at once under the lease, otherwise the fallback (step 6, ROADMAP 6.2)")
    class LinearizableRead {

        /** The ids of the reads that have run, in the order they ran. */
        private final List<Integer> ran = new ArrayList<>();

        /** A read that notes it ran and answers with one reply, so the caller sees what came back. */
        private Supplier<List<Action>> read(int id) {
            return () -> {
                ran.add(id);
                return List.of(new Action.ReplyToClient(new ClientReply(new ClientRef(id, 1), Outcome.COMMITTED,
                        n1.currentBallot(), N1, false)));
            };
        }

        private static List<Integer> answered(List<Action> actions) {
            return actions.stream().filter(a -> a instanceof Action.ReplyToClient)
                    .map(a -> ((Action.ReplyToClient) a).reply().client().clientId()).toList();
        }

        @Test
        @DisplayName("under a lease it runs at once, and its answer comes straight back")
        void underALeaseItRunsAtOnce() {
            elect(new MemoryStorage(1), List.of());
            Payload.Heartbeat hb = beat();
            deliverAck(N2, hb);
            deliverAck(N3, hb);
            assertThat(n1.canServeLeaseRead()).isTrue();

            assertThat(answered(n1.linearizableRead(read(1)))).containsExactly(1);
            assertThat(n1.parkedReadCount()).isZero();
        }

        @Test
        @DisplayName("with no lease it is parked, not refused - and runs once f followers ack a heartbeat sent after it")
        void parkedUntilConfirmed() {
            elect(new MemoryStorage(1), List.of());

            assertThat(n1.linearizableRead(read(1))).as("elected is not leased").isEmpty();
            assertThat(ran).isEmpty();
            assertThat(n1.parkedReadCount()).isEqualTo(1);

            Payload.Heartbeat hb = beat();
            assertThat(deliverAck(N2, hb)).as("n1 and n2 are 2 of 5").isEmpty();
            assertThat(answered(deliverAck(N3, hb))).containsExactly(1);
            assertThat(n1.parkedReadCount()).isZero();
        }

        @Test
        @DisplayName("the confirmation needs no lease: acks too late to lease anything still answer every read that arrived before their heartbeat left")
        void confirmedWithoutALease() {
            elect(new MemoryStorage(1), List.of());
            n1.linearizableRead(read(1));
            Payload.Heartbeat hb = beat();
            n1.linearizableRead(read(2));                   // after hb left: hb proves nothing about it

            clock.advanceMillis(600);                       // past anything hb could lease
            deliverAck(N2, hb);
            List<Action> confirmed = deliverAck(N3, hb);

            assertThat(n1.canServeLeaseRead()).as("no lease").isFalse();
            assertThat(answered(confirmed)).containsExactly(1);
            assertThat(n1.parkedReadCount()).isEqualTo(1);
        }

        @Test
        @DisplayName("acks to a heartbeat sent BEFORE the read arrived prove nothing about it")
        void earlierHeartbeatDoesNotConfirm() {
            elect(new MemoryStorage(1), List.of());
            Payload.Heartbeat before = beat();
            clock.advanceMillis(600);
            n1.linearizableRead(read(1));

            deliverAck(N2, before);
            assertThat(deliverAck(N3, before)).as("a rival may have been elected after it left").isEmpty();
            assertThat(n1.parkedReadCount()).isEqualTo(1);

            Payload.Heartbeat after = beat();
            deliverAck(N2, after);
            assertThat(answered(deliverAck(N3, after))).containsExactly(1);
        }

        @Test
        @DisplayName("nor does one stamped at the same clock reading as the read's arrival: it may have left first")
        void sameReadingDoesNotConfirm() {
            elect(new MemoryStorage(1), List.of());
            Payload.Heartbeat tied = beat();
            n1.linearizableRead(read(1));                   // the clock has not moved since tied left

            clock.advanceMillis(600);                       // too late to lease: only a confirmation could answer it
            deliverAck(N2, tied);
            assertThat(deliverAck(N3, tied)).isEmpty();

            Payload.Heartbeat after = beat();
            deliverAck(N2, after);
            assertThat(answered(deliverAck(N3, after))).containsExactly(1);
        }

        @Test
        @DisplayName("leased and confirmed is still not enough while the view has not run - and the row that finishes it releases the read")
        void waitsForTheView() {
            MemoryStorage storage = seeded();
            Ballot old = ballot(1, N5);
            storage.promise(old);
            elect(storage, List.of(new AcceptLogEntry(1, Phase.SINGLE, old, deposit(old, 0, 7, 5))));
            Ballot b = n1.currentBallot();
            List<Long> seen = new ArrayList<>();
            n1.linearizableRead(() -> {
                seen.add(storage.account(7).orElseThrow().checking());
                return List.of();
            });

            Payload.Heartbeat hb = beat();
            deliverAck(N2, hb);
            deliverAck(N3, hb);
            assertThat(seen).as("account 7 may lack a deposit the old leader answered").isEmpty();

            n1.onMessageRecieved(N2, new Payload.Accepted(header(N2), b, 1, Phase.SINGLE));
            n1.onMessageRecieved(N3, new Payload.Accepted(header(N3), b, 1, Phase.SINGLE));

            assertThat(seen).as("run once seq 1 has, so it reads the deposit").containsExactly(15L);
        }

        @Test
        @DisplayName("stepping down drops every parked read unanswered: a deposed leader's answer IS the stale read")
        void stepDownDropsThem() {
            elect(new MemoryStorage(1), List.of());
            Ballot b = n1.currentBallot();
            n1.linearizableRead(read(1));
            Payload.Heartbeat hb = beat();

            n1.onMessageRecieved(N4, prepare(ballot(9, N4)));
            assertThat(n1.isLeader()).isFalse();
            assertThat(n1.parkedReadCount()).isZero();

            deliverAck(N2, b, hb.sentAtNanos());
            deliverAck(N3, b, hb.sentAtNanos());
            assertThat(ran).isEmpty();
        }

        @Test
        @DisplayName("a read older than clientRequestMs is dropped at the next heartbeat: its client has stopped waiting")
        void oldReadsExpire() {
            elect(new MemoryStorage(1), List.of());
            n1.linearizableRead(read(1));                   // arrives as n1 is elected; no ack ever comes back

            long beats = TIMEOUTS.clientRequestMs() / TIMEOUTS.heartbeatMs();
            for (long i = 1; i < beats; i++) {
                beat();
            }
            assertThat(n1.parkedReadCount()).as("one heartbeat short of clientRequestMs").isEqualTo(1);

            Payload.Heartbeat last = beat();
            assertThat(n1.parkedReadCount()).as("at clientRequestMs").isZero();
            deliverAck(N2, last);
            deliverAck(N3, last);
            assertThat(ran).isEmpty();
        }

        @Test
        @DisplayName("only a leader can be asked: anyone else must forward the read")
        void onlyALeaderReads() {
            PaxosCore n2 = core(N2, new MemoryStorage(1));
            n2.start();

            assertThatThrownBy(() -> n2.linearizableRead(List::of)).isInstanceOf(IllegalStateException.class);
        }
    }
}
