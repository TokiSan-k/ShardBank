package io.shardbank.txn;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.Balance;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Consistency;
import io.shardbank.core.types.message.ConsistencyLevel;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.core.types.message.Payload;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.function.Predicate;

import static io.shardbank.txn.ShardedSim.C1;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * ROADMAP 6.5 and 6.6 end to end, on the sharded simulator: c1's leader serves BALANCE under a
 * lease or through the fallback (6.2), while its clock, its followers' clocks and the links
 * between them are made to misbehave.
 *
 * <p>The staleness check needs no model of the system. The hot account only ever receives
 * DEPOSIT_CHECKING(hot, 1), so its checking balance only grows, and a read submitted after k
 * deposits were answered COMMITTED must show at least C + k. A read that shows less missed a
 * write some client had already been told about: the stale read leases exist to prevent.
 */
class LeaseReadSimTest {

    private static final int SEEDS = 20;
    private static final long S = ShardedSim.INITIAL_SAVINGS;
    private static final long C = ShardedSim.INITIAL_CHECKING;
    private static final long SETTLE_MILLIS = 5_000;

    /** The configured clockDriftPpm: the worst the lease's margin is sized for. */
    private static final double DRIFT_PPM = 200;

    /** Every HeartbeatAck a c1 follower sends. */
    private static final Predicate<Payload> C1_ACKS =
            msg -> msg instanceof Payload.HeartbeatAck ack && ack.header().senderClusterId() == C1.value();

    @ParameterizedTest
    @EnumSource(ConsistencyLevel.class)
    @DisplayName("6.5 at every level: BALANCE reads on a hot account change the outcome of no concurrent DEPOSIT_CHECKING - not one deposit - through a lapsed lease and a failover")
    void readsDoNotMoveTheAbortRate(ConsistencyLevel level) {
        int seeds = 10;
        long contended = 0;
        long waitedReads = 0;
        for (long seed = 1; seed <= seeds; seed++) {
            Run without = depositsUnderReads(seed, null);
            Run with = depositsUnderReads(seed, level);

            assertThat(with.depositOutcomes()).as("seed %d: deposit by deposit", seed)
                    .isEqualTo(without.depositOutcomes());
            contended += without.depositOutcomes().stream().filter(o -> o.equals(Outcome.ABORTED_CONTENDED.name())).count();
            waitedReads += with.parkedReads();
        }
        System.out.printf("6.5 %s: %d seeds, %d contended deposits with and without reads, %d reads that waited%n",
                level, seeds, contended, waitedReads);
        assertThat(contended).as("the deposits did contend, so there was an abort rate to move").isPositive();
        if (level == ConsistencyLevel.LINEARIZABLE) {
            assertThat(waitedReads).as("some reads waited for the fallback, not only for the lease").isPositive();
        }
    }

    @Test
    @DisplayName("6.6: clocks skewed to the configured bound, c1's leader cut from one follower and then both - it answers no read once a rival could lead, and no read anywhere returns less than a completed write")
    void partitionedLeaderStopsReadingFirst() {
        long fromOld = 0;
        long parkedAtOld = 0;
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            NodeId old = sim.leadersOf(C1).getFirst();
            Ballot oldBallot = sim.paxos(old).currentBallot();
            List<NodeId> followers = sim.nodesIn(C1).stream().filter(id -> !id.equals(old)).toList();
            NodeId bridge = followers.get(0);
            NodeId far = followers.get(1);
            // The worst case the margin is for: the leader's lease measured on a slow clock,
            // the promises it rests on timed on fast ones.
            sim.setDriftPpm(old, -DRIFT_PPM);
            followers.forEach(id -> sim.setDriftPpm(id, DRIFT_PPM));
            int hot = sim.accountsOf(C1).getFirst();

            List<ClientRef> deposits = new ArrayList<>();
            List<ClientRef> reads = new ArrayList<>();
            int parkedBeforeHeal = 0;
            for (int ms = 0; ms < 9_000; ms++) {
                // far campaigns, and bridge - still hearing old - must refuse it its vote.
                if (ms == 300) sim.cut(old, far);
                // old is alone, and believes it leads.
                if (ms == 3_000) sim.cut(old, bridge);
                if (ms == 8_000) {
                    parkedBeforeHeal = sim.paxos(old).parkedReadCount();
                    sim.healCuts();
                }
                if (ms % 10 == 0) deposits.add(sim.submit(new DepositChecking(hot, 1)));
                if (ms % 5 == 0) reads.add(sim.submitTo(old, new Balance(hot)));
                if (ms % 10 == 5) reads.add(sim.submit(new Balance(hot)));
                sim.runForMillis(1);
            }
            sim.runForMillis(2_000);

            assertNoStaleRead(sim, deposits, reads, seed);

            String run = "seed " + seed;
            ShardedSim.Leadership successor = sim.leaderships().stream()
                    .filter(l -> sim.nodesIn(C1).contains(l.node()) && l.ballot().isGreaterThan(oldBallot))
                    .findFirst().orElseThrow(() -> new AssertionError(run + ": c1 never replaced "
                            + old + ", trace " + sim.trace()));
            long lastAnswerFromOld = reads.stream()
                    .filter(r -> sim.repliedBy(r).equals(Optional.of(old)))
                    .mapToLong(r -> sim.repliedAtNanos(r).orElseThrow())
                    .max().orElseThrow(() -> new AssertionError(run + ": old answered nothing at all"));
            assertThat(lastAnswerFromOld)
                    .as("seed %d: %s's last read answer, against %s leading from %dms", seed, old,
                            successor.node(), successor.sinceNanos() / 1_000_000L)
                    .isLessThan(successor.sinceNanos());

            assertThat(parkedBeforeHeal).as("seed %d: reads still waiting at %s when the cut healed", seed, old)
                    .isPositive();
            assertThat(sim.paxos(old).isLeader()).as("seed %d: healed, %s has heard of %s", seed, old, successor.node())
                    .isFalse();
            assertThat(sim.paxos(old).parkedReadCount()).as("seed %d: and dropped what it held", seed).isZero();
            assertThat(reads.stream().filter(r -> sim.repliedBy(r).isPresent() && !sim.repliedBy(r).equals(Optional.of(old))))
                    .as("seed %d: the new leader answers reads", seed).isNotEmpty();

            fromOld += reads.stream().filter(r -> sim.repliedBy(r).equals(Optional.of(old))).count();
            parkedAtOld += parkedBeforeHeal;
        }
        System.out.printf("6.6 partition: %d seeds, %d reads answered by the old leader before it stopped, %d left waiting at it%n",
                SEEDS, fromOld, parkedAtOld);
    }

    @Test
    @DisplayName("6.6: c1's leader keeps leading but loses every ack for a second - its lease lapses, reads wait instead of being answered, and once acks return every one is answered, none of them stale")
    void fallbackWaitsThenAnswers() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            NodeId leader = sim.leadersOf(C1).getFirst();
            Ballot ballot = sim.paxos(leader).currentBallot();
            int hot = sim.accountsOf(C1).getFirst();
            long ackLossEndsNanos = 0;

            List<ClientRef> deposits = new ArrayList<>();
            List<ClientRef> reads = new ArrayList<>();
            List<ClientRef> lapsed = new ArrayList<>();
            int parkedDuringLoss = 0;
            for (int ms = 0; ms < 3_000; ms++) {
                if (ms == 500) sim.drop(C1_ACKS, Integer.MAX_VALUE);
                if (ms == 1_499) parkedDuringLoss = sim.paxos(leader).parkedReadCount();
                if (ms == 1_500) {
                    sim.stopDropping();
                    ackLossEndsNanos = sim.timeline.nowNanos();
                }
                if (ms % 10 == 0) deposits.add(sim.submit(new DepositChecking(hot, 1)));
                if (ms % 5 == 0) {
                    ClientRef read = sim.submit(new Balance(hot));
                    reads.add(read);
                    // The last ack through was for a heartbeat sent before 500 ms, so its lease
                    // is over by 1000 ms whatever the latencies were.
                    if (ms >= 1_000 && ms < 1_500) lapsed.add(read);
                }
                sim.runForMillis(1);
            }
            sim.runForMillis(1_000);

            assertThat(sim.leadersOf(C1)).as("seed %d: heartbeats still flowed, so nobody campaigned", seed)
                    .containsExactly(leader);
            assertThat(sim.paxos(leader).currentBallot()).as("seed %d", seed).isEqualTo(ballot);
            assertThat(parkedDuringLoss).as("seed %d: the fallback engaged", seed).isPositive();
            for (ClientRef read : lapsed) {
                assertThat(sim.repliedAtNanos(read)).as("seed %d: %s, sent with no lease", seed, read).isPresent();
                assertThat(sim.repliedAtNanos(read).getAsLong())
                        .as("seed %d: %s waited for the acks to come back", seed, read)
                        .isGreaterThanOrEqualTo(ackLossEndsNanos);
            }
            assertThat(reads).as("seed %d: every read answered in the end", seed)
                    .allSatisfy(read -> assertThat(sim.reply(read)).isPresent());
            assertNoStaleRead(sim, deposits, reads, seed);
        }
    }

    // ---- helpers ------------------------------------------------------------------

    /** What 6.5 compares: each deposit's outcome in submission order, and how many reads the fallback held. */
    private record Run(List<String> depositOutcomes, long parkedReads) {}

    /**
     * Four seconds of DEPOSIT_CHECKING(hot, 1), one in six milliseconds on average, on a schedule
     * drawn from the seed alone - so it is the same with reads or without. c1's acks are lost
     * for a second, which lapses the lease, and then its leader dies, which gives a new one with
     * no lease. With a {@code level}, one BALANCE(hot) at that level arrives every millisecond on
     * top, at the leader - where the locks are - submitted without touching the network's random
     * stream (ShardedSim.submitWithoutDrawing). A SESSION read carries no token: a fresh client.
     */
    private static Run depositsUnderReads(long seed, ConsistencyLevel level) {
        boolean withReads = level != null;
        ShardedSim sim = started(seed);
        NodeId leader = sim.leadersOf(C1).getFirst();
        int hot = sim.accountsOf(C1).getFirst();
        Random schedule = new Random(seed);
        List<ClientRef> deposits = new ArrayList<>();
        List<ClientRef> reads = new ArrayList<>();
        List<Long> readLatencyMillis = new ArrayList<>();
        for (int ms = 0; ms < 4_000; ms++) {
            if (ms == 500) sim.drop(C1_ACKS, 8);
            if (ms == 2_000) sim.crash(leader);
            if (schedule.nextInt(6) == 0) deposits.add(sim.submit(new DepositChecking(hot, 1)));
            if (withReads) {
                long latency = 1 + ms % 5;
                reads.add(sim.submitWithoutDrawing(new Balance(hot), latency, Consistency.of(level)));
                readLatencyMillis.add(latency);
            }
            sim.runForMillis(1);
        }
        sim.runForMillis(3_000);

        List<String> outcomes = deposits.stream()
                .map(d -> sim.reply(d).map(r -> r.outcome().name()).orElse("no reply"))
                .toList();
        long parked = 0;
        for (int i = 0; i < reads.size(); i++) {
            long waited = sim.latencyNanos(reads.get(i)).orElse(0L);
            if (waited > readLatencyMillis.get(i) * 1_000_000L) parked++;
        }
        return new Run(outcomes, parked);
    }

    /**
     * Each answered read shows at least C + (deposits answered COMMITTED by the time the read was
     * sent), and savings untouched. Deposits that were never answered may or may not have run:
     * the bound ignores them, and the account only grows, so they cannot make a correct read fail.
     */
    private static void assertNoStaleRead(ShardedSim sim, List<ClientRef> deposits,
                                          List<ClientRef> reads, long seed) {
        List<Long> committedAt = new ArrayList<>();
        for (ClientRef deposit : deposits) {
            Optional<ClientReply> reply = sim.reply(deposit);
            if (reply.isPresent() && reply.get().outcome() == Outcome.COMMITTED) {
                committedAt.add(sim.repliedAtNanos(deposit).orElseThrow());
            }
        }
        int answered = 0;
        for (ClientRef read : reads) {
            Optional<ClientReply> reply = sim.reply(read);
            if (reply.isEmpty()) continue;
            answered++;
            long sent = sim.submittedAtNanos(read);
            long completedBefore = committedAt.stream().filter(at -> at <= sent).count();
            assertThat(reply.get().balance().savings()).as("seed %d: %s", seed, read).isEqualTo(S);
            assertThat(reply.get().balance().checking())
                    .as("seed %d: %s from %s, sent at %dms after %d deposits were answered, trace %s", seed, read,
                            sim.repliedBy(read).orElseThrow(), sent / 1_000_000L, completedBefore, sim.trace())
                    .isGreaterThanOrEqualTo(C + completedBefore);
        }
        assertThat(answered).as("seed %d: reads were answered at all", seed).isPositive();
        assertThat(committedAt).as("seed %d: deposits committed at all", seed).isNotEmpty();
    }

    private static ShardedSim started(long seed) {
        ShardedSim sim = new ShardedSim(seed);
        sim.startAll();
        sim.runForMillis(SETTLE_MILLIS);
        assertThat(sim.leadersOf(C1)).as("seed %d: c1 settled", seed).hasSize(1);
        return sim;
    }
}
