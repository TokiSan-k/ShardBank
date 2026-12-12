package io.shardbank.txn;

import io.shardbank.core.op.Balance;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.SendPayment;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Consistency;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.core.types.message.Payload;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static io.shardbank.txn.ShardedSim.C1;
import static io.shardbank.txn.ShardedSim.C2;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * ROADMAP 6.3 and 6.4 end to end, on the sharded simulator: reads that ask for less than
 * LINEARIZABLE, answered by whichever replica they reach - followers included.
 *
 * <p>The same model-free check as LeaseReadSimTest: an account that only ever receives
 * DEPOSIT_CHECKING(+1) only grows, so a read must show at least C + (the deposits this client was
 * told COMMITTED). What changes is who promises that: SESSION does, through the token; EVENTUAL
 * does not, and these tests show it not doing so.
 */
class SessionReadSimTest {

    private static final int SEEDS = 20;
    private static final long C = ShardedSim.INITIAL_CHECKING;
    private static final long SETTLE_MILLIS = 5_000;
    /** The sim's slowest one-way latency: a reply later than this waited for something. */
    private static final long MAX_LATENCY_NANOS = 10_000_000L;

    @Test
    @DisplayName("6.3: one client deposits through the leader and reads SESSION from each c1 replica in turn, 5% of all messages lost - every read shows its own deposits, and none goes back in time")
    void readYourWritesAndMonotonicReads() {
        long reads = 0;
        long waited = 0;
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            String run = "seed " + seed;
            sim.loseMessages(0.05);
            int hot = sim.accountsOf(C1).getFirst();
            List<NodeId> replicas = sim.nodesIn(C1);
            long token = 0;
            long acknowledged = 0;
            long lastSeen = C;
            for (int round = 0; round < 60; round++) {
                Optional<ClientReply> deposit = await(sim, sim.submit(new DepositChecking(hot, 1)), 2_000);
                if (deposit.isPresent() && deposit.get().outcome() == Outcome.COMMITTED) {
                    acknowledged++;
                    token = Math.max(token, deposit.get().seen().get(C1));
                }
                NodeId at = replicas.get(round % replicas.size());
                ClientRef read = sim.submitTo(at, new Balance(hot), Consistency.session(token));
                ClientReply answer = await(sim, read, 4_000).orElseThrow(() -> new AssertionError(
                        run + ": a SESSION read at " + at + " was never answered, trace " + sim.trace()));

                long checking = answer.balance().checking();
                assertThat(checking).as("seed %d round %d at %s: read-your-writes, %d deposits acknowledged",
                        seed, round, at, acknowledged).isGreaterThanOrEqualTo(C + acknowledged);
                assertThat(checking).as("seed %d round %d at %s: monotonic reads", seed, round, at)
                        .isGreaterThanOrEqualTo(lastSeen);
                assertThat(answer.seen().get(C1)).as("the replica had executed as far as the token").isGreaterThanOrEqualTo(token);
                lastSeen = checking;
                token = Math.max(token, answer.seen().get(C1));
                reads++;
                if (sim.latencyNanos(read).orElseThrow() > MAX_LATENCY_NANOS) waited++;
            }
            assertThat(acknowledged).as("seed %d: deposits went through", seed).isPositive();
        }
        System.out.printf("6.3: %d seeds, %d SESSION reads at rotating replicas, %d of them waited for their replica to catch up%n",
                SEEDS, reads, waited);
        assertThat(waited).as("some replica was behind a token, so the rule was exercised").isPositive();
    }

    @Test
    @DisplayName("6.3 across shards: a COMMITTED SEND_PAYMENT's token covers c2, and a c2 follower that missed the 'C' - its cursor already past the 'P' - waits for it, where EVENTUAL shows N2 without the payment")
    void sessionReadWaitsForTheCommitRow() {
        int cursorPastThePrepare = 0;
        int eventualMissedIt = 0;
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            NodeId c2Leader = sim.leadersOf(C2).getFirst();
            List<NodeId> c2Followers = sim.nodesIn(C2).stream().filter(id -> !id.equals(c2Leader)).toList();
            int from = sim.accountsOf(C1).getFirst();
            int to = sim.accountsOf(C2).getFirst();
            // Both copies of the COMMIT for c2's 'C' row are lost: its followers accepted it, so the
            // leader applies it and ACKs, but they only learn it was decided on a later heartbeat.
            sim.drop(c2Leader, msg -> msg instanceof Payload.Commit c && c.phase() == Phase.COMMIT, 2);

            ClientReply paid = await(sim, sim.submit(new SendPayment(from, to, 3)), 3_000)
                    .orElseThrow(() -> new AssertionError("the payment was never answered: " + sim.trace()));
            assertThat(paid.outcome()).isEqualTo(Outcome.COMMITTED);
            assertThat(paid.seen()).as("seed %d: the token covers both clusters", seed).containsKeys(C1, C2);
            long token = paid.seen().get(C2);

            List<ClientRef> session = new ArrayList<>();
            List<ClientRef> eventual = new ArrayList<>();
            for (NodeId follower : c2Followers) {
                assertThat(sim.paxos(follower).hasExecutedThrough(to, token))
                        .as("seed %d: %s has not applied the 'C' yet", seed, follower).isFalse();
                if (sim.storage(follower).lastAppliedSeq() >= token) cursorPastThePrepare++;
                session.add(sim.submitTo(follower, new Balance(to), Consistency.session(token)));
                eventual.add(sim.submitTo(follower, new Balance(to), Consistency.EVENTUAL));
            }
            sim.runForMillis(2_000);

            for (ClientRef read : session) {
                assertThat(sim.reply(read)).as("seed %d: %s answered", seed, read).isPresent();
                assertThat(sim.reply(read).get().balance().checking())
                        .as("seed %d: SESSION at %s shows the payment", seed, sim.repliedBy(read).orElseThrow())
                        .isEqualTo(C + 3);
            }
            for (ClientRef read : eventual) {
                if (sim.reply(read).orElseThrow().balance().checking() == C) eventualMissedIt++;
            }
        }
        System.out.printf("6.3 across shards: %d seeds; %d times a c2 follower's cursor was past the 'P' with its 'C' missing; "
                + "%d EVENTUAL reads showed N2 without the payment%n", SEEDS, cursorPastThePrepare, eventualMissedIt);
        assertThat(cursorPastThePrepare).as("the apply-at-commit case - cursor alone would say yes - happened").isPositive();
        assertThat(eventualMissedIt).as("EVENTUAL shows the price").isPositive();
    }

    @Test
    @DisplayName("6.4 vs 6.3 under a partition: a c1 follower cut off from the rest answers every EVENTUAL read, from a state falling behind; a SESSION read with a newer token waits there until the cut heals")
    void eventualAnswersThroughAPartition() {
        long eventualAnswered = 0;
        long eventualStale = 0;
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            NodeId leader = sim.leadersOf(C1).getFirst();
            List<NodeId> followers = sim.nodesIn(C1).stream().filter(id -> !id.equals(leader)).toList();
            NodeId cutOff = followers.get(0);
            int hot = sim.accountsOf(C1).getFirst();
            sim.cut(cutOff, leader);
            sim.cut(cutOff, followers.get(1));

            List<ClientRef> deposits = new ArrayList<>();
            List<ClientRef> eventual = new ArrayList<>();
            ClientRef session = null;
            long sessionNeeds = 0;
            for (int ms = 0; ms < 2_000; ms++) {
                if (ms % 20 == 0) deposits.add(sim.submit(new DepositChecking(hot, 1)));
                if (ms % 20 == 10) eventual.add(sim.submitTo(cutOff, new Balance(hot), Consistency.EVENTUAL));
                if (ms == 1_000) {
                    long token = 0;
                    for (ClientRef d : deposits) {
                        Optional<ClientReply> r = sim.reply(d);
                        if (r.isPresent() && r.get().outcome() == Outcome.COMMITTED) {
                            token = Math.max(token, r.get().seen().get(C1));
                            sessionNeeds++;
                        }
                    }
                    session = sim.submitTo(cutOff, new Balance(hot), Consistency.session(token));
                }
                sim.runForMillis(1);
            }

            assertThat(sim.reply(session)).as("seed %d: cut off and behind the token, %s answers nothing", seed, cutOff)
                    .isEmpty();
            for (ClientRef read : eventual) {
                ClientReply r = sim.reply(read).orElseThrow(() -> new AssertionError("seed: an EVENTUAL read went unanswered"));
                eventualAnswered++;
                long acknowledgedBefore = acknowledgedBefore(sim, deposits, sim.submittedAtNanos(read));
                if (r.balance().checking() < C + acknowledgedBefore) eventualStale++;
            }

            sim.healCuts();
            sim.runForMillis(3_000);
            assertThat(sim.reply(session)).as("seed %d: healed, %s caught up and answered", seed, cutOff).isPresent();
            assertThat(sim.reply(session).get().balance().checking()).as("seed %d", seed)
                    .isGreaterThanOrEqualTo(C + sessionNeeds);
        }
        System.out.printf("6.4: %d seeds, %d EVENTUAL reads answered by a cut-off replica, %d of them missing a deposit already acknowledged%n",
                SEEDS, eventualAnswered, eventualStale);
        assertThat(eventualStale).as("available, and stale: the price of EVENTUAL").isPositive();
    }

    // ---- helpers ------------------------------------------------------------------

    /** Runs the sim a millisecond at a time until {@code client} has a reply, for at most {@code maxMillis}. */
    private static Optional<ClientReply> await(ShardedSim sim, ClientRef client, long maxMillis) {
        for (long ms = 0; ms < maxMillis && sim.reply(client).isEmpty(); ms++) {
            sim.runForMillis(1);
        }
        return sim.reply(client);
    }

    private static long acknowledgedBefore(ShardedSim sim, List<ClientRef> deposits, long nanos) {
        return deposits.stream()
                .filter(d -> sim.reply(d).filter(r -> r.outcome() == Outcome.COMMITTED).isPresent())
                .filter(d -> sim.repliedAtNanos(d).orElseThrow() <= nanos)
                .count();
    }

    private static ShardedSim started(long seed) {
        ShardedSim sim = new ShardedSim(seed);
        sim.startAll();
        sim.runForMillis(SETTLE_MILLIS);
        assertThat(sim.leadersOf(C1)).as("seed %d: c1 settled", seed).hasSize(1);
        assertThat(sim.leadersOf(C2)).as("seed %d: c2 settled", seed).hasSize(1);
        return sim;
    }
}
