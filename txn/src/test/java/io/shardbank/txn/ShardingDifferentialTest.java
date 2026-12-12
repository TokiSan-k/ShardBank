package io.shardbank.txn;

import io.shardbank.core.config.Config;
import io.shardbank.core.op.Amalgamate;
import io.shardbank.core.op.Balance;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.Operation;
import io.shardbank.core.op.SendPayment;
import io.shardbank.core.op.TransactSavings;
import io.shardbank.core.op.WriteCheck;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.log.AccountState;
import io.shardbank.core.types.log.LogEntry;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.storage.memory.MemoryStorage;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * ROADMAP 4.10: one seeded stream of operations, run once with all 9000 accounts in one
 * cluster and once over the three-cluster layout, must give the same answer to every
 * operation and leave the same database. With one cluster every operation is single-shard -
 * one Paxos round, the path M1-M3 built and tested - so it is a trivially correct reference
 * for the entire distributed path: routing, 2PC, read-resolution, fees and execution order.
 *
 * <p>Operations go one at a time, and the next is sent only once the system has quieted
 * down. That is what makes "the same answers" well defined: with requests in flight
 * together, no-wait locking aborts different ones on different layouts, and both runs
 * would be right. The concurrent case is the chaos test's (4.9), checked by invariants
 * rather than against a reference.
 */
class ShardingDifferentialTest {

    private static final int SEEDS = 100;
    private static final int OPERATIONS = 60;
    private static final long SETTLE_MILLIS = 5_000;
    private static final long REPLY_WITHIN_MILLIS = 5_000;
    private static final int HOT_ACCOUNTS_PER_RANGE = 4;

    /** What a client can see of a reply: which leader sent it and under what ballot is not part of the answer. */
    private record Answer(Outcome outcome, boolean penaltyApplied, AccountState balance) {}

    private record Run(List<Answer> answers, List<AccountState> accounts, long fees, long crossShard) {}

    @Test
    @DisplayName("4.10: the same operations, one at a time, get the same answers and leave the same database on one cluster as on three")
    void oneClusterAndThreeAgree() {
        long crossShard = 0;
        Map<Outcome, Integer> savingsOutcomes = new EnumMap<>(Outcome.class);
        for (long seed = 1; seed <= SEEDS; seed++) {
            List<Operation> operations = workload(seed);
            Run reference = run(seed, 1, operations);
            Run sharded = run(seed, 3, operations);

            for (int i = 0; i < operations.size(); i++) {
                assertThat(sharded.answers().get(i)).as("seed %d, operation %d: %s", seed, i, operations.get(i))
                        .isEqualTo(reference.answers().get(i));
                if (operations.get(i) instanceof TransactSavings) {
                    savingsOutcomes.merge(reference.answers().get(i).outcome(), 1, Integer::sum);
                }
            }
            assertThat(sharded.accounts()).as("seed %d: every account", seed).isEqualTo(reference.accounts());
            assertThat(sharded.fees()).as("seed %d: fees, summed over the clusters", seed).isEqualTo(reference.fees());
            assertThat(reference.crossShard()).as("seed %d: one cluster never runs 2PC", seed).isZero();
            crossShard += sharded.crossShard();
        }
        System.out.printf("4.10 differential: %d seeds x %d operations, %d of them cross-shard, identical;"
                + " TRANSACT_SAVINGS %s%n", SEEDS, OPERATIONS, crossShard, savingsOutcomes);
        assertThat(crossShard).as("the sharded runs did take the 2PC path").isGreaterThan(SEEDS);
        // 7.2: both of its outcomes, or the stream only half-tested it.
        assertThat(savingsOutcomes).as("TRANSACT_SAVINGS committed, and was refused for funds")
                .containsKeys(Outcome.COMMITTED, Outcome.ABORTED_INSUFFICIENT_FUNDS);
    }

    /**
     * Four accounts from each third of 1..9000, so a layout-blind stream still has two in
     * three arity-2 operations cross-shard on three clusters. Reuses accounts, so balances
     * drift, checks overdraw, and AMALGAMATE moves real amounts - and sometimes a debt.
     * TRANSACT_SAVINGS (ROADMAP 7.2) pays into savings or withdraws from it; a withdrawal is
     * refused once AMALGAMATE or earlier withdrawals have left too little, which both layouts
     * must decide alike.
     */
    private static List<Operation> workload(long seed) {
        Random random = new Random(seed);
        List<Integer> hot = new ArrayList<>();
        for (int range = 0; range < 3; range++) {
            List<Integer> picked = new ArrayList<>();
            while (picked.size() < HOT_ACCOUNTS_PER_RANGE) {
                int account = range * 3000 + 1 + random.nextInt(3000);
                if (!picked.contains(account)) picked.add(account);
            }
            hot.addAll(picked);
        }
        List<Operation> operations = new ArrayList<>();
        for (int i = 0; i < OPERATIONS; i++) {
            int a = hot.get(random.nextInt(hot.size()));
            int b;
            do {
                b = hot.get(random.nextInt(hot.size()));
            } while (b == a);
            int roll = random.nextInt(100);
            operations.add(roll < 15 ? new Balance(a)
                    : roll < 35 ? new DepositChecking(a, 1 + random.nextInt(20))
                    : roll < 55 ? new WriteCheck(a, 1 + random.nextInt(30))
                    : roll < 78 ? new SendPayment(a, b, 1 + random.nextInt(15))
                    : roll < 94 ? new Amalgamate(a, b)
                    : new TransactSavings(a, (random.nextBoolean() ? 1 : -1) * (1 + random.nextInt(10))));
        }
        return operations;
    }

    private static Run run(long seed, int clusters, List<Operation> operations) {
        ShardedSim sim = new ShardedSim(seed, Config.PrepareOrder.PARALLEL, clusters).enableTransactSavings();
        sim.startAll();
        sim.runForMillis(SETTLE_MILLIS);
        String layout = "seed " + seed + ", C=" + clusters;
        assertThat(sim.quiet()).as("%s: settled before the first operation", layout).isTrue();
        InvariantChecker checker = new InvariantChecker(sim);

        List<Answer> answers = new ArrayList<>();
        for (int i = 0; i < operations.size(); i++) {
            ClientRef client = sim.submit(operations.get(i));
            Optional<ClientReply> reply = awaitReply(sim, client);
            assertThat(reply).as("%s, operation %d %s: a reply, trace %s", layout, i, operations.get(i), sim.trace())
                    .isPresent();
            answers.add(new Answer(reply.get().outcome(), reply.get().penaltyApplied(), reply.get().balance()));
            assertThat(sim.runUntilQuiet(REPLY_WITHIN_MILLIS)).as("%s, operation %d: quiet again", layout, i).isTrue();
        }
        checker.checkQuiescent(layout);

        List<AccountState> accounts = new ArrayList<>();
        long fees = 0;
        long crossShard = 0;
        for (ClusterId cluster : sim.clusters()) {
            MemoryStorage leader = sim.storage(sim.leadersOf(cluster).getFirst());
            accounts.addAll(leader.snapshotAccounts());
            fees += leader.feesCollected();
            for (LogEntry entry : leader.logEntriesBetween(1, leader.lastAppliedSeq())) {
                if (entry.phase() == Phase.PREPARE && entry.logValue().origin() != null) crossShard++;
            }
        }
        // The clusters own ascending ranges, so concatenating them in cluster order is sorted.
        return new Run(answers, accounts, fees, crossShard);
    }

    private static Optional<ClientReply> awaitReply(ShardedSim sim, ClientRef client) {
        for (long waited = 0; waited < REPLY_WITHIN_MILLIS && sim.reply(client).isEmpty(); waited += 10) {
            sim.runForMillis(10);
        }
        return sim.reply(client);
    }
}
