package io.shardbank.txn;

import io.shardbank.core.op.Amalgamate;
import io.shardbank.core.op.Balance;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.Operation;
import io.shardbank.core.op.SendPayment;
import io.shardbank.core.op.WriteCheck;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.LogEntry;
import io.shardbank.core.types.log.Phase;
import io.shardbank.storage.memory.MemoryStorage;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * ROADMAP 4.9's exit criterion, and ARCHITECTURE 17.1 in miniature: random operations on a
 * few hot accounts in every cluster - so they contend, and two in three arity-2 operations
 * are cross-shard - under a random schedule of leader and backup crashes, restarts,
 * one-node partitions and message loss. The invariants are checked while it runs and once
 * more after everything heals.
 *
 * <p>Up to two of a cluster's three nodes can be out at once, so a cluster regularly loses
 * its quorum (11.6, "f+1 nodes down") and the 2PC timeouts that lean on it all fire. Every
 * random draw comes from the seed: a failure names its seed, and replays exactly.
 */
class ChaosSimTest {

    private static final int SEEDS = 30;
    private static final long SETTLE_MILLIS = 5_000;
    private static final long CHAOS_MILLIS = 20_000;
    private static final long STEP_MILLIS = 50;
    private static final long CHECK_EVERY_MILLIS = 500;
    /** About one fault every 2.5 s. */
    private static final double FAULT_CHANCE_PER_STEP = 0.02;
    private static final int HOT_ACCOUNTS_PER_CLUSTER = 8;
    /** A cluster that lost quorum must elect, catch up and finish every 2PC in this. */
    private static final long HEAL_MILLIS = 30_000;

    /** What the runs did, so a chaos test that quietly stopped being chaotic shows up. */
    private static final class Tally {
        long operations;
        final Map<String, Long> replies = new TreeMap<>();
        final Map<String, Long> faults = new TreeMap<>();
        long crossShardCommits;
        long crossShardAborts;

        void count(Map<String, Long> into, String key) {
            into.merge(key, 1L, Long::sum);
        }
    }

    @Test
    @DisplayName("4.9: random operations under random crashes, partitions and message loss - no invariant ever breaks, and it all settles once healed")
    void randomFailuresNeverBreakAnInvariant() {
        Tally tally = new Tally();
        for (long seed = 1; seed <= SEEDS; seed++) {
            run(seed, tally);
        }
        System.out.printf("4.9 chaos: %d operations over %d seeds, zero invariant violations%n  replies %s%n"
                        + "  cross-shard: %d committed, %d aborted%n  faults %s%n",
                tally.operations, SEEDS, tally.replies, tally.crossShardCommits, tally.crossShardAborts, tally.faults);
        assertThat(tally.operations).as("ROADMAP 4.9's exit criterion").isGreaterThanOrEqualTo(10_000);
        assertThat(tally.faults.getOrDefault("crash leader", 0L)).as("leaders were killed").isGreaterThan(SEEDS);
        assertThat(tally.faults.getOrDefault("isolate", 0L)).as("nodes were cut off").isPositive();
        assertThat(tally.replies.getOrDefault("no reply", 0L)).as("some requests died with a leader").isPositive();
        assertThat(tally.replies.getOrDefault("ABORTED_CONTENDED", 0L)).as("the hot accounts contend").isPositive();
        assertThat(tally.crossShardAborts).as("2PC aborted after preparing").isPositive();
        assertThat(tally.crossShardCommits).as("and committed").isGreaterThan(tally.crossShardAborts);
    }

    /** One seed's run, counted into {@code tally}. */
    private static void run(long seed, Tally tally) {
        ShardedSim sim = new ShardedSim(seed);
        sim.startAll();
        sim.runForMillis(SETTLE_MILLIS);
        InvariantChecker checker = new InvariantChecker(sim);
        Random random = new Random(seed * 1_000_003L + 17);
        List<Integer> hot = hotAccounts(sim, random);
        List<String> faults = new ArrayList<>();
        List<ClientRef> clients = new ArrayList<>();

        try {
            for (long t = 0; t < CHAOS_MILLIS; t += STEP_MILLIS) {
                for (int n = random.nextInt(3); n > 0; n--) {
                    clients.add(sim.submit(randomOperation(random, hot)));
                }
                if (random.nextDouble() < FAULT_CHANCE_PER_STEP) {
                    String fault = injectFault(sim, random);
                    faults.add(sim.nowMillis() + "ms " + fault);
                    tally.count(tally.faults, fault.replaceAll(" [nc]\\d+.*", ""));
                }
                sim.runForMillis(STEP_MILLIS);
                if (t % CHECK_EVERY_MILLIS == 0) {
                    checker.checkAlways("seed " + seed + " at " + sim.nowMillis() + "ms");
                }
            }
            heal(sim);
            boolean settled = sim.runUntilQuiet(HEAL_MILLIS);
            assertThat(settled).as("seed %d: still moving %d ms after healing - a liveness bug. Faults %s, trace %s",
                    seed, HEAL_MILLIS, faults, tail(sim.trace())).isTrue();
            checker.checkQuiescent("seed " + seed + " after healing");
        } catch (AssertionError | RuntimeException e) {
            // Whatever broke - an invariant, or a StorageException thrown from inside a node -
            // the seed and the fault schedule are the bug report.
            throw new AssertionError("seed " + seed + " failed. Faults " + faults + ", trace " + tail(sim.trace()), e);
        }

        tally.operations += clients.size();
        for (ClientRef client : clients) {
            tally.count(tally.replies, sim.reply(client).map(r -> r.outcome().name()).orElse("no reply"));
        }
        for (ClusterId cluster : sim.clusters()) {
            MemoryStorage leader = sim.storage(sim.leadersOf(cluster).getFirst());
            // Counted at the coordinator: only its 'P' carries the operation.
            for (LogEntry entry : leader.logEntriesBetween(1, leader.lastAppliedSeq())) {
                if (entry.phase() != Phase.PREPARE || entry.logValue().origin() == null) continue;
                if (leader.logEntry(entry.seq(), Phase.COMMIT).isPresent()) tally.crossShardCommits++;
                if (leader.logEntry(entry.seq(), Phase.ABORT).isPresent()) tally.crossShardAborts++;
            }
        }
    }

    /** Eight accounts from each cluster, picked from the seed. */
    private static List<Integer> hotAccounts(ShardedSim sim, Random random) {
        List<Integer> hot = new ArrayList<>();
        for (ClusterId cluster : sim.clusters()) {
            List<Integer> accounts = sim.accountsOf(cluster);
            List<Integer> picked = new ArrayList<>();
            while (picked.size() < HOT_ACCOUNTS_PER_CLUSTER) {
                int account = accounts.get(random.nextInt(accounts.size()));
                if (!picked.contains(account)) picked.add(account);
            }
            hot.addAll(picked);
        }
        return hot;
    }

    /**
     * The default mix of ARCHITECTURE 20, roughly: reads 15%, deposits 25%, checks 20%,
     * payments 22%, amalgamates 18%. Checks up to 30 against a seeded 20 overdraw often.
     */
    private static Operation randomOperation(Random random, List<Integer> hot) {
        int a = hot.get(random.nextInt(hot.size()));
        int b;
        do {
            b = hot.get(random.nextInt(hot.size()));
        } while (b == a);
        int roll = random.nextInt(100);
        if (roll < 15) return new Balance(a);
        if (roll < 40) return new DepositChecking(a, 1 + random.nextInt(20));
        if (roll < 60) return new WriteCheck(a, 1 + random.nextInt(30));
        if (roll < 82) return new SendPayment(a, b, 1 + random.nextInt(15));
        return new Amalgamate(a, b);
    }

    /**
     * One fault, or nothing if the one drawn does not apply right now. A node counts as out
     * if it is down or cut off, and a cluster never has all three out: two is already no
     * quorum, and the third would only make every 2PC into it wait for the heal.
     */
    private static String injectFault(ShardedSim sim, Random random) {
        ClusterId cluster = sim.clusters().get(random.nextInt(sim.clusters().size()));
        List<NodeId> nodes = sim.nodesIn(cluster);
        NodeId node = nodes.get(random.nextInt(nodes.size()));
        long out = nodes.stream().filter(id -> !sim.isUp(id) || sim.isIsolated(id)).count();
        int roll = random.nextInt(100);
        if (roll < 25) {
            List<NodeId> leaders = sim.leadersOf(cluster);
            if (leaders.isEmpty() || out >= 2 || sim.isIsolated(leaders.getFirst())) return "no leader to crash in " + cluster;
            sim.crash(leaders.getFirst());
            return "crash leader " + leaders.getFirst();
        }
        if (roll < 40) {
            if (!sim.isUp(node) || out >= 2) return "skip crash " + node;
            sim.crash(node);
            return "crash " + node;
        }
        if (roll < 70) {
            List<NodeId> down = nodes.stream().filter(id -> !sim.isUp(id)).toList();
            if (down.isEmpty()) return "nothing to restart in " + cluster;
            NodeId restarted = down.get(random.nextInt(down.size()));
            sim.restart(restarted);
            return "restart " + restarted;
        }
        if (roll < 80) {
            if (!sim.isUp(node) || sim.isIsolated(node) || out >= 2) return "skip isolate " + node;
            sim.isolate(node);
            return "isolate " + node;
        }
        if (roll < 90) {
            List<NodeId> cut = nodes.stream().filter(sim::isIsolated).toList();
            if (cut.isEmpty()) return "nothing to reconnect in " + cluster;
            NodeId reconnected = cut.get(random.nextInt(cut.size()));
            sim.reconnect(reconnected);
            return "reconnect " + reconnected;
        }
        double[] rates = {0, 0.02, 0.05};
        double rate = rates[random.nextInt(rates.length)];
        sim.loseMessages(rate);
        return "lose " + rate + " of messages";
    }

    /** Every node back, reconnected, and a network that loses nothing. */
    private static void heal(ShardedSim sim) {
        sim.loseMessages(0);
        sim.stopDropping();
        for (ClusterId cluster : sim.clusters()) {
            for (NodeId id : sim.nodesIn(cluster)) {
                sim.reconnect(id);
                if (!sim.isUp(id)) sim.restart(id);
            }
        }
    }

    private static List<String> tail(List<String> trace) {
        return trace.subList(Math.max(0, trace.size() - 60), trace.size());
    }
}
