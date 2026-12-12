package io.shardbank.consensus;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.ResolvedTxn;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.AccountState;
import io.shardbank.core.types.log.Phase;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;

import static io.shardbank.consensus.Fixtures.*;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * ROADMAP 2.4 and 2.5 end to end: recovered logs commit and execute everywhere, lagging
 * and returning nodes catch up, and under crashes and loss every replica ends up with
 * the same executed history. Many seeds each, for the reason ElectionSimTest gives.
 */
class RecoverySimTest {

    private static final int SEEDS = 30;

    /** A client-less deposit, so any number of them can execute without session bookkeeping. */
    private static LogValue deposit(TxnId id, int account, long amount) {
        return LogValue.internal(new ResolvedTxn(id, TxnType.DEPOSIT_CHECKING,
                List.of(AccountDelta.add(account, 0, amount)), 0));
    }

    /**
     * Invariant I2 in its plainest form: every up node executed the same values in the
     * same order and holds the same balances. Plus: nothing executed twice, nothing
     * executed that nobody proposed or recovered, and money adds up to the log.
     */
    private static List<LogValue> assertConverged(ClusterSim sim, long seed) {
        List<NodeId> up = ALL.stream().filter(sim::isUp).toList();
        NodeId first = up.getFirst();
        List<LogValue> reference = sim.executed(first);
        List<AccountState> balances = sim.storage(first).snapshotAccounts();
        for (NodeId id : up) {
            assertThat(sim.executed(id)).as("seed %d: what %s executed", seed, id).isEqualTo(reference);
            assertThat(sim.storage(id).snapshotAccounts()).as("seed %d: %s's balances", seed, id).isEqualTo(balances);
        }

        Set<TxnId> seen = new HashSet<>();
        long deposited = 0;
        for (LogValue value : reference) {
            assertThat(seen.add(value.resolved().txnId())).as("seed %d: %s executed twice", seed,
                    value.resolved().txnId()).isTrue();
            for (AccountDelta d : value.resolved().deltas()) {
                deposited += d.dSavings() + d.dChecking();
            }
        }
        long total = balances.stream().mapToLong(a -> a.savings() + a.checking()).sum();
        long initial = ClusterSim.ACCOUNTS * (ClusterSim.INITIAL_SAVINGS + ClusterSim.INITIAL_CHECKING);
        assertThat(total).as("seed %d: money in the accounts vs the executed log", seed).isEqualTo(initial + deposited);
        return reference;
    }

    /**
     * The M2 exit criterion, "a transaction that was accepted by only one node before the
     * leader died either commits everywhere or nowhere", on a hand-built history. The old
     * leader n1 proposed five slots under (1,n1) and died:
     *
     * <pre>
     *   seq 1  d1  on all five                        -> executes everywhere
     *   seq 2  d2  on n1 and n2                       -> everywhere or nowhere, per quorum
     *   seq 3  d3  on n1 ONLY                         -> nowhere: a no-op takes the slot
     *   seq 4  v4  on n1, n3, n4                      -> everywhere
     *   seq 5  vX  on n1, n5; vY at (2,n3) on n3, n4  -> vY everywhere, vX nowhere
     * </pre>
     *
     * Then n1 comes back holding d3 and vX as ACCEPTED, and must catch up to the no-op
     * and vY rather than execute what it has.
     */
    @Test
    @DisplayName("a recovered log executes everywhere, and the dead leader's orphans execute nowhere")
    void recoveredLogExecutesEverywhere() {
        Ballot b1 = ballot(1, N1);
        Ballot b2 = ballot(2, N3);
        LogValue d1 = Fixtures.deposit(b1, 0, 1, 10);
        LogValue d2 = Fixtures.deposit(b1, 1, 2, 20);
        LogValue d3 = Fixtures.deposit(b1, 2, 3, 30);
        LogValue v4 = Fixtures.deposit(b1, 3, 4, 40);
        LogValue vX = Fixtures.deposit(b1, 4, 5, 50);
        LogValue vY = Fixtures.deposit(b2, 0, 6, 60);
        int keptD2 = 0;
        int droppedD2 = 0;

        for (long seed = 1; seed <= SEEDS; seed++) {
            ClusterSim sim = new ClusterSim(seed);
            for (NodeId n : ALL) {
                sim.storage(n).accept(1, Phase.SINGLE, b1, d1);
            }
            for (NodeId n : List.of(N1, N2)) {
                sim.storage(n).accept(2, Phase.SINGLE, b1, d2);
            }
            sim.storage(N1).accept(3, Phase.SINGLE, b1, d3);
            for (NodeId n : List.of(N1, N3, N4)) {
                sim.storage(n).accept(4, Phase.SINGLE, b1, v4);
            }
            for (NodeId n : List.of(N1, N5)) {
                sim.storage(n).accept(5, Phase.SINGLE, b1, vX);
            }
            for (NodeId n : List.of(N3, N4)) {
                sim.storage(n).accept(5, Phase.SINGLE, b2, vY);
            }
            sim.storage(N2).promise(b2);

            for (NodeId n : List.of(N2, N3, N4, N5)) {
                sim.start(n);
            }
            sim.runForMillis(5_000);
            List<LogValue> history = assertConverged(sim, seed);
            assertThat(history).as("seed %d: four live nodes executed all five slots", seed).hasSize(5);
            assertThat(history.get(0)).isEqualTo(d1);
            assertThat(history.get(2).resolved().type()).isEqualTo(TxnType.NOOP);
            assertThat(history.get(3)).isEqualTo(v4);
            assertThat(history.get(4)).isEqualTo(vY);
            if (history.get(1).equals(d2)) {
                keptD2++;
            } else {
                assertThat(history.get(1).resolved().type()).isEqualTo(TxnType.NOOP);
                droppedD2++;
            }

            sim.restart(N1);
            sim.runForMillis(3_000);
            assertThat(assertConverged(sim, seed)).as("seed %d: n1 caught up to the same history", seed)
                    .isEqualTo(history)
                    .doesNotContain(d3, vX);
        }
        assertThat(keptD2).as("runs where d2 survived").isPositive();
        assertThat(droppedD2).as("runs where it did not").isPositive();
    }

    @Test
    @DisplayName("under a workload, with the leader and then a follower crashing and 5% loss, every replica converges")
    void workloadThroughCrashesConverges() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ClusterSim sim = new ClusterSim(seed).dropRate(0.05);
            Random pick = new Random(seed);
            sim.startAll();
            sim.runForMillis(2_000);
            sim.startWorkload(20, core -> deposit(core.mintTxnId(), 1 + pick.nextInt(ClusterSim.ACCOUNTS),
                    1 + pick.nextInt(50)));

            sim.runForMillis(2_000);
            List<NodeId> deposed = sim.leaders();
            deposed.forEach(sim::crash);
            sim.runForMillis(3_000);
            deposed.forEach(sim::restart);
            sim.runForMillis(2_000);
            NodeId follower = ALL.stream().filter(n -> !sim.leaders().contains(n)).findFirst().orElseThrow();
            sim.crash(follower);
            sim.runForMillis(3_000);
            sim.restart(follower);
            sim.runForMillis(3_000);

            sim.stopWorkload();
            sim.dropRate(0.0);
            sim.runForMillis(10_000);

            List<LogValue> history = assertConverged(sim, seed);
            // Converged also holds for a cluster stuck at the same slot everywhere, so check
            // liveness too: after 10 quiet seconds the leader has executed its whole log.
            assertThat(sim.leaders()).as("seed %d: one leader at the end", seed).hasSize(1);
            var leaderLog = sim.storage(sim.leaders().getFirst());
            assertThat(leaderLog.logEntriesBetween(1, Long.MAX_VALUE).getLast().seq())
                    .as("seed %d: nothing left undecided or unexecuted on the leader", seed)
                    .isEqualTo(leaderLog.lastAppliedSeq());
            List<LogValue> clientValues = history.stream().filter(v -> !v.resolved().isNoop()).toList();
            assertThat(sim.proposed()).as("seed %d: nothing executed that was never proposed", seed)
                    .containsAll(clientValues);
            // Proposals that reached a leader about to lose its quorum can be lost, and
            // that is correct - but most of a 15 second workload must survive.
            assertThat(clientValues.size()).as("seed %d: executed of %d proposed", seed, sim.proposed().size())
                    .isGreaterThan(sim.proposed().size() / 2);
        }
    }

    @Test
    @DisplayName("a follower that missed hundreds of slots catches up with no traffic at all, in chunks")
    void idleCatchUp() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ClusterSim sim = new ClusterSim(seed);
            Random pick = new Random(seed);
            sim.startAll();
            sim.runForMillis(2_000);
            NodeId leader = sim.leaders().getFirst();
            NodeId lagging = ALL.stream().filter(n -> !n.equals(leader)).findFirst().orElseThrow();
            sim.crash(lagging);

            sim.startWorkload(10, core -> deposit(core.mintTxnId(), 1 + pick.nextInt(ClusterSim.ACCOUNTS), 1));
            sim.runForMillis(8_000);
            sim.stopWorkload();
            sim.runForMillis(1_000);
            long target = sim.storage(leader).lastAppliedSeq();
            assertThat(target).as("seed %d: enough to need several chunks", seed)
                    .isGreaterThan(2L * PaxosCore.MAX_CATCHUP_ENTRIES);

            sim.restart(lagging);
            sim.runForMillis(2_000);

            assertThat(sim.storage(lagging).lastAppliedSeq()).as("seed %d: %s caught up", seed, lagging)
                    .isEqualTo(target);
            assertConverged(sim, seed);
        }
    }
}
