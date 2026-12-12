package io.shardbank.consensus;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.LogEntry;
import io.shardbank.core.types.log.Phase;
import io.shardbank.storage.memory.MemoryStorage;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.shardbank.consensus.Fixtures.*;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * ROADMAP 2.1-2.3 end to end in the simulator: five nodes, real message loss and latency,
 * crashes that keep the disk. Every scenario runs over many seeds, because an election bug
 * is usually a message ordering that only some seeds produce - and a failing seed replays
 * exactly, so the loop index is the whole bug report.
 *
 * <p>That the recovered log then commits and executes everywhere is RecoverySimTest (2.4).
 */
class ElectionSimTest {

    private static final int SEEDS = 50;

    /** Exactly one up node leads, and every other up node follows it. Returns it. */
    private static NodeId settledLeader(ClusterSim sim, long seed) {
        List<NodeId> leaders = sim.leaders();
        assertThat(leaders).as("seed %d: leaders at %dms, trace %s", seed, sim.nowMillis(), sim.trace())
                .hasSize(1);
        NodeId leader = leaders.getFirst();
        for (NodeId id : ALL) {
            if (sim.isUp(id) && !id.equals(leader)) {
                assertThat(sim.core(id).leaderHint()).as("seed %d: who %s follows", seed, id).isEqualTo(leader);
            }
        }
        return leader;
    }

    @Test
    @DisplayName("a fresh cluster elects one leader, and a healthy leader is never replaced")
    void freshClusterElectsAndStays() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ClusterSim sim = new ClusterSim(seed);
            sim.startAll();
            sim.runForMillis(5_000);
            NodeId leader = settledLeader(sim, seed);
            long won = sim.leadershipsWon();

            sim.runForMillis(55_000);

            assertThat(settledLeader(sim, seed)).isEqualTo(leader);
            assertThat(sim.leadershipsWon()).as("seed %d: elections after settling", seed).isEqualTo(won);
        }
    }

    @Test
    @DisplayName("a dead leader is replaced under a higher ballot, and follows the new one when it returns")
    void deadLeaderReplaced() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ClusterSim sim = new ClusterSim(seed);
            sim.startAll();
            sim.runForMillis(5_000);
            NodeId old = settledLeader(sim, seed);
            Ballot oldBallot = sim.core(old).currentBallot();

            sim.crash(old);
            // Worst case: two jittered periods (2 x 1.5s) after the last heartbeat, plus the campaign.
            sim.runForMillis(4_000);
            NodeId replacement = settledLeader(sim, seed);
            assertThat(replacement).isNotEqualTo(old);
            assertThat(sim.core(replacement).currentBallot()).isGreaterThan(oldBallot);

            sim.restart(old);
            sim.runForMillis(3_000);
            assertThat(settledLeader(sim, seed)).as("seed %d: the returning leader must not win", seed)
                    .isEqualTo(replacement);
        }
    }

    @Test
    @DisplayName("two survivors of five cannot elect anyone; a third returning is enough")
    void minorityCannotElect() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ClusterSim sim = new ClusterSim(seed);
            sim.startAll();
            sim.runForMillis(5_000);
            NodeId leader = settledLeader(sim, seed);
            List<NodeId> down = ALL.stream().filter(n -> !n.equals(leader)).limit(2).toList();
            sim.crash(leader);
            down.forEach(sim::crash);

            sim.runForMillis(10_000);
            assertThat(sim.leaders()).as("seed %d: 2 of 5 is not a quorum", seed).isEmpty();

            sim.restart(leader);
            sim.runForMillis(5_000);
            settledLeader(sim, seed);
        }
    }

    @Test
    @DisplayName("with a fifth of all messages lost, leadership still settles once the network heals")
    void lossyNetworkSettles() {
        long reElections = 0;
        for (long seed = 1; seed <= 20; seed++) {
            ClusterSim sim = new ClusterSim(seed).dropRate(0.2);
            sim.startAll();
            sim.runForMillis(60_000);
            sim.dropRate(0.0);
            sim.runForMillis(10_000);
            settledLeader(sim, seed);
            reElections += sim.leadershipsWon() - 1;
        }
        // Four heartbeats per 1000ms period, each lost with p=0.2, so a healthy leader is
        // suspected by some follower roughly once in a few hundred periods: a handful of
        // re-elections in twenty lossy minutes. 6 when this was written. A jump here means
        // the heartbeat or the suspicion flag stopped doing its job.
        assertThat(reElections).as("re-elections across 20 lossy minutes").isLessThanOrEqualTo(12);
    }

    @Test
    @DisplayName("the same seed replays the same run, byte for byte")
    void deterministic() {
        assertThat(chaoticRun(42)).isEqualTo(chaoticRun(42));
    }

    private static List<String> chaoticRun(long seed) {
        ClusterSim sim = new ClusterSim(seed).dropRate(0.1);
        sim.startAll();
        sim.runForMillis(5_000);
        NodeId first = sim.leaders().getFirst();
        sim.crash(first);
        sim.runForMillis(5_000);
        sim.cut(N2, N3);
        sim.runForMillis(5_000);
        sim.restart(first);
        sim.heal();
        sim.runForMillis(10_000);
        return sim.trace();
    }

    /**
     * 2.2 + 2.3 through real messages. The old leader n1 is gone for good and left this
     * behind on the four survivors:
     *
     * <pre>
     *   seq 1  n2 n3 n4 n5 at (1,n1)            decided: must survive
     *   seq 2  n2 only at (1,n1)                survives iff n2's promise is in the quorum
     *   seq 3  nobody                           must become a no-op
     *   seq 4  n3 n4 at (1,n1)                  every 3-of-4 quorum holds one: must survive
     *   seq 5  n5 vX at (1,n1), n3 n4 vY (2,n3) vY must win, from either of its holders
     * </pre>
     */
    @Test
    @DisplayName("the new leader's view keeps everything a quorum could have decided, and nothing else")
    void newLeaderRecoversTheLog() {
        Ballot b1 = ballot(1, N1);
        Ballot b2 = ballot(2, N3);
        LogValue d1 = deposit(b1, 0, 1, 10);
        LogValue d2 = deposit(b1, 1, 2, 20);
        LogValue v4 = deposit(b1, 3, 4, 40);
        LogValue vX = deposit(b1, 4, 5, 50);
        LogValue vY = deposit(b2, 0, 5, 60);
        int keptD2 = 0;
        int droppedD2 = 0;

        for (long seed = 1; seed <= SEEDS; seed++) {
            ClusterSim sim = new ClusterSim(seed);
            for (NodeId n : List.of(N2, N3, N4, N5)) {
                sim.storage(n).accept(1, Phase.SINGLE, b1, d1);
            }
            sim.storage(N2).accept(2, Phase.SINGLE, b1, d2);
            sim.storage(N2).promise(b2);
            for (NodeId n : List.of(N3, N4)) {
                sim.storage(n).accept(4, Phase.SINGLE, b1, v4);
                sim.storage(n).accept(5, Phase.SINGLE, b2, vY);
            }
            sim.storage(N5).accept(5, Phase.SINGLE, b1, vX);

            for (NodeId n : List.of(N2, N3, N4, N5)) {
                sim.start(n);
            }
            sim.runForMillis(5_000);

            NodeId leader = settledLeader(sim, seed);
            Ballot b = sim.core(leader).currentBallot();
            assertThat(b).isGreaterThan(b2);
            MemoryStorage log = sim.storage(leader);

            assertThat(log.logEntriesBetween(1, Long.MAX_VALUE)).as("seed %d: seqs in the view", seed)
                    .extracting(LogEntry::seq).containsExactly(1L, 2L, 3L, 4L, 5L);
            assertThat(log.logEntriesBetween(1, Long.MAX_VALUE)).as("seed %d: all re-proposed under %s", seed, b)
                    .allSatisfy(e -> assertThat(e.ballot()).isEqualTo(b));
            assertThat(value(log, 1)).isEqualTo(d1);
            assertThat(value(log, 3).resolved().type()).isEqualTo(TxnType.NOOP);
            assertThat(value(log, 4)).isEqualTo(v4);
            assertThat(value(log, 5)).as("seed %d: the higher ballot wins seq 5", seed).isEqualTo(vY);

            LogValue two = value(log, 2);
            if (two.equals(d2)) {
                keptD2++;
            } else {
                assertThat(two.resolved().type()).as("seed %d: seq 2 is d2 or a no-op, never anything else", seed)
                        .isEqualTo(TxnType.NOOP);
                droppedD2++;
            }
        }
        // Both outcomes must actually occur, or the seed range never tested one of them.
        assertThat(keptD2).as("runs where n2's promise was counted").isPositive();
        assertThat(droppedD2).as("runs where it was not").isPositive();
    }

    private static LogValue value(MemoryStorage storage, long seq) {
        return storage.logEntry(seq, Phase.SINGLE).orElseThrow().logValue();
    }
}
