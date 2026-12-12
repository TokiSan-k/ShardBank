package io.shardbank.txn;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.config.Config;
import io.shardbank.core.op.Amalgamate;
import io.shardbank.core.op.Balance;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.Operation;
import io.shardbank.core.op.SendPayment;
import io.shardbank.core.op.WriteCheck;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.AccountState;
import io.shardbank.core.types.log.EntryStatus;
import io.shardbank.core.types.log.LogEntry;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.core.types.message.Payload;
import io.shardbank.storage.memory.MemoryStorage;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.TreeMap;
import java.util.function.BiFunction;
import java.util.stream.Stream;

import static io.shardbank.txn.ShardedSim.C1;
import static io.shardbank.txn.ShardedSim.C2;
import static io.shardbank.txn.ShardedSim.C3;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * ROADMAP 3.4 end to end: three clusters in one simulated process tree are three separate
 * systems - their own leader, their own log numbered from 1, their own accounts - and
 * nothing that happens in one reaches another. Every scenario runs over many seeds; a
 * failing seed replays exactly, so the loop index is the whole bug report.
 */
class ShardedSimTest {

    private static final int SEEDS = 20;
    private static final long S = ShardedSim.INITIAL_SAVINGS;
    private static final long C = ShardedSim.INITIAL_CHECKING;
    /** Enough for every cluster's first election, with room for a split vote (ElectionSimTest). */
    private static final long SETTLE_MILLIS = 5_000;

    @Test
    @DisplayName("each cluster elects its own leader from its own nodes, and no message crosses a cluster")
    void threeClustersElectThreeLeaders() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);

            Map<ClusterId, NodeId> leaders = settledLeaders(sim, seed);

            assertThat(leaders).containsOnlyKeys(C1, C2, C3);
            for (Map.Entry<ClusterId, NodeId> e : leaders.entrySet()) {
                assertThat(sim.nodesIn(e.getKey())).as("seed %d", seed).contains(e.getValue());
            }
            assertThat(sim.crossClusterSends()).as("seed %d", seed).isZero();
        }
    }

    @Test
    @DisplayName("each cluster numbers its own log from 1, and holds only its own operations")
    void eachClusterKeepsItsOwnLog() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            settledLeaders(sim, seed);

            List<Operation> c1Ops = new ArrayList<>();
            List<Operation> c2Ops = new ArrayList<>();
            List<ClientRef> clients = new ArrayList<>();
            for (int i = 1; i <= 10; i++) c1Ops.add(new DepositChecking(i, i));
            for (int i = 1; i <= 3; i++) c2Ops.add(new DepositChecking(3000 + i, i));
            c1Ops.forEach(op -> clients.add(sim.submit(op)));
            c2Ops.forEach(op -> clients.add(sim.submit(op)));
            sim.runForMillis(2_000);

            assertAllCommitted(sim, clients, seed);
            for (NodeId id : sim.nodesIn(C1)) {
                assertThat(sim.executedClientOps(id)).as("seed %d, %s", seed, id).containsExactlyInAnyOrderElementsOf(c1Ops);
                assertThat(sim.storage(id).lastAppliedSeq()).as("seed %d, %s", seed, id).isEqualTo(10);
            }
            for (NodeId id : sim.nodesIn(C2)) {
                assertThat(sim.executedClientOps(id)).as("seed %d, %s", seed, id).containsExactlyInAnyOrderElementsOf(c2Ops);
                assertThat(sim.storage(id).lastAppliedSeq()).as("seed %d, %s: c1's 10 do not advance it", seed, id)
                        .isEqualTo(3);
            }
            for (NodeId id : sim.nodesIn(C3)) {
                assertThat(sim.storage(id).lastAppliedSeq()).as("seed %d, %s", seed, id).isZero();
            }
        }
    }

    @Test
    @DisplayName("losing c1's leader leaves c2 and c3 untouched: same leaders, same ballots, still committing")
    void crashInOneClusterLeavesTheOthersAlone() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            Map<ClusterId, NodeId> before = settledLeaders(sim, seed);
            Ballot c2Ballot = sim.paxos(before.get(C2)).currentBallot();
            Ballot c3Ballot = sim.paxos(before.get(C3)).currentBallot();

            sim.crash(before.get(C1));
            ClientRef duringElection = sim.submit(new DepositChecking(4000, 5));
            sim.runForMillis(100);
            assertThat(sim.leadersOf(C1)).as("seed %d: c1 has not even noticed yet", seed).isEmpty();
            assertThat(sim.reply(duringElection)).as("seed %d: c2 does not wait for c1", seed)
                    .map(ClientReply::outcome).contains(Outcome.COMMITTED);

            // Worst case: two jittered suspicion periods after the last heartbeat, plus the campaign.
            sim.runForMillis(4_000);
            Map<ClusterId, NodeId> after = settledLeaders(sim, seed);
            assertThat(after.get(C1)).as("seed %d", seed).isNotEqualTo(before.get(C1));
            assertThat(after.get(C2)).as("seed %d", seed).isEqualTo(before.get(C2));
            assertThat(after.get(C3)).as("seed %d", seed).isEqualTo(before.get(C3));
            assertThat(sim.paxos(after.get(C2)).currentBallot()).as("seed %d: no election in c2", seed).isEqualTo(c2Ballot);
            assertThat(sim.paxos(after.get(C3)).currentBallot()).as("seed %d: no election in c3", seed).isEqualTo(c3Ballot);

            ClientRef afterElection = sim.submit(new DepositChecking(47, 5));
            sim.runForMillis(500);
            assertAllCommitted(sim, List.of(afterElection), seed);
        }
    }

    @Test
    @DisplayName("every node stores exactly its cluster's accounts, money is conserved, and no lock outlives its entry")
    void ownAccountsConservationAndNoOrphanLocks() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            settledLeaders(sim, seed);

            // Distinct accounts, so nothing aborts on contention and every op is accounted for.
            // Write checks up to 30 against S+C=20 take the overdraft branch some of the time.
            Random workload = new Random(seed);
            List<ClientRef> clients = new ArrayList<>();
            long netFlow = 0;
            for (int i = 0; i < 30; i++) {
                ClusterId cluster = sim.clusters().get(i % 3);
                int account = sim.accountsOf(cluster).get(i);
                long v = 1 + workload.nextInt(30);
                boolean deposit = workload.nextBoolean();
                clients.add(sim.submit(deposit ? new DepositChecking(account, v) : new WriteCheck(account, v)));
                netFlow += deposit ? v : -v;
            }
            sim.runForMillis(2_000);
            assertAllCommitted(sim, clients, seed);

            long total = 0;
            for (ClusterId cluster : sim.clusters()) {
                List<AccountState> first = null;
                for (NodeId id : sim.nodesIn(cluster)) {
                    MemoryStorage storage = sim.storage(id);
                    List<AccountState> accounts = storage.snapshotAccounts();
                    assertThat(accounts).as("seed %d, %s holds only %s's accounts", seed, id, cluster)
                            .extracting(AccountState::accountId).containsExactlyElementsOf(sim.accountsOf(cluster));
                    if (first == null) {
                        first = accounts;
                        total += storage.feesCollected();
                        for (AccountState a : accounts) total += a.savings() + a.checking();
                    } else {
                        assertThat(accounts).as("seed %d: %s agrees with its cluster", seed, id).isEqualTo(first);
                    }
                    assertThat(sim.txn(id).heldLocks()).as("seed %d, %s: I5 no orphan locks", seed, id).isEmpty();
                }
            }
            long initial = ShardedSim.ACCOUNTS * (ShardedSim.INITIAL_SAVINGS + ShardedSim.INITIAL_CHECKING);
            // I1: fees are booked, not destroyed, so only deposits and checks move the total.
            assertThat(total).as("seed %d: I1 across all three clusters", seed).isEqualTo(initial + netFlow);
        }
    }

    @Test
    @DisplayName("a co-located AMALGAMATE moves exactly S + C into N2 and leaves N1 at (0, 0) on every replica")
    void colocatedAmalgamateMovesEverything() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            settledLeaders(sim, seed);

            // A deposit first, so M is not just the seeded S + C. N1 > N2 on purpose.
            List<ClientRef> clients = new ArrayList<>();
            for (ClusterId cluster : sim.clusters()) {
                clients.add(sim.submit(new DepositChecking(sim.accountsOf(cluster).get(1), 7)));
            }
            sim.runForMillis(500);
            for (ClusterId cluster : sim.clusters()) {
                clients.add(sim.submit(new Amalgamate(sim.accountsOf(cluster).get(1), sim.accountsOf(cluster).get(0))));
            }
            sim.runForMillis(1_000);

            assertAllCommitted(sim, clients, seed);
            long m = S + C + 7;
            for (ClusterId cluster : sim.clusters()) {
                int n1 = sim.accountsOf(cluster).get(1);
                int n2 = sim.accountsOf(cluster).get(0);
                for (NodeId id : sim.nodesIn(cluster)) {
                    assertThat(sim.storage(id).account(n1)).as("seed %d, %s", seed, id).contains(new AccountState(n1, 0, 0));
                    assertThat(sim.storage(id).account(n2)).as("seed %d, %s", seed, id).contains(new AccountState(n2, S, C + m));
                }
            }
        }
    }

    @Test
    @DisplayName("an AMALGAMATE of an already-empty account commits, is logged, and moves zero")
    void amalgamateOfEmptyAccountMovesZero() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            settledLeaders(sim, seed);

            ClientRef drain = sim.submit(new Amalgamate(3001, 3002));
            sim.runForMillis(500);
            ClientRef again = sim.submit(new Amalgamate(3001, 3003));
            sim.runForMillis(1_000);

            assertAllCommitted(sim, List.of(drain, again), seed);
            for (NodeId id : sim.nodesIn(C2)) {
                MemoryStorage storage = sim.storage(id);
                assertThat(storage.account(3001)).as("seed %d, %s", seed, id).contains(new AccountState(3001, 0, 0));
                assertThat(storage.account(3002)).as("seed %d, %s", seed, id).contains(new AccountState(3002, S, C + S + C));
                assertThat(storage.account(3003)).as("seed %d, %s: moved zero", seed, id).contains(new AccountState(3003, S, C));
                assertThat(storage.lastAppliedSeq()).as("seed %d, %s: not an abort - both took a slot", seed, id).isEqualTo(2);
            }
        }
    }

    @Test
    @DisplayName("arity-2 operations only move money: balances as predicted, I1 holds, and every entry is 'N' (I9)")
    void arityTwoWorkloadOnlyMovesMoney() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            settledLeaders(sim, seed);

            // Each operation gets its own pair of accounts, so nothing contends and every
            // outcome is known up front: SEND_PAYMENT aborts exactly when V > C.
            Random workload = new Random(seed);
            Map<ClientRef, Outcome> expectedOutcomes = new LinkedHashMap<>();
            Map<Integer, AccountState> expectedAccounts = new HashMap<>();
            for (int i = 0; i < 30; i++) {
                List<Integer> accounts = sim.accountsOf(sim.clusters().get(i % 3));
                int a = accounts.get(2 * i);
                int b = accounts.get(2 * i + 1);
                int n1 = workload.nextBoolean() ? a : b;
                int n2 = n1 == a ? b : a;
                if (workload.nextBoolean()) {
                    long v = 1 + workload.nextInt(15);
                    long moved = v <= C ? v : 0;
                    expectedOutcomes.put(sim.submit(new SendPayment(n1, n2, v)),
                            moved > 0 ? Outcome.COMMITTED : Outcome.ABORTED_INSUFFICIENT_FUNDS);
                    expectedAccounts.put(n1, new AccountState(n1, S, C - moved));
                    expectedAccounts.put(n2, new AccountState(n2, S, C + moved));
                } else {
                    expectedOutcomes.put(sim.submit(new Amalgamate(n1, n2)), Outcome.COMMITTED);
                    expectedAccounts.put(n1, new AccountState(n1, 0, 0));
                    expectedAccounts.put(n2, new AccountState(n2, S, C + S + C));
                }
            }
            sim.runForMillis(2_000);

            for (Map.Entry<ClientRef, Outcome> e : expectedOutcomes.entrySet()) {
                assertThat(sim.reply(e.getKey())).as("seed %d: reply to %s, trace %s", seed, e.getKey(), sim.trace())
                        .map(ClientReply::outcome).contains(e.getValue());
            }
            long total = 0;
            for (ClusterId cluster : sim.clusters()) {
                List<AccountState> expected = sim.accountsOf(cluster).stream()
                        .map(id -> expectedAccounts.getOrDefault(id, new AccountState(id, S, C))).toList();
                for (NodeId id : sim.nodesIn(cluster)) {
                    MemoryStorage storage = sim.storage(id);
                    assertThat(storage.snapshotAccounts()).as("seed %d, %s", seed, id).isEqualTo(expected);
                    assertThat(storage.logEntriesBetween(1, storage.lastAppliedSeq()))
                            .as("seed %d, %s: I9, nothing is cross-shard yet", seed, id)
                            .allMatch(entry -> entry.phase() == Phase.SINGLE);
                    assertThat(sim.txn(id).heldLocks()).as("seed %d, %s: I5 no orphan locks", seed, id).isEmpty();
                }
                for (AccountState account : expected) total += account.savings() + account.checking();
            }
            // I1 with no WRITE_CHECK in the mix, so no fees: the total cannot move at all.
            assertThat(total).as("seed %d: I1", seed).isEqualTo(ShardedSim.ACCOUNTS * (S + C));
            assertThat(sim.crossClusterSends()).as("seed %d", seed).isZero();
        }
    }

    @Test
    @DisplayName("4.4: cross-shard SEND_PAYMENTs end as predicted on every replica of both clusters, I1 and I5 hold")
    void crossShardSendPayments() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            Map<ClusterId, NodeId> leaders = settledLeaders(sim, seed);

            // Each payment from one cluster to the next, on accounts nothing else touches, so
            // nothing contends and every outcome is known up front: it aborts exactly when V > C.
            Random workload = new Random(seed);
            Map<ClientRef, Outcome> expectedOutcomes = new LinkedHashMap<>();
            Map<Integer, AccountState> expectedAccounts = new HashMap<>();
            for (int i = 0; i < 30; i++) {
                int n1 = sim.accountsOf(sim.clusters().get(i % 3)).get(i);
                int n2 = sim.accountsOf(sim.clusters().get((i + 1) % 3)).get(100 + i);
                long v = 1 + workload.nextInt(15);
                long moved = v <= C ? v : 0;
                expectedOutcomes.put(sim.submit(new SendPayment(n1, n2, v)),
                        moved > 0 ? Outcome.COMMITTED : Outcome.ABORTED_INSUFFICIENT_FUNDS);
                expectedAccounts.put(n1, new AccountState(n1, S, C - moved));
                expectedAccounts.put(n2, new AccountState(n2, S, C + moved));
            }
            sim.runForMillis(2_000);

            for (Map.Entry<ClientRef, Outcome> e : expectedOutcomes.entrySet()) {
                assertThat(sim.reply(e.getKey())).as("seed %d: reply to %s, trace %s", seed, e.getKey(), sim.trace())
                        .map(ClientReply::outcome).contains(e.getValue());
            }
            long total = 0;
            for (ClusterId cluster : sim.clusters()) {
                List<AccountState> expected = sim.accountsOf(cluster).stream()
                        .map(id -> expectedAccounts.getOrDefault(id, new AccountState(id, S, C))).toList();
                for (NodeId id : sim.nodesIn(cluster)) {
                    MemoryStorage storage = sim.storage(id);
                    assertThat(storage.snapshotAccounts()).as("seed %d, %s", seed, id).isEqualTo(expected);
                    assertThat(sim.txn(id).heldLocks()).as("seed %d, %s: I5 no orphan locks", seed, id).isEmpty();
                    for (LogEntry entry : storage.logEntriesBetween(1, storage.lastAppliedSeq())) {
                        if (entry.phase() == Phase.PREPARE) {
                            assertThat(executedOutcomes(storage, entry.seq()))
                                    .as("seed %d, %s: seq %d's 'P' has exactly one outcome", seed, id, entry.seq())
                                    .isEqualTo(1);
                        }
                    }
                }
                for (AccountState account : expected) total += account.savings() + account.checking();
            }
            assertThat(total).as("seed %d: I1", seed).isEqualTo(ShardedSim.ACCOUNTS * (S + C));
            for (NodeId leader : leaders.values()) {
                assertThat(sim.txn(leader).coordinator().activeTxns()).as("seed %d: every ACK arrived", seed).isEmpty();
                assertThat(sim.txn(leader).participant().activeTxns()).as("seed %d", seed).isEmpty();
            }
            assertThat(sim.crossClusterSends()).as("seed %d: the leaders talked", seed).isPositive();
        }
    }

    @Test
    @DisplayName("4.4: a lost TPC_COMMIT is sent again, so c2 still applies its half and frees N2")
    void lostCommitIsRetried() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            Map<ClusterId, NodeId> leaders = settledLeaders(sim, seed);
            // The whole first broadcast: none of c2's three nodes hears it.
            sim.drop(msg -> msg instanceof Payload.TpcCommit, 3);

            assertOnePaymentEnds(sim, leaders, seed, Outcome.COMMITTED);
        }
    }

    @Test
    @DisplayName("4.5: a lost TPC_PREPARE times out - c1 aborts, nothing moves, and c2 ACKs an abort it never heard of")
    void lostPrepareTimesOut() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            Map<ClusterId, NodeId> leaders = settledLeaders(sim, seed);
            sim.drop(msg -> msg instanceof Payload.TpcPrepare, 3);

            assertOnePaymentEnds(sim, leaders, seed, Outcome.ABORTED_CONTENDED);
        }
    }

    @Test
    @DisplayName("4.5: a lost YES times out - c2, which did prepare, aborts on TPC_ABORT and frees N2")
    void lostYesTimesOut() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            Map<ClusterId, NodeId> leaders = settledLeaders(sim, seed);
            sim.drop(msg -> msg instanceof Payload.TpcPrepared, 1);

            assertOnePaymentEnds(sim, leaders, seed, Outcome.ABORTED_CONTENDED);
            for (NodeId id : sim.nodesIn(C2)) {
                MemoryStorage storage = sim.storage(id);
                assertThat(storage.logEntriesBetween(1, storage.lastAppliedSeq()))
                        .as("seed %d, %s: c2's 'P' ended in an 'A'", seed, id)
                        .anyMatch(e -> e.phase() == Phase.ABORT && e.status() == EntryStatus.EXECUTED);
            }
        }
    }

    @Test
    @DisplayName("4.5/4.6: contended cross-shard payments - every abort moves nothing, every replica agrees, I1 holds")
    void contendedCrossShardPaymentsConserveMoney() {
        int aborts = 0;
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            Map<ClusterId, NodeId> leaders = settledLeaders(sim, seed);

            // Thirty payments, each from its own account in c1 or c3, into three hot accounts of
            // c2, all at once: c2's N2 is locked by one while the next one's TPC_PREPARE lands.
            // Amounts fit C, so a NO for the lock is the only way one can abort.
            Random workload = new Random(seed);
            record Payment(ClientRef client, int n1, int n2, long v) {}
            List<Payment> payments = new ArrayList<>();
            for (int i = 0; i < 30; i++) {
                int n1 = sim.accountsOf(i % 2 == 0 ? C1 : C3).get(i);
                int n2 = sim.accountsOf(C2).get(i % 3);
                long v = 1 + workload.nextInt((int) C);
                payments.add(new Payment(sim.submit(new SendPayment(n1, n2, v)), n1, n2, v));
            }
            sim.runForMillis(4_000);

            Map<Integer, Long> checking = new HashMap<>();
            for (Payment payment : payments) {
                Optional<ClientReply> reply = sim.reply(payment.client());
                assertThat(reply).as("seed %d: reply to %s, trace %s", seed, payment, sim.trace()).isPresent();
                Outcome outcome = reply.get().outcome();
                assertThat(outcome).as("seed %d", seed).isIn(Outcome.COMMITTED, Outcome.ABORTED_CONTENDED);
                if (outcome == Outcome.COMMITTED) {
                    checking.merge(payment.n1(), -payment.v(), Long::sum);
                    checking.merge(payment.n2(), payment.v(), Long::sum);
                } else {
                    aborts++;
                }
            }
            long total = 0;
            for (ClusterId cluster : sim.clusters()) {
                List<AccountState> expected = sim.accountsOf(cluster).stream()
                        .map(id -> new AccountState(id, S, C + checking.getOrDefault(id, 0L))).toList();
                for (NodeId id : sim.nodesIn(cluster)) {
                    MemoryStorage storage = sim.storage(id);
                    assertThat(storage.snapshotAccounts()).as("seed %d, %s", seed, id).isEqualTo(expected);
                    assertThat(sim.txn(id).heldLocks()).as("seed %d, %s: I5", seed, id).isEmpty();
                    for (LogEntry entry : storage.logEntriesBetween(1, storage.lastAppliedSeq())) {
                        if (entry.phase() == Phase.PREPARE) {
                            assertThat(executedOutcomes(storage, entry.seq()))
                                    .as("seed %d, %s: seq %d's 'P' has exactly one outcome", seed, id, entry.seq())
                                    .isEqualTo(1);
                        }
                    }
                }
                for (AccountState account : expected) total += account.savings() + account.checking();
            }
            assertThat(total).as("seed %d: I1 after aborts, not just commits", seed).isEqualTo(ShardedSim.ACCOUNTS * (S + C));
            for (NodeId leader : leaders.values()) {
                assertThat(sim.txn(leader).coordinator().activeTxns()).as("seed %d", seed).isEmpty();
                assertThat(sim.txn(leader).participant().activeTxns()).as("seed %d", seed).isEmpty();
            }
        }
        assertThat(aborts).as("the workload does contend").isPositive();
    }

    @Test
    @DisplayName("4.4: a lost ACK is answered again from c2's log, and the coordinator lets the transaction go")
    void lostAckIsRetried() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            Map<ClusterId, NodeId> leaders = settledLeaders(sim, seed);
            sim.drop(msg -> msg instanceof Payload.TpcAck, 1);

            assertOnePaymentEnds(sim, leaders, seed, Outcome.COMMITTED);
        }
    }

    @Test
    @DisplayName("4.8: c1's leader dies after its 'P' commits, before deciding - the next leader aborts it and answers the client")
    void coordinatorLeaderDiesBeforeDeciding() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            Map<ClusterId, NodeId> leaders = settledLeaders(sim, seed);
            // No YES ever reaches c1, so nothing but a new leader can end the transaction.
            sim.drop(msg -> msg instanceof Payload.TpcPrepared, Integer.MAX_VALUE);
            int n1 = sim.accountsOf(C1).getFirst();
            int n2 = sim.accountsOf(C2).getFirst();
            ClientRef client = sim.submit(new SendPayment(n1, n2, 3));
            sim.runForMillis(150);
            sim.crash(leaders.get(C1));
            sim.runForMillis(8_000);

            assertThat(sim.reply(client)).as("seed %d, trace %s", seed, sim.trace())
                    .map(ClientReply::outcome).contains(Outcome.ABORTED_CONTENDED);
            assertSettledOnUpNodes(sim, seed, n1, n2, 0);
        }
    }

    @Test
    @DisplayName("4.8: c2's leader dies after voting YES, and every TPC_COMMIT is lost - the next c2 leader asks c1 and commits")
    void participantLeaderDiesAfterVoting() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            Map<ClusterId, NodeId> leaders = settledLeaders(sim, seed);
            // Only asking can tell c2 how it ended.
            sim.drop(msg -> msg instanceof Payload.TpcCommit, Integer.MAX_VALUE);
            int n1 = sim.accountsOf(C1).getFirst();
            int n2 = sim.accountsOf(C2).getFirst();
            ClientRef client = sim.submit(new SendPayment(n1, n2, 3));
            sim.runForMillis(150);
            sim.crash(leaders.get(C2));
            sim.runForMillis(8_000);

            assertThat(sim.reply(client)).as("seed %d, trace %s", seed, sim.trace())
                    .map(ClientReply::outcome).contains(Outcome.COMMITTED);
            assertSettledOnUpNodes(sim, seed, n1, n2, 3);
        }
    }

    @Test
    @DisplayName("4.8: c1's leader dies after sending TPC_PREPARE, before its own 'P' is anywhere else - c2 asks, and aborts")
    void coordinatorLeaderDiesBeforeItsPrepareCommits() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            crashInTheReadResolutionWindow(seed, (n1, n2) -> new SendPayment(n1, n2, 3));
        }
    }

    @Test
    @DisplayName("4.7/11.5: the same window for AMALGAMATE - M was read and shipped, c1's 'P' never commits: abort, both untouched")
    void amalgamateCoordinatorDiesInTheReadResolutionWindow() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            crashInTheReadResolutionWindow(seed, Amalgamate::new);
        }
    }

    @Test
    @DisplayName("4.9/11.6: c2's leader dies before its 'P' is anywhere else - c1 times out and aborts, and the next c2 leader, holding no 'P', ACKs the abort")
    void participantLeaderDiesBeforeItsPrepareCommits() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            Map<ClusterId, NodeId> leaders = settledLeaders(sim, seed);
            NodeId c2Leader = leaders.get(C2);
            sim.drop(c2Leader, msg -> msg instanceof Payload.Accept a && a.phase() == Phase.PREPARE, Integer.MAX_VALUE);
            int n1 = sim.accountsOf(C1).getFirst();
            int n2 = sim.accountsOf(C2).getFirst();
            ClientRef client = sim.submit(new SendPayment(n1, n2, 3));
            sim.runForMillis(150);
            sim.crash(c2Leader);
            sim.runForMillis(8_000);

            assertThat(sim.reply(client)).as("seed %d, trace %s", seed, sim.trace())
                    .map(ClientReply::outcome).contains(Outcome.ABORTED_CONTENDED);
            assertSettledOnUpNodes(sim, seed, n1, n2, 0);
            for (NodeId id : sim.nodesIn(C2)) {
                if (sim.isUp(id)) {
                    assertThat(sim.storage(id).logEntriesBetween(1, Long.MAX_VALUE))
                            .as("seed %d, %s: c2's 'P' was never chosen", seed, id)
                            .noneMatch(e -> e.phase() == Phase.PREPARE);
                }
            }
            assertInvariantsOnceQuiet(sim, seed);
        }
    }

    @Test
    @DisplayName("4.9/11.6: c2's leader dies with its 'P' chosen but its YES never sent - the next c2 leader votes again or learns the abort, and both clusters end alike")
    void participantLeaderDiesBeforeVoting() {
        Map<Outcome, Integer> endings = new TreeMap<>();
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            Map<ClusterId, NodeId> leaders = settledLeaders(sim, seed);
            NodeId c2Leader = leaders.get(C2);
            sim.drop(c2Leader, msg -> msg instanceof Payload.TpcPrepared, Integer.MAX_VALUE);
            int n1 = sim.accountsOf(C1).getFirst();
            int n2 = sim.accountsOf(C2).getFirst();
            ClientRef client = sim.submit(new SendPayment(n1, n2, 3));
            sim.runForMillis(150);
            sim.crash(c2Leader);
            sim.runForMillis(8_000);

            // Both endings are right (11.6, "participant crashes after 'P'"): the recovered YES
            // can beat c1's vote timeout, or arrive after it. Agreement is what is checked.
            Optional<ClientReply> reply = sim.reply(client);
            assertThat(reply).as("seed %d, trace %s", seed, sim.trace()).isPresent();
            Outcome outcome = reply.get().outcome();
            assertThat(outcome).as("seed %d", seed).isIn(Outcome.COMMITTED, Outcome.ABORTED_CONTENDED);
            endings.merge(outcome, 1, Integer::sum);
            assertSettledOnUpNodes(sim, seed, n1, n2, outcome == Outcome.COMMITTED ? 3 : 0);
            for (NodeId id : sim.nodesIn(C2)) {
                if (sim.isUp(id)) {
                    assertThat(sim.storage(id).logEntriesBetween(1, Long.MAX_VALUE))
                            .as("seed %d, %s: c2's 'P' was chosen before the crash", seed, id)
                            .anyMatch(e -> e.phase() == Phase.PREPARE && e.status() == EntryStatus.EXECUTED);
                }
            }
            assertInvariantsOnceQuiet(sim, seed);
        }
        System.out.println("4.9 participant leader dies before voting, endings over " + SEEDS + " seeds: " + endings);
    }

    @Test
    @DisplayName("4.9/11.6: c1's leader dies with its 'C' chosen and every TPC_COMMIT it sent lost - the commit still reaches c2, and the client's retry hears it")
    void coordinatorLeaderDiesWithItsCommitLogged() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            Map<ClusterId, NodeId> leaders = settledLeaders(sim, seed);
            NodeId c1Leader = leaders.get(C1);
            sim.drop(c1Leader, msg -> msg instanceof Payload.TpcCommit, Integer.MAX_VALUE);
            int n1 = sim.accountsOf(C1).getFirst();
            int n2 = sim.accountsOf(C2).getFirst();
            SendPayment payment = new SendPayment(n1, n2, 3);
            ClientRef client = sim.submit(payment);
            sim.runForMillis(150);
            long backupsWithTheC = sim.nodesIn(C1).stream()
                    .filter(id -> !id.equals(c1Leader))
                    .filter(id -> sim.storage(id).logEntriesBetween(1, Long.MAX_VALUE).stream()
                            .anyMatch(e -> e.phase() == Phase.COMMIT && e.status() != EntryStatus.ACCEPTED))
                    .count();
            assertThat(backupsWithTheC).as("seed %d: the 'C' was chosen before the crash", seed).isPositive();
            assertThat(sim.reply(client)).as("seed %d: COMMITTED waits for c2's ACK, which never came", seed).isEmpty();
            sim.crash(c1Leader);
            sim.runForMillis(8_000);

            // The answer was owed by the dead leader. Unless the next one took the transaction
            // up itself and saw it ACKed, the client is still waiting - and retries.
            Optional<ClientReply> early = sim.reply(client);
            if (early.isPresent()) {
                assertThat(early.get().outcome()).as("seed %d", seed).isEqualTo(Outcome.COMMITTED);
            }
            sim.retry(client, payment);
            sim.runForMillis(1_000);
            assertThat(sim.reply(client)).as("seed %d, trace %s", seed, sim.trace())
                    .map(ClientReply::outcome).contains(Outcome.COMMITTED);
            assertSettledOnUpNodes(sim, seed, n1, n2, 3);
            assertInvariantsOnceQuiet(sim, seed);
        }
    }

    @Test
    @DisplayName("4.10 FOUND: the moment a client hears a cross-shard COMMITTED, N2 shows it - a BALANCE(N2) reads it, and a DEPOSIT on N2 is not refused")
    void committedIsVisibleOnBothSidesWhenTheClientHearsIt() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            for (boolean read : List.of(true, false)) {
                ShardedSim sim = started(seed);
                settledLeaders(sim, seed);
                int n1 = sim.accountsOf(C1).getFirst();
                int n2 = sim.accountsOf(C2).getFirst();
                ClientRef payment = sim.submit(new SendPayment(n1, n2, 3));
                assertThat(awaitReplyStepByStep(sim, payment)).as("seed %d", seed)
                        .map(ClientReply::outcome).contains(Outcome.COMMITTED);

                // Sent in the same millisecond the reply arrived, as a client would.
                ClientRef next = sim.submit(read ? new Balance(n2) : new DepositChecking(n2, 1));
                Optional<ClientReply> reply = awaitReplyStepByStep(sim, next);
                if (read) {
                    assertThat(reply).as("seed %d: N2 after the payment, not before it", seed)
                            .map(ClientReply::balance).contains(new AccountState(n2, S, C + 3));
                } else {
                    assertThat(reply).as("seed %d: N2 is no longer locked by the payment", seed)
                            .map(ClientReply::outcome).contains(Outcome.COMMITTED);
                }
            }
        }
    }

    @Test
    @DisplayName("4.9/11.6: all of c2 is down - c1 aborts on its timeout, and when c2 comes back with no 'P', it ACKs the abort")
    void wholeParticipantClusterDownBeforePreparing() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            Map<ClusterId, NodeId> leaders = settledLeaders(sim, seed);
            sim.nodesIn(C2).forEach(sim::crash);
            int n1 = sim.accountsOf(C1).getFirst();
            int n2 = sim.accountsOf(C2).getFirst();
            ClientRef client = sim.submit(new SendPayment(n1, n2, 3));
            sim.runForMillis(3_000);

            assertThat(sim.reply(client)).as("seed %d, trace %s", seed, sim.trace())
                    .map(ClientReply::outcome).contains(Outcome.ABORTED_CONTENDED);
            assertThat(sim.txn(leaders.get(C1)).coordinator().activeTxns())
                    .as("seed %d: answered, but still owed an ACK", seed).isNotEmpty();
            sim.nodesIn(C2).forEach(sim::restart);
            sim.runForMillis(8_000);

            assertSettledOnUpNodes(sim, seed, n1, n2, 0);
            assertInvariantsOnceQuiet(sim, seed);
        }
    }

    @Test
    @DisplayName("4.9/11.6: c2 prepares, then all of it goes down - c1 aborts on its timeout, and c2, back from storage alone, asks and aborts its 'P'")
    void wholeParticipantClusterDownAfterPreparing() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            settledLeaders(sim, seed);
            // No YES ever reaches c1, before the crash or after it.
            sim.drop(msg -> msg instanceof Payload.TpcPrepared, Integer.MAX_VALUE);
            int n1 = sim.accountsOf(C1).getFirst();
            int n2 = sim.accountsOf(C2).getFirst();
            ClientRef client = sim.submit(new SendPayment(n1, n2, 3));
            sim.runForMillis(150);
            sim.nodesIn(C2).forEach(sim::crash);
            sim.runForMillis(3_000);

            assertThat(sim.reply(client)).as("seed %d, trace %s", seed, sim.trace())
                    .map(ClientReply::outcome).contains(Outcome.ABORTED_CONTENDED);
            sim.nodesIn(C2).forEach(sim::restart);
            sim.runForMillis(8_000);

            assertSettledOnUpNodes(sim, seed, n1, n2, 0);
            for (NodeId id : sim.nodesIn(C2)) {
                assertThat(sim.storage(id).logEntriesBetween(1, Long.MAX_VALUE))
                        .as("seed %d, %s: the in-doubt 'P' ended in an 'A'", seed, id)
                        .anyMatch(e -> e.phase() == Phase.ABORT && e.status() == EntryStatus.EXECUTED);
            }
            assertInvariantsOnceQuiet(sim, seed);
        }
    }

    @Test
    @DisplayName("4.9/11.6: two of c1's three nodes down - nothing is decided in c1, c2 carries on, a payment into c1 aborts, and once they return nothing is lost or done twice")
    void fPlusOneDownMeansNoProgress() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            Map<ClusterId, NodeId> leaders = settledLeaders(sim, seed);
            NodeId c1Leader = leaders.get(C1);
            List<NodeId> c1Backups = sim.nodesIn(C1).stream().filter(id -> !id.equals(c1Leader)).toList();
            c1Backups.forEach(sim::crash);
            long applied = sim.storage(c1Leader).lastAppliedSeq();
            int deposited = sim.accountsOf(C1).get(0);
            int paidInto = sim.accountsOf(C1).get(1);
            int elsewhere = sim.accountsOf(C2).get(0);
            int payer = sim.accountsOf(C2).get(1);
            ClientRef stuck = sim.submit(new DepositChecking(deposited, 5));
            ClientRef unaffected = sim.submit(new DepositChecking(elsewhere, 5));
            ClientRef intoC1 = sim.submit(new SendPayment(payer, paidInto, 3));
            sim.runForMillis(4_000);

            assertThat(sim.reply(stuck)).as("seed %d: no quorum, no answer", seed).isEmpty();
            assertThat(sim.storage(c1Leader).lastAppliedSeq()).as("seed %d: nothing decided in c1", seed).isEqualTo(applied);
            assertThat(sim.reply(unaffected)).as("seed %d", seed).map(ClientReply::outcome).contains(Outcome.COMMITTED);
            assertThat(sim.reply(intoC1)).as("seed %d: c2 gives up on c1's vote", seed)
                    .map(ClientReply::outcome).contains(Outcome.ABORTED_CONTENDED);

            c1Backups.forEach(sim::restart);
            assertInvariantsOnceQuiet(sim, seed);
            for (NodeId id : sim.nodesIn(C1)) {
                // Safety over liveness: the deposit may still commit once c1 has a quorum
                // again - once, never twice - and the aborted payment moves nothing.
                assertThat(sim.storage(id).account(deposited).orElseThrow().checking())
                        .as("seed %d, %s", seed, id).isIn(C, C + 5);
                assertThat(sim.storage(id).account(paidInto)).as("seed %d, %s", seed, id)
                        .contains(new AccountState(paidInto, S, C));
            }
            for (NodeId id : sim.nodesIn(C2)) {
                assertThat(sim.storage(id).account(payer)).as("seed %d, %s", seed, id).contains(new AccountState(payer, S, C));
            }
        }
    }

    @Test
    @DisplayName("4.9/17.5: AMALGAMATE(N1, N2) and AMALGAMATE(N2, N1) at once across two clusters - no-wait aborts at least one without waiting for any timeout, and money is conserved")
    void crossedAmalgamatesCannotDeadlock() {
        Map<String, Integer> endings = new TreeMap<>();
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            settledLeaders(sim, seed);
            int n1 = sim.accountsOf(C1).getFirst();
            int n2 = sim.accountsOf(C2).getFirst();
            ClientRef forward = sim.submit(new Amalgamate(n1, n2));
            ClientRef backward = sim.submit(new Amalgamate(n2, n1));
            // Half of twoPcPrepareMs: an answer by now was not a vote timeout.
            sim.runForMillis(1_000);

            Outcome f = sim.reply(forward).map(ClientReply::outcome).orElse(null);
            Outcome b = sim.reply(backward).map(ClientReply::outcome).orElse(null);
            assertThat(List.of(Optional.ofNullable(f), Optional.ofNullable(b)))
                    .as("seed %d: both answered within 1 s, trace %s", seed, sim.trace()).allMatch(Optional::isPresent);
            assertThat(f).as("seed %d", seed).isIn(Outcome.COMMITTED, Outcome.ABORTED_CONTENDED);
            assertThat(b).as("seed %d", seed).isIn(Outcome.COMMITTED, Outcome.ABORTED_CONTENDED);
            assertThat(f == Outcome.COMMITTED && b == Outcome.COMMITTED).as("seed %d: both cannot commit", seed).isFalse();
            endings.merge(f + " / " + b, 1, Integer::sum);

            Map<Integer, AccountState> expected = f == Outcome.COMMITTED
                    ? Map.of(n1, new AccountState(n1, 0, 0), n2, new AccountState(n2, S, C + S + C))
                    : b == Outcome.COMMITTED
                    ? Map.of(n2, new AccountState(n2, 0, 0), n1, new AccountState(n1, S, C + S + C))
                    : Map.of();
            assertThat(sim.runUntilQuiet(5_000)).as("seed %d: settles", seed).isTrue();
            assertThat(assertReplicasMatch(sim, seed, expected)).as("seed %d: I1", seed)
                    .isEqualTo(ShardedSim.ACCOUNTS * (S + C));
            new InvariantChecker(sim).checkQuiescent("seed " + seed);
        }
        System.out.println("4.9 crossed AMALGAMATEs (forward / backward) over " + SEEDS + " seeds: " + endings);
        assertThat(endings).as("the truly crossed case - each blocking the other - happened")
                .containsKey(Outcome.ABORTED_CONTENDED + " / " + Outcome.ABORTED_CONTENDED);
    }

    @Test
    @DisplayName("4.7: cross-shard AMALGAMATEs move exactly S + C as it stood, and leave N1 at (0, 0), on every replica")
    void crossShardAmalgamates() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            Map<ClusterId, NodeId> leaders = settledLeaders(sim, seed);

            // A deposit into each N1 first, so M is not just the seeded S + C.
            Random workload = new Random(seed);
            List<int[]> pairs = new ArrayList<>();
            List<ClientRef> deposits = new ArrayList<>();
            Map<Integer, AccountState> expected = new HashMap<>();
            long deposited = 0;
            for (int i = 0; i < 30; i++) {
                int n1 = sim.accountsOf(sim.clusters().get(i % 3)).get(i);
                int n2 = sim.accountsOf(sim.clusters().get((i + 1) % 3)).get(100 + i);
                long d = 1 + workload.nextInt(20);
                deposits.add(sim.submit(new DepositChecking(n1, d)));
                pairs.add(new int[]{n1, n2});
                expected.put(n1, new AccountState(n1, 0, 0));
                expected.put(n2, new AccountState(n2, S, C + S + C + d));
                deposited += d;
            }
            sim.runForMillis(500);
            assertAllCommitted(sim, deposits, seed);
            List<ClientRef> amalgamates = pairs.stream().map(p -> sim.submit(new Amalgamate(p[0], p[1]))).toList();
            sim.runForMillis(2_000);

            assertAllCommitted(sim, amalgamates, seed);
            assertThat(assertReplicasMatch(sim, seed, expected)).as("seed %d: I1", seed)
                    .isEqualTo(ShardedSim.ACCOUNTS * (S + C) + deposited);
            assertLeadersHoldNothing(sim, leaders, seed);
        }
    }

    @Test
    @DisplayName("4.6/4.7: an aborted cross-shard AMALGAMATE leaves N1 with BOTH balances - nothing was zeroed to restore")
    void abortedAmalgamateLeavesBothBalances() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            Map<ClusterId, NodeId> leaders = settledLeaders(sim, seed);
            // c2 prepares, but its YES never arrives: c1 times out, and c2 must abort its 'P'.
            sim.drop(msg -> msg instanceof Payload.TpcPrepared, Integer.MAX_VALUE);
            ClientRef client = sim.submit(new Amalgamate(sim.accountsOf(C1).getFirst(), sim.accountsOf(C2).getFirst()));
            sim.runForMillis(4_000);

            assertThat(sim.reply(client)).as("seed %d", seed).map(ClientReply::outcome).contains(Outcome.ABORTED_CONTENDED);
            assertThat(assertReplicasMatch(sim, seed, Map.of())).as("seed %d: I1 after an abort", seed)
                    .isEqualTo(ShardedSim.ACCOUNTS * (S + C));
            assertLeadersHoldNothing(sim, leaders, seed);
        }
    }

    @Test
    @DisplayName("4.7: a c1 backup that missed AMALGAMATE's 'C' commit applies it before a later deposit on N1, as the leader did")
    void backupThatMissedTheCommitKeepsTheLeadersOrder() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            ShardedSim sim = started(seed);
            Map<ClusterId, NodeId> leaders = settledLeaders(sim, seed);
            int n1 = sim.accountsOf(C1).getFirst();
            int n2 = sim.accountsOf(C2).getFirst();
            NodeId leader = leaders.get(C1);
            // The leader broadcasts to its peers in topology order, so the first COMMIT for the
            // 'C' is this backup's: it accepts the 'C' but never hears it was decided (11.2, THE
            // PRICE) - and it cannot catch up either, until the deposit after it has committed.
            NodeId backup = sim.nodesIn(C1).stream().filter(id -> !id.equals(leader)).findFirst().orElseThrow();
            sim.drop(leader, msg -> msg instanceof Payload.Commit c && c.phase() == Phase.COMMIT, 1);
            sim.drop(backup, msg -> msg instanceof Payload.CatchUpReq, Integer.MAX_VALUE);
            ClientRef amalgamate = sim.submit(new Amalgamate(n1, n2));
            sim.runForMillis(500);
            ClientRef deposit = sim.submit(new DepositChecking(n1, 5));
            sim.runForMillis(500);
            assertThat(sim.storage(backup).account(n1)).as("seed %d: %s holds the deposit back, behind the 'C'", seed, backup)
                    .contains(new AccountState(n1, S, C));
            sim.stopDropping();
            sim.runForMillis(2_000);

            assertAllCommitted(sim, List.of(amalgamate, deposit), seed);
            assertThat(assertReplicasMatch(sim, seed, Map.of(
                    n1, new AccountState(n1, 0, 5),
                    n2, new AccountState(n2, S, C + S + C))))
                    .as("seed %d: I1", seed).isEqualTo(ShardedSim.ACCOUNTS * (S + C) + 5);
        }
    }

    @Test
    @DisplayName("4.7: SERIAL and PARALLEL end in the same state with the same answers; SERIAL pays one consensus round more")
    void serialAndParallelAgree() {
        long[] parallel = new long[2];
        long[] serial = new long[2];
        for (long seed = 1; seed <= SEEDS; seed++) {
            MixedRun p = runMixedCrossShard(seed, Config.PrepareOrder.PARALLEL, parallel);
            MixedRun s = runMixedCrossShard(seed, Config.PrepareOrder.SERIAL, serial);

            assertThat(s.outcomes()).as("seed %d", seed).isEqualTo(p.outcomes());
            assertThat(s.accounts()).as("seed %d", seed).isEqualTo(p.accounts());
        }
        double parallelMillis = parallel[0] / 1e6 / parallel[1];
        double serialMillis = serial[0] / 1e6 / serial[1];
        System.out.printf("4.7 cross-shard commit latency, sim time, mean of %d: parallel %.2f ms, serial %.2f ms%n",
                parallel[1], parallelMillis, serialMillis);
        assertThat(serialMillis).as("SERIAL waits for c1's own 'P' before c2 hears anything").isGreaterThan(parallelMillis);
    }

    @Test
    @DisplayName("the same seed replays the same run, event for event")
    void sameSeedSameRun() {
        assertThat(scriptedRun(7)).isEqualTo(scriptedRun(7));
    }

    // ---- helpers ------------------------------------------------------------------

    private static ShardedSim started(long seed) {
        ShardedSim sim = new ShardedSim(seed);
        sim.startAll();
        sim.runForMillis(SETTLE_MILLIS);
        return sim;
    }

    /** Per cluster: exactly one up node leads, and every other up node of that cluster follows it. */
    private static Map<ClusterId, NodeId> settledLeaders(ShardedSim sim, long seed) {
        Map<ClusterId, NodeId> leaders = new TreeMap<>();
        for (ClusterId cluster : sim.clusters()) {
            List<NodeId> believers = sim.leadersOf(cluster);
            assertThat(believers).as("seed %d: %s leaders at %dms, trace %s", seed, cluster, sim.nowMillis(), sim.trace())
                    .hasSize(1);
            NodeId leader = believers.getFirst();
            for (NodeId id : sim.nodesIn(cluster)) {
                if (sim.isUp(id) && !id.equals(leader)) {
                    assertThat(sim.paxos(id).leaderHint()).as("seed %d: who %s follows", seed, id).isEqualTo(leader);
                }
            }
            leaders.put(cluster, leader);
        }
        return leaders;
    }

    /**
     * SEND_PAYMENT(c1's first account -> c2's first, 3), run until long after any timeout and
     * retry, and checked on every replica of both clusters: the halves applied once if it
     * committed and not at all if it aborted, no lock left, and neither 2PC half still holding
     * the transaction.
     */
    private static void assertOnePaymentEnds(ShardedSim sim, Map<ClusterId, NodeId> leaders, long seed, Outcome expected) {
        int n1 = sim.accountsOf(C1).getFirst();
        int n2 = sim.accountsOf(C2).getFirst();
        ClientRef client = sim.submit(new SendPayment(n1, n2, 3));
        sim.runForMillis(4_000);

        assertThat(sim.reply(client)).as("seed %d, trace %s", seed, sim.trace()).map(ClientReply::outcome).contains(expected);
        assertThat(sim.trace()).as("seed %d: the drop happened", seed).anyMatch(line -> line.endsWith(" lost"));
        long moved = expected == Outcome.COMMITTED ? 3 : 0;
        for (NodeId id : sim.nodesIn(C1)) {
            assertThat(sim.storage(id).account(n1)).as("seed %d, %s", seed, id).contains(new AccountState(n1, S, C - moved));
            assertThat(sim.txn(id).heldLocks()).as("seed %d, %s: I5", seed, id).isEmpty();
        }
        for (NodeId id : sim.nodesIn(C2)) {
            assertThat(sim.storage(id).account(n2)).as("seed %d, %s, trace %s", seed, id, sim.trace())
                    .contains(new AccountState(n2, S, C + moved));
            assertThat(sim.txn(id).heldLocks()).as("seed %d, %s: I5", seed, id).isEmpty();
        }
        assertThat(sim.txn(leaders.get(C1)).coordinator().activeTxns()).as("seed %d: the ACK arrived", seed).isEmpty();
        assertThat(sim.txn(leaders.get(C2)).participant().activeTxns()).as("seed %d", seed).isEmpty();
    }

    /**
     * ARCHITECTURE 11.5's window: c1's leader resolves {@code op}, ships c2's half in
     * TPC_PREPARE, and dies before its own 'P' reaches anyone else - so the 'P' is never
     * chosen, and c2 is left holding one it may not decide alone. It asks the next c1 leader,
     * which answers ABORTED, and nothing moves.
     */
    private static void crashInTheReadResolutionWindow(long seed, BiFunction<Integer, Integer, Operation> op) {
        ShardedSim sim = started(seed);
        Map<ClusterId, NodeId> leaders = settledLeaders(sim, seed);
        sim.drop(leaders.get(C1), msg -> msg instanceof Payload.Accept a && a.phase() == Phase.PREPARE,
                Integer.MAX_VALUE);
        int n1 = sim.accountsOf(C1).getFirst();
        int n2 = sim.accountsOf(C2).getFirst();
        ClientRef client = sim.submit(op.apply(n1, n2));
        sim.runForMillis(150);
        sim.crash(leaders.get(C1));
        sim.runForMillis(8_000);

        assertThat(sim.reply(client)).as("seed %d: lost with the leader, as a real client's would be", seed).isEmpty();
        assertSettledOnUpNodes(sim, seed, n1, n2, 0);
        for (NodeId id : sim.nodesIn(C1)) {
            if (sim.isUp(id)) {
                assertThat(sim.storage(id).account(n1)).as("seed %d, %s: N1 keeps both balances", seed, id)
                        .contains(new AccountState(n1, S, C));
                assertThat(sim.storage(id).logEntriesBetween(1, Long.MAX_VALUE))
                        .as("seed %d, %s: the 'P' was never chosen", seed, id)
                        .noneMatch(e -> e.phase() == Phase.PREPARE);
            }
        }
    }

    /**
     * Every replica of every cluster holds exactly {@code expected} for the accounts it names
     * and (S, C) for every other, no lock is left (I5), and every executed 'P' has exactly one
     * executed outcome. Returns the money in the system, for I1.
     */
    private static long assertReplicasMatch(ShardedSim sim, long seed, Map<Integer, AccountState> expected) {
        long total = 0;
        for (ClusterId cluster : sim.clusters()) {
            List<AccountState> accounts = sim.accountsOf(cluster).stream()
                    .map(id -> expected.getOrDefault(id, new AccountState(id, S, C))).toList();
            for (NodeId id : sim.nodesIn(cluster)) {
                MemoryStorage storage = sim.storage(id);
                assertThat(storage.snapshotAccounts()).as("seed %d, %s, trace %s", seed, id, sim.trace()).isEqualTo(accounts);
                assertThat(sim.txn(id).heldLocks()).as("seed %d, %s: I5", seed, id).isEmpty();
                for (LogEntry entry : storage.logEntriesBetween(1, storage.lastAppliedSeq())) {
                    if (entry.phase() == Phase.PREPARE) {
                        assertThat(executedOutcomes(storage, entry.seq()))
                                .as("seed %d, %s: seq %d's 'P' has exactly one outcome", seed, id, entry.seq())
                                .isEqualTo(1);
                    }
                }
            }
            for (AccountState account : accounts) total += account.savings() + account.checking();
        }
        return total;
    }

    private static void assertLeadersHoldNothing(ShardedSim sim, Map<ClusterId, NodeId> leaders, long seed) {
        for (NodeId leader : leaders.values()) {
            assertThat(sim.txn(leader).coordinator().activeTxns()).as("seed %d: every ACK arrived", seed).isEmpty();
            assertThat(sim.txn(leader).participant().activeTxns()).as("seed %d", seed).isEmpty();
        }
    }

    /** What one run of the mixed workload ended in: every reply in submission order, and each cluster's accounts. */
    private record MixedRun(List<Outcome> outcomes, Map<ClusterId, List<AccountState>> accounts) {}

    /**
     * Thirty cross-shard operations, each on accounts nothing else touches - AMALGAMATE or
     * SEND_PAYMENT, chosen from the seed, so the same seed is the same workload whatever the
     * prepare order. Checks that every replica of a cluster agrees, and adds the committed
     * operations' latencies into {@code latency}: [0] the sum in nanos, [1] the count.
     */
    private static MixedRun runMixedCrossShard(long seed, Config.PrepareOrder order, long[] latency) {
        ShardedSim sim = new ShardedSim(seed, order);
        sim.startAll();
        sim.runForMillis(SETTLE_MILLIS);
        settledLeaders(sim, seed);

        Random workload = new Random(seed);
        List<ClientRef> clients = new ArrayList<>();
        for (int i = 0; i < 30; i++) {
            int n1 = sim.accountsOf(sim.clusters().get(i % 3)).get(i);
            int n2 = sim.accountsOf(sim.clusters().get((i + 1) % 3)).get(100 + i);
            clients.add(sim.submit(workload.nextBoolean()
                    ? new Amalgamate(n1, n2)
                    : new SendPayment(n1, n2, 1 + workload.nextInt(15))));
        }
        sim.runForMillis(2_000);

        List<Outcome> outcomes = new ArrayList<>();
        for (ClientRef client : clients) {
            Optional<ClientReply> reply = sim.reply(client);
            assertThat(reply).as("seed %d, %s: reply to %s", seed, order, client).isPresent();
            outcomes.add(reply.get().outcome());
            if (reply.get().outcome() == Outcome.COMMITTED) {
                latency[0] += sim.latencyNanos(client).orElseThrow();
                latency[1]++;
            }
        }
        Map<ClusterId, List<AccountState>> accounts = new TreeMap<>();
        for (ClusterId cluster : sim.clusters()) {
            for (NodeId id : sim.nodesIn(cluster)) {
                List<AccountState> snapshot = sim.storage(id).snapshotAccounts();
                List<AccountState> first = accounts.putIfAbsent(cluster, snapshot);
                if (first != null) {
                    assertThat(snapshot).as("seed %d, %s: %s agrees with its cluster", seed, order, id).isEqualTo(first);
                }
            }
        }
        return new MixedRun(outcomes, accounts);
    }

    /**
     * After a leader crash, on every node still up: n1 and n2 moved by exactly {@code moved}
     * (nothing, for an abort), no lock left (I5), every executed 'P' has exactly one executed
     * outcome, and each cluster's leader holds no transaction in either 2PC half.
     */
    private static void assertSettledOnUpNodes(ShardedSim sim, long seed, int n1, int n2, long moved) {
        for (ClusterId cluster : List.of(C1, C2)) {
            int account = cluster.equals(C1) ? n1 : n2;
            long checking = cluster.equals(C1) ? C - moved : C + moved;
            for (NodeId id : sim.nodesIn(cluster)) {
                if (!sim.isUp(id)) {
                    continue;
                }
                MemoryStorage storage = sim.storage(id);
                assertThat(storage.account(account)).as("seed %d, %s, trace %s", seed, id, sim.trace())
                        .contains(new AccountState(account, S, checking));
                assertThat(sim.txn(id).heldLocks()).as("seed %d, %s: I5", seed, id).isEmpty();
                for (LogEntry entry : storage.logEntriesBetween(1, storage.lastAppliedSeq())) {
                    if (entry.phase() == Phase.PREPARE) {
                        assertThat(executedOutcomes(storage, entry.seq()))
                                .as("seed %d, %s: seq %d's 'P' has exactly one outcome", seed, id, entry.seq())
                                .isEqualTo(1);
                    }
                }
            }
            List<NodeId> leaders = sim.leadersOf(cluster);
            assertThat(leaders).as("seed %d: %s has a leader again", seed, cluster).hasSize(1);
            assertThat(sim.txn(leaders.getFirst()).coordinator().activeTxns()).as("seed %d", seed).isEmpty();
            assertThat(sim.txn(leaders.getFirst()).participant().activeTxns()).as("seed %d", seed).isEmpty();
        }
    }

    /** Runs a millisecond at a time until {@code client} has its reply, for at most two seconds. */
    private static Optional<ClientReply> awaitReplyStepByStep(ShardedSim sim, ClientRef client) {
        for (int waited = 0; waited < 2_000 && sim.reply(client).isEmpty(); waited++) {
            sim.runForMillis(1);
        }
        return sim.reply(client);
    }

    /** Waits for the system to stop moving, then puts every invariant to it (ROADMAP 4.9). */
    private static void assertInvariantsOnceQuiet(ShardedSim sim, long seed) {
        assertThat(sim.runUntilQuiet(10_000)).as("seed %d: settles, trace %s", seed, sim.trace()).isTrue();
        new InvariantChecker(sim).checkQuiescent("seed " + seed);
    }

    /** How many of the 'C' and 'A' rows at {@code seq} have executed. */
    private static long executedOutcomes(MemoryStorage storage, long seq) {
        return Stream.of(Phase.COMMIT, Phase.ABORT)
                .filter(phase -> storage.logEntry(seq, phase)
                        .filter(e -> e.status() == EntryStatus.EXECUTED).isPresent())
                .count();
    }

    private static void assertAllCommitted(ShardedSim sim, List<ClientRef> clients, long seed) {
        for (ClientRef client : clients) {
            assertThat(sim.reply(client)).as("seed %d: reply to %s, trace %s", seed, client, sim.trace())
                    .map(ClientReply::outcome).contains(Outcome.COMMITTED);
        }
    }

    private static List<String> scriptedRun(long seed) {
        ShardedSim sim = started(seed);
        for (int i = 1; i <= 5; i++) {
            sim.submit(new DepositChecking(i, i));
            sim.submit(new DepositChecking(6000 + i, i));
        }
        sim.runForMillis(500);
        sim.crash(sim.leadersOf(C3).getFirst());
        sim.runForMillis(4_000);
        return sim.trace();
    }
}
