package io.shardbank.txn;

import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.Operation;
import io.shardbank.core.op.TransactSavings;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.WriteCheck;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.AccountState;
import io.shardbank.core.types.log.EntryStatus;
import io.shardbank.core.types.log.LogEntry;
import io.shardbank.core.types.log.Phase;
import io.shardbank.shard.Route;
import io.shardbank.shard.Router;
import io.shardbank.storage.memory.MemoryStorage;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * ARCHITECTURE 17.2's invariants over a {@link ShardedSim}, in one place (ROADMAP 4.9), so a
 * scenario test, the randomized chaos run and the C=1/C=3 differential all ask the same
 * questions. Two entry points, because the invariants come in two kinds:
 *
 * <ul>
 *   <li>{@link #checkAlways} - true at every instant, mid-crash and mid-partition included,
 *       on every node's storage whether the node is up or not (a crash keeps storage).
 *       Call it as often as is affordable: I3 and I11 compare against what earlier calls
 *       saw, so they only see as much history as they were shown.</li>
 *   <li>{@link #checkQuiescent} - only once {@link ShardedSim#quiet()}: conservation,
 *       atomicity across clusters and no leftovers need the system to have stopped moving.</li>
 * </ul>
 *
 * Not checked here: I6(b)/(c), which is waiting on the open negative-M question (ROADMAP
 * 4.7 - an AMALGAMATE of an overdrawn account moves the debt, so a negative checking balance
 * can have a licensed cause other than WRITE_CHECK); I8 (no resharding until M8); I10 (the
 * digest needs node support - replica agreement at quiescence covers its end state).
 */
final class InvariantChecker {

    private record Row(long seq, Phase phase) {}

    private final ShardedSim sim;
    /** I3: every row each node has shown as chosen, with the value it had then. */
    private final Map<NodeId, Map<Row, LogValue>> chosenSeen = new HashMap<>();
    /** I11: the highest fees_collected each node has shown. */
    private final Map<NodeId, Long> feesSeen = new HashMap<>();

    InvariantChecker(ShardedSim sim) {
        this.sim = sim;
    }

    /**
     * I2 agreement (one value per chosen row, and one row per role per seq), I3 prefix
     * stability, I4 for outcomes chosen so far, I6(a) savings never negative, I7 no gaps in
     * execution, I9 arity discipline and I11 fees never decrease.
     *
     * @param context goes into every failure message: the seed and the moment, at least
     */
    void checkAlways(String context) {
        Map<TxnId, Map<ClusterId, Phase>> outcomes = new HashMap<>();
        for (ClusterId cluster : sim.clusters()) {
            Map<Row, LogValue> chosen = new HashMap<>();
            for (NodeId id : sim.nodesIn(cluster)) {
                MemoryStorage storage = sim.storage(id);
                Map<Row, LogEntry> log = new HashMap<>();
                for (LogEntry entry : storage.logEntriesBetween(1, Long.MAX_VALUE)) {
                    Row row = new Row(entry.seq(), entry.phase());
                    log.put(row, entry);
                    checkArity(id, entry, context);
                    if (entry.status() == EntryStatus.ACCEPTED) {
                        continue;
                    }
                    LogValue other = chosen.putIfAbsent(row, entry.logValue());
                    if (other != null && !other.equals(entry.logValue())) {
                        violated("I2 agreement", context, cluster + " seq " + entry.seq() + " " + entry.phase()
                                + ": " + id + " has " + entry.logValue() + ", another node has " + other);
                    }
                    if (entry.phase() == Phase.COMMIT || entry.phase() == Phase.ABORT) {
                        TxnId txnId = entry.logValue().resolved().txnId();
                        Phase before = outcomes.computeIfAbsent(txnId, t -> new TreeMap<>()).put(cluster, entry.phase());
                        if (before != null && before != entry.phase()) {
                            violated("I4 atomicity", context, txnId + " is both " + before + " and "
                                    + entry.phase() + " in " + cluster);
                        }
                    }
                }
                checkStable(id, log, context);
                checkNoGaps(id, storage, log, context);
                checkAccountsAndFees(id, storage, context);
            }
            checkOneRowPerRole(cluster, chosen, context);
        }
        for (Map.Entry<TxnId, Map<ClusterId, Phase>> e : outcomes.entrySet()) {
            if (e.getValue().values().stream().distinct().count() > 1) {
                violated("I4 atomicity", context, e.getKey() + " ended differently in different clusters: " + e.getValue());
            }
        }
    }

    /**
     * Everything in {@link #checkAlways}, plus, on a system that has stopped moving: replica
     * agreement on balances and fees, I1 conservation, I4 completeness (both halves of every
     * cross-shard transaction ended, and the same way) and I5 no orphan locks.
     */
    void checkQuiescent(String context) {
        if (!sim.quiet()) {
            violated("quiescence", context, "the system is still moving - call runUntilQuiet first. Trace "
                    + tail(sim.trace()));
        }
        checkAlways(context);

        long money = 0;
        long expected = ShardedSim.ACCOUNTS * (ShardedSim.INITIAL_SAVINGS + ShardedSim.INITIAL_CHECKING);
        Map<TxnId, Map<ClusterId, Phase>> outcomes = new HashMap<>();
        Map<TxnId, ClusterId> coordinators = new HashMap<>();
        Map<TxnId, ClusterId> participants = new HashMap<>();
        for (ClusterId cluster : sim.clusters()) {
            NodeId leader = sim.leadersOf(cluster).getFirst();
            MemoryStorage reference = sim.storage(leader);
            for (NodeId id : sim.nodesIn(cluster)) {
                if (!sim.isUp(id)) {
                    continue;
                }
                MemoryStorage storage = sim.storage(id);
                if (!storage.snapshotAccounts().equals(reference.snapshotAccounts())
                        || storage.feesCollected() != reference.feesCollected()
                        || storage.lastAppliedSeq() != reference.lastAppliedSeq()) {
                    violated("replica agreement", context, id + " differs from its leader " + leader
                            + " (applied " + storage.lastAppliedSeq() + " vs " + reference.lastAppliedSeq()
                            + ", fees " + storage.feesCollected() + " vs " + reference.feesCollected() + ")");
                }
                if (!sim.txn(id).heldLocks().isEmpty()) {
                    violated("I5 no orphan locks", context, id + " still holds " + sim.txn(id).heldLocks());
                }
            }
            for (AccountState account : reference.snapshotAccounts()) {
                money += account.savings() + account.checking();
            }
            money += reference.feesCollected();
            for (LogEntry entry : reference.logEntriesBetween(1, reference.lastAppliedSeq())) {
                if (entry.status() != EntryStatus.EXECUTED) {
                    continue;
                }
                switch (entry.phase()) {
                    // I1's only legitimate sources and sinks: money arrives with a deposit and
                    // leaves with a check, and moves either way with a TRANSACT_SAVINGS (7.2).
                    // A penalty moves money into fees, which are counted.
                    case SINGLE -> expected += externalFlow(entry.logValue().origin());
                    case PREPARE -> {
                        TxnId txnId = entry.logValue().resolved().txnId();
                        (entry.logValue().origin() != null ? coordinators : participants).put(txnId, cluster);
                        long ended = executedOutcomes(reference, entry.seq());
                        if (ended != 1) {
                            violated("I5", context, cluster + " seq " + entry.seq() + "'s 'P' (" + txnId + ") has "
                                    + ended + " executed outcomes, not exactly one");
                        }
                    }
                    case COMMIT, ABORT -> outcomes.computeIfAbsent(entry.logValue().resolved().txnId(),
                            t -> new TreeMap<>()).put(cluster, entry.phase());
                }
            }
        }
        if (money != expected) {
            violated("I1 conservation", context, "accounts + fees = " + money + ", but the seeded money plus "
                    + "executed deposits and savings transactions minus executed checks is " + expected);
        }
        // A committed coordinator means a committed participant. A participant's 'P' with no
        // coordinator 'P' beside it is the read-resolution window (11.5): it may only abort.
        for (Map.Entry<TxnId, ClusterId> e : coordinators.entrySet()) {
            Phase mine = outcomes.get(e.getKey()).get(e.getValue());
            if (mine == Phase.COMMIT && !participants.containsKey(e.getKey())) {
                violated("I4 atomicity", context, e.getKey() + " committed in coordinator " + e.getValue()
                        + " but no participant ever prepared it");
            }
        }
        for (Map.Entry<TxnId, ClusterId> e : participants.entrySet()) {
            Map<ClusterId, Phase> ended = outcomes.get(e.getKey());
            Phase theirs = ended.get(e.getValue());
            if (!coordinators.containsKey(e.getKey()) && theirs != Phase.ABORT) {
                violated("I4 atomicity", context, e.getKey() + " ended " + theirs + " in participant " + e.getValue()
                        + " although its coordinator never logged it");
            }
            if (coordinators.containsKey(e.getKey()) && ended.get(coordinators.get(e.getKey())) != theirs) {
                violated("I4 atomicity", context, e.getKey() + " ended " + ended);
            }
        }
    }

    // ---- the parts --------------------------------------------------------------

    /**
     * I9: only SEND_PAYMENT and AMALGAMATE ever get a 'P', 'C' or 'A', and a coordinator's
     * 'P' - the one that carries the operation - only when its accounts span two clusters.
     */
    private void checkArity(NodeId id, LogEntry entry, String context) {
        if (entry.phase() == Phase.SINGLE) {
            return;
        }
        LogValue value = entry.logValue();
        if (!value.resolved().type().canRunTwoPhaseCommit()) {
            violated("I9 arity discipline", context, id + " seq " + entry.seq() + " " + entry.phase()
                    + " is a " + value.resolved().type());
        }
        if (entry.phase() == Phase.PREPARE && value.origin() != null
                && !(Router.route(sim.shardMap(), value.origin()) instanceof Route.CrossShard)) {
            violated("I9 arity discipline", context, id + " seq " + entry.seq() + " runs 2PC for single-shard "
                    + value.origin());
        }
    }

    /** I3: a row this node once showed as chosen is still there, still chosen, with the same value. */
    private void checkStable(NodeId id, Map<Row, LogEntry> log, String context) {
        Map<Row, LogValue> seen = chosenSeen.computeIfAbsent(id, k -> new HashMap<>());
        for (Map.Entry<Row, LogValue> e : seen.entrySet()) {
            LogEntry now = log.get(e.getKey());
            if (now == null || now.status() == EntryStatus.ACCEPTED || !now.logValue().equals(e.getValue())) {
                violated("I3 prefix stability", context, id + " seq " + e.getKey().seq() + " " + e.getKey().phase()
                        + " was chosen as " + e.getValue() + ", and is now " + now);
            }
        }
        for (LogEntry entry : log.values()) {
            if (entry.status() != EntryStatus.ACCEPTED) {
                seen.putIfAbsent(new Row(entry.seq(), entry.phase()), entry.logValue());
            }
        }
    }

    /** I7: seqs 1..lastApplied each executed exactly one main row ('N' or 'P'), with no gap. */
    private static void checkNoGaps(NodeId id, MemoryStorage storage, Map<Row, LogEntry> log, String context) {
        for (long seq = 1; seq <= storage.lastAppliedSeq(); seq++) {
            int executed = 0;
            for (Phase main : List.of(Phase.SINGLE, Phase.PREPARE)) {
                LogEntry entry = log.get(new Row(seq, main));
                if (entry != null && entry.status() == EntryStatus.EXECUTED) executed++;
            }
            if (executed != 1) {
                violated("I7 execution order", context, id + " applied up to " + storage.lastAppliedSeq()
                        + " but executed " + executed + " main rows at seq " + seq);
            }
        }
    }

    /** I6(a) and I11. */
    private void checkAccountsAndFees(NodeId id, MemoryStorage storage, String context) {
        for (AccountState account : storage.snapshotAccounts()) {
            if (account.savings() < 0) {
                violated("I6(a) savings never negative", context, id + " has " + account);
            }
        }
        long fees = storage.feesCollected();
        Long before = feesSeen.put(id, fees);
        if (before != null && fees < before) {
            violated("I11 fee monotonicity", context, id + " fees went from " + before + " to " + fees);
        }
    }

    /**
     * The other half of I2: per seq, at most one main row ('N' or 'P') and one outcome ('C'
     * or 'A') is chosen anywhere in the cluster, and an outcome only ever sits beside its own
     * transaction's 'P'. Beside another's, no replica could execute that seq or anything
     * after it - bench run 4 stopped a live cluster that way (ROADMAP 7.4).
     */
    private static void checkOneRowPerRole(ClusterId cluster, Map<Row, LogValue> chosen, String context) {
        Map<Long, List<Phase>> bySeq = new TreeMap<>();
        for (Row row : chosen.keySet()) {
            bySeq.computeIfAbsent(row.seq(), s -> new ArrayList<>()).add(row.phase());
        }
        for (Map.Entry<Long, List<Phase>> e : bySeq.entrySet()) {
            List<Phase> phases = e.getValue();
            boolean twoMains = phases.contains(Phase.SINGLE) && phases.contains(Phase.PREPARE);
            boolean twoOutcomes = phases.contains(Phase.COMMIT) && phases.contains(Phase.ABORT);
            boolean strayOutcome = phases.contains(Phase.SINGLE)
                    && (phases.contains(Phase.COMMIT) || phases.contains(Phase.ABORT));
            if (twoMains || twoOutcomes || strayOutcome) {
                violated("I2 agreement", context, cluster + " seq " + e.getKey() + " has chosen rows " + phases);
            }
            LogValue prepare = chosen.get(new Row(e.getKey(), Phase.PREPARE));
            for (Phase outcome : List.of(Phase.COMMIT, Phase.ABORT)) {
                LogValue row = chosen.get(new Row(e.getKey(), outcome));
                if (prepare != null && row != null && !row.resolved().txnId().equals(prepare.resolved().txnId())) {
                    violated("I2 agreement", context, cluster + " seq " + e.getKey() + " has the " + outcome + " of "
                            + row.resolved().txnId() + " beside the 'P' of " + prepare.resolved().txnId());
                }
            }
        }
    }

    private static long externalFlow(Operation origin) {
        return switch (origin) {
            case DepositChecking d -> d.v();
            case WriteCheck w -> -w.v();
            // ROADMAP 7.2: money into savings, or out of it when V < 0. Only an executed
            // entry gets here, and one refused for funds never reached the log.
            case TransactSavings t -> t.v();
            case null, default -> 0;
        };
    }

    private static long executedOutcomes(MemoryStorage storage, long seq) {
        return List.of(Phase.COMMIT, Phase.ABORT).stream()
                .filter(phase -> storage.logEntry(seq, phase).filter(e -> e.status() == EntryStatus.EXECUTED).isPresent())
                .count();
    }

    private static List<String> tail(List<String> trace) {
        return trace.subList(Math.max(0, trace.size() - 40), trace.size());
    }

    private static void violated(String invariant, String context, String detail) {
        throw new AssertionError(context + ": " + invariant + " violated - " + detail);
    }
}
