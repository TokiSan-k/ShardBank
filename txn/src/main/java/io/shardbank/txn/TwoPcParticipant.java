package io.shardbank.txn;

import io.shardbank.consensus.PaxosCore;
import io.shardbank.core.config.Config;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.AccountRef;
import io.shardbank.core.op.LockMode;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.ResolvedTxn;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.TimerId;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.AccountState;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.AbortReason;
import io.shardbank.core.types.message.Payload;
import io.shardbank.core.types.message.TxnOutcome;
import io.shardbank.shard.ShardMap;
import io.shardbank.storage.StorageEngine;
import io.shardbank.storage.exception.StorageException;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * ARCHITECTURE 11.1, participant side (ROADMAP 4.1): the cluster that owns N2. It applies
 * the deltas it is sent and never recomputes them, so nothing in here switches on the
 * operation type (11.1, THE PARTICIPANT NEVER RECOMPUTES).
 *
 * <p>Pure, like the coordinator. Only this cluster's leader acts: the coordinator does not
 * know which node leads here and sends to all of them, so a backup drops what it gets.
 *
 * <p>Its vote is about resources - the lock, ownership, a well-formed message - never about
 * business logic, which all lives with N1 (11.4). And once it has voted YES it never decides
 * alone: from PREPARED the only ways out are the coordinator's decision - pushed as
 * TPC_COMMIT or TPC_ABORT, or pulled with TPC_STATUS_REQ (11.6, THE ONE RULE). So its one
 * timer, TPC_STATUS, only ever asks, and must never get a job that aborts.
 *
 * <p>A new leader takes up the transactions its predecessor left here (recover, ROADMAP 4.8).
 */
public final class TwoPcParticipant {

    /** Not a seq yet: the 'P' has not executed. Real seqs start at 1. */
    private static final long NO_SEQ = 0;

    private enum Stage {
        /** N2 locked and 'P' proposed. The vote goes out once the 'P' has executed. */
        PREPARING,
        /** Voted YES. In doubt until the coordinator says which way it went. */
        PREPARED,
        /** 'C' or 'A' proposed. The ACK goes out once it has executed. */
        DECIDING
    }

    private static final class Txn {
        final TxnId id;
        final TxnType type;
        final ClusterId coordinatorCluster;
        final List<Integer> locked;
        /**
         * Where replies go: the coordinator node that wrote to us last. Null for a transaction
         * recovered from the log (ROADMAP 4.8) until one writes - replies then go to every node
         * of the coordinator cluster, and its leader picks them up.
         */
        NodeId coordinator;
        Stage stage = Stage.PREPARING;
        long seq = NO_SEQ;
        /**
         * The coordinator's decision. Normally it arrives while PREPARED; one that arrives
         * earlier is kept until the 'P' executes and there is a seq to put it at.
         */
        Phase decision;
        /** PREPARED: ticks seen so far. Past twoPCPrepareMs worth, each tick asks how it ended. */
        int ticksPrepared;

        Txn(TxnId id, TxnType type, ClusterId coordinatorCluster, List<Integer> locked, NodeId coordinator) {
            this.id = id;
            this.type = type;
            this.coordinatorCluster = coordinatorCluster;
            this.locked = List.copyOf(locked);
            this.coordinator = coordinator;
        }
    }

    private final PaxosCore paxos;
    /** The node's one lock table, shared with TxnCore and the coordinator (see TxnCore). */
    private final LockManager locks;
    private final StorageEngine storage;
    private final ShardMap shardMap;
    private final Topology topology;
    private final ClusterId myCluster;
    private final NavigableMap<TxnId, Txn> txns = new TreeMap<>();

    /** One TPC_STATUS tick while anything is PREPARED; same generation rule as the coordinator's. */
    private long tickGeneration;
    private boolean tickArmed;

    TwoPcParticipant(PaxosCore paxos, LockManager locks, StorageEngine storage, ShardMap shardMap) {
        this.paxos = Objects.requireNonNull(paxos, "paxos");
        this.locks = Objects.requireNonNull(locks, "locks");
        this.storage = Objects.requireNonNull(storage, "storage");
        this.shardMap = Objects.requireNonNull(shardMap, "shardMap");
        this.topology = paxos.topology();
        this.myCluster = paxos.cluster();
    }

    /**
     * 11.1 participant step 1: check the message, lock N2, and propose the deltas as this
     * cluster's 'P' exactly as received. No answer yet - YES waits until the 'P' has executed
     * (onPrepareExecuted), because a YES promises this cluster can apply the deltas on a
     * TPC_COMMIT whatever happens to its leader, and only a decided 'P' holds them that safely.
     */
    public List<Action> onPrepare(NodeId from, Payload.TpcPrepare msg) {
        if (!paxos.isLeader() || !fromCoordinatorCluster(from, msg.coordinatorCluster())) {
            return List.of();
        }
        Txn known = txns.get(msg.txnId());
        if (known != null) {
            // A duplicate gets the first copy's answer, once there is one.
            known.coordinator = from;
            return known.stage == Stage.PREPARED ? votedYes(known) : List.of();
        }

        Optional<AbortReason> refused = validate(msg);
        if (refused.isPresent()) {
            return voteNo(from, msg.txnId(), refused.get());
        }
        ResolvedTxn resolved = new ResolvedTxn(msg.txnId(), msg.opType(), msg.deltas(), 0);
        List<Integer> accounts = resolved.accounts();
        // accounts() is ascending, which is what tryAcquire insists on (7.5).
        List<AccountRef> plan = accounts.stream().map(id -> new AccountRef(id, LockMode.EXCLUSIVE)).toList();
        if (!locks.tryAcquire(plan, msg.txnId(), msg.opType())) {
            return voteNo(from, msg.txnId(), AbortReason.LOCK_CONFLICT);
        }

        boolean overdraws;
        try {
            // Under the lock, so no pipelined write to N2 can change the balance this reads.
            overdraws = overdrawsSavings(resolved);
        } catch (RuntimeException e) {
            locks.release(msg.txnId(), accounts);
            throw e;
        }
        if (overdraws) {
            locks.release(msg.txnId(), accounts);
            return voteNo(from, msg.txnId(), AbortReason.INVALID_DELTA);
        }
        // No origin and no client: this cluster never saw the request (7.3c, BY ROW). A throw
        // from propose keeps the lock, as in TxnCore: the entry may already be persisted.
        List<Action> accept = paxos.propose(Phase.PREPARE, LogValue.internal(resolved));
        txns.put(msg.txnId(), new Txn(msg.txnId(), msg.opType(), msg.coordinatorCluster(), accounts, from));
        return accept;
    }

    /**
     * This cluster's 'P' has executed: N2's deltas are decided and held in the log, still
     * unapplied, until a 'C' applies them. Now the YES can go - or, if the coordinator
     * already decided, that decision goes in at the 'P''s seq instead and no vote is sent.
     */
    public List<Action> onPrepareExecuted(long seq, LogValue value) {
        Txn txn = txns.get(value.resolved().txnId());
        if (txn == null || txn.stage != Stage.PREPARING) {
            return List.of();
        }
        txn.seq = seq;
        if (txn.decision != null) {
            return decide(txn, txn.decision);
        }
        return prepared(txn);
    }

    /** In doubt from here until the coordinator's decision arrives, or is asked for. */
    private List<Action> prepared(Txn txn) {
        txn.stage = Stage.PREPARED;
        List<Action> actions = new ArrayList<>(votedYes(txn));
        if (!tickArmed) {
            actions.add(armTick());
        }
        return actions;
    }

    /** 11.1 participant step 2. */
    public List<Action> onCommit(NodeId from, Payload.TpcCommit msg) {
        return onDecision(from, msg.txnId(), Phase.COMMIT);
    }

    /** 11.1 participant step 3. */
    public List<Action> onAbort(NodeId from, Payload.TpcAbort msg) {
        return onDecision(from, msg.txnId(), Phase.ABORT);
    }

    private List<Action> onDecision(NodeId from, TxnId txnId, Phase decision) {
        if (!paxos.isLeader()) {
            return List.of();
        }
        Txn txn = txns.get(txnId);
        if (txn == null) {
            return answerFinished(from, txnId, decision);
        }
        if (!fromCoordinatorCluster(from, txn.coordinatorCluster)) {
            return List.of();
        }
        if (txn.decision != null && txn.decision != decision) {
            throw new IllegalStateException(txnId + " was decided " + txn.decision + ", and now " + decision
                    + " from " + from + ": one transaction, one decision");
        }
        // The ACK goes to whoever decided, a new coordinator leader included.
        txn.coordinator = from;
        return switch (txn.stage) {
            case PREPARED -> decide(txn, decision);
            // Decided before this cluster's 'P' finished - an abort after a timeout, say.
            // Remembered: the outcome needs the 'P''s seq, and the 'P' has to go first.
            case PREPARING -> {
                txn.decision = decision;
                yield List.of();
            }
            // A duplicate. The ACK follows the outcome's execution.
            case DECIDING -> List.of();
        };
    }

    private List<Action> decide(Txn txn, Phase decision) {
        txn.stage = Stage.DECIDING;
        txn.decision = decision;
        LogValue outcome = LogValue.internal(new ResolvedTxn(txn.id, txn.type, List.of(), 0));
        return paxos.proposeOutcome(txn.seq, decision, outcome);
    }

    /**
     * The 'C' or 'A' has executed: for a commit, N2's deltas are applied; for an abort, they
     * never will be. Released only now, never earlier - a lock released before the 'C' would
     * let a new request resolve against the balance the 'C' is about to change.
     */
    public List<Action> onOutcomeExecuted(long seq, Phase phase, LogValue value) {
        Txn txn = txns.get(value.resolved().txnId());
        if (txn == null || txn.stage != Stage.DECIDING) {
            return List.of();
        }
        if (phase != txn.decision || seq != txn.seq) {
            throw new IllegalStateException(txn.id + " decided " + txn.decision + " at seq " + txn.seq
                    + " but executed " + phase + " at seq " + seq);
        }
        txns.remove(txn.id);
        locks.release(txn.id, txn.locked);
        // The outcome's own seq: the client's session token for this cluster (ROADMAP 6.3).
        return List.of(toCoordinator(txn, ackFor(txn.id, phase, seq)));
    }

    /**
     * ROADMAP 4.8: a 'P' of this cluster's that a previous leader left without an executed
     * outcome - handed over by TxnCore.onBecameLeader, with the outcome row the NEW_VIEW holds
     * for it, if any. Locks N2 until that outcome, as onPrepare does, and then:
     * <ul>
     *   <li>the view holds its 'C' or 'A': decided already, so it waits for that row to
     *       execute, and ACKs;</li>
     *   <li>the 'P' has not executed here yet: PREPARING, as if this leader had proposed it -
     *       it votes YES once the 'P' executes;</li>
     *   <li>the 'P' has executed, and no outcome: in doubt. It may not decide (THE ONE
     *       RULE), so it says YES again - c1 may still be waiting for the vote the old leader
     *       never sent - and asks how it ended on its first tick, without waiting out
     *       twoPCPrepareMs: it has waited for an unknown time already.</li>
     * </ul>
     * Who to answer is not in the row: until a node of the coordinator cluster writes,
     * replies go to all of them. The coordinator cluster is the minting node's (7.4).
     */
    List<Action> recover(long seq, LogValue prepare, boolean executed, Optional<Phase> logged) {
        ResolvedTxn resolved = prepare.resolved();
        List<Integer> accounts = resolved.accounts();
        locks.holdUntilExecuted(resolved.txnId(), resolved.type(), accounts);
        Txn txn = new Txn(resolved.txnId(), resolved.type(), topology.clusterOf(resolved.txnId().node()), accounts, null);
        txns.put(txn.id, txn);
        if (logged.isPresent()) {
            txn.seq = seq;
            txn.decision = logged.get();
            txn.stage = Stage.DECIDING;
            return List.of();
        }
        if (!executed) {
            return List.of();
        }
        txn.seq = seq;
        txn.ticksPrepared = statusAfterTicks();
        return prepared(txn);
    }

    /**
     * ROADMAP 4.8, the pull half of finishing a transaction (the coordinator's re-sends are
     * the push half). A transaction PREPARED for longer than twoPCPrepareMs asks the
     * coordinator cluster how it ended, on every tick until it learns. The coordinator's
     * TPC_COMMIT may be lost, or its leader may have died before sending it - and a new
     * coordinator leader does not know who is waiting, because its predecessor's memory of
     * who it owes a decision is gone. Asking never decides: the answer is the coordinator's.
     */
    public List<Action> onTick(TimerId timer) {
        // Re-armed since this firing was queued: a newer one is coming (TimerId).
        if (timer.generation() != tickGeneration) {
            return List.of();
        }
        tickArmed = false;
        if (!paxos.isLeader()) {
            return List.of();
        }
        List<Action> actions = new ArrayList<>();
        boolean waiting = false;
        for (Txn txn : txns.values()) {
            if (txn.stage != Stage.PREPARED) {
                continue;
            }
            waiting = true;
            if (++txn.ticksPrepared > statusAfterTicks()) {
                actions.add(new Action.Broadcast(topology.nodesIn(txn.coordinatorCluster),
                        new Payload.TpcStatusReq(paxos.header(), txn.id)));
            }
        }
        if (waiting) {
            actions.add(armTick());
        }
        return actions;
    }

    /**
     * The coordinator cluster's answer. COMMITTED and ABORTED are its decision, taken exactly
     * as a TPC_COMMIT or TPC_ABORT would be; UNKNOWN means not decided yet, and the next tick
     * asks again. An answer for a transaction no longer here is late - it has ended already.
     */
    public List<Action> onStatus(NodeId from, Payload.TpcStatusResp msg) {
        if (!txns.containsKey(msg.txnId()) || msg.outcome() == TxnOutcome.UNKNOWN) {
            return List.of();
        }
        return onDecision(from, msg.txnId(), msg.outcome() == TxnOutcome.COMMITTED ? Phase.COMMIT : Phase.ABORT);
    }

    /**
     * A decision for a transaction this node is not running:
     * <ul>
     *   <li>It finished here already - its ACK was lost and the coordinator is re-sending. The
     *       log says how it ended, so the ACK goes again.</li>
     *   <li>An ABORT, and nothing here says it ever ended: presumed abort (ROADMAP 4.5). The
     *       TPC_PREPARE never arrived, or was refused, or c1 timed out first - and aborting
     *       what was never prepared needs nothing done, so the ACK can go at once. Safe even
     *       if this cluster does hold an undecided 'P' for it somewhere this node cannot see:
     *       c1 has replicated the abort, so that 'P' can only ever end the same way, whoever
     *       asks c1 later (TPC_STATUS_REQ).</li>
     *   <li>A COMMIT, and nothing here says it ended. Every in-doubt 'P' is taken up when a
     *       node becomes leader (recover), so this is a leader that has been replaced and does
     *       not know it yet. Silence: the real leader answers.</li>
     * </ul>
     *
     * <p>Only the cluster that minted the txn may ask. A finished participant no longer holds
     * its coordinator's cluster, but the txnId names the node that minted it (7.3c, BY ROW).
     */
    private List<Action> answerFinished(NodeId from, TxnId txnId, Phase decision) {
        ClusterId sender = topology.clusterOf(from);
        // Checked against the sender's nodes rather than clusterOf(txnId.node()), which throws
        // for a node no cluster has - and this txnId came over the network.
        if (sender.equals(myCluster) || !topology.nodesIn(sender).contains(txnId.node())) {
            return List.of();
        }
        Optional<Phase> ended = storage.executedOutcome(txnId);
        if (ended.isEmpty()) {
            // Nothing here applied, so there is no seq a client would need to wait for.
            return decision == Phase.ABORT ? ack(from, txnId, Phase.ABORT, 0) : List.of();
        }
        if (ended.get() != decision) {
            throw new IllegalStateException(txnId + " ended " + ended.get() + " here, and now " + decision
                    + " from " + from + ": one transaction, one decision");
        }
        // The outcome row's seq is not kept beside the txn, but it has executed here, and its 'P'
        // before it, so the cursor is at or past it: a session token that high covers it (6.3).
        return ack(from, txnId, ended.get(), storage.lastAppliedSeq());
    }

    private List<Action> ack(NodeId coordinator, TxnId txnId, Phase outcome, long seq) {
        return List.of(new Action.Send(coordinator, ackFor(txnId, outcome, seq)));
    }

    private Payload ackFor(TxnId txnId, Phase outcome, long seq) {
        return new Payload.TpcAck(paxos.header(), txnId,
                outcome == Phase.COMMIT ? TxnOutcome.COMMITTED : TxnOutcome.ABORTED, seq);
    }

    /** To the coordinator node that wrote last; to every node of its cluster if none has since recovery. */
    private Action toCoordinator(Txn txn, Payload msg) {
        return txn.coordinator != null
                ? new Action.Send(txn.coordinator, msg)
                : new Action.Broadcast(topology.nodesIn(txn.coordinatorCluster), msg);
    }

    /** twoPCPrepareMs in ticks: by then c1 has either decided or given up on the vote. */
    private int statusAfterTicks() {
        Config.TimeoutConfig timeouts = paxos.timeouts();
        return (int) Math.ceilDiv(timeouts.twoPCPrepareMs(), timeouts.heartbeatMs());
    }

    private Action armTick() {
        tickArmed = true;
        return new Action.SetTimer(new TimerId(TimerId.Kind.TPC_STATUS, ++tickGeneration),
                paxos.timeouts().heartbeatMs());
    }

    /** Stopped leading: these can no longer be proposed. The next leader rebuilds them from the log (recover). */
    void onSteppedDown() {
        txns.clear();
        tickArmed = false;
    }

    /** The transactions this node is a participant in right now. A copy: for tests and PrintLocks (ROADMAP 3.6). */
    public SortedSet<TxnId> activeTxns() {
        return Collections.unmodifiableSortedSet(new TreeSet<>(txns.keySet()));
    }

    // ---- helpers ------------------------------------------------------------

    /**
     * 11.1, WHAT THE PARTICIPANT DOES VALIDATE - the parts that need no lock. A shape problem
     * means the coordinator has a bug; an account owned elsewhere means the two clusters'
     * maps disagree. Both are NO, never an exception: the message came over the network.
     */
    private Optional<AbortReason> validate(Payload.TpcPrepare msg) {
        if (!msg.opType().canRunTwoPhaseCommit() || msg.deltas().isEmpty()) {
            return Optional.of(AbortReason.INVALID_DELTA);
        }
        if (msg.deltas().stream().map(AccountDelta::accountId).distinct().count() != msg.deltas().size()) {
            return Optional.of(AbortReason.INVALID_DELTA);
        }
        for (AccountDelta delta : msg.deltas()) {
            if (!shardMap.contains(delta.accountId())) {
                return Optional.of(AbortReason.INVALID_DELTA);
            }
            if (!shardMap.owner(delta.accountId()).equals(myCluster)) {
                return Optional.of(AbortReason.NOT_OWNER);
            }
        }
        return Optional.empty();
    }

    /** 11.1: S(N2) >= 0 is this cluster's to protect, and checking it needs only N2's own row. */
    private boolean overdrawsSavings(ResolvedTxn resolved) {
        for (AccountDelta delta : resolved.deltas()) {
            AccountState row = storage.account(delta.accountId())
                    .orElseThrow(() -> new StorageException("account " + delta.accountId()
                            + " is owned by " + myCluster + " but is not in storage - was it seeded?"));
            if (delta.applyToSavings(row.savings()) < 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * A NO given before anything was locked or logged, so nothing in it has to survive a
     * crash: whether the coordinator hears this or hears nothing, it aborts - on the NO, or
     * on its vote timeout (ROADMAP 4.5).
     *
     * <p>Not replicated as an 'A' first, decided at 4.5 (ARCHITECTURE 11.4): only the side
     * that DECIDES must replicate before acting, because only its decision is something
     * others depend on. This NO decides nothing - c1 does, and replicates its own 'A'. An
     * 'A' here would also be a row with no 'P' at its seq, which nothing else needs.
     */
    private List<Action> voteNo(NodeId coordinator, TxnId txnId, AbortReason reason) {
        return List.of(new Action.Send(coordinator, new Payload.TpcAbortVote(paxos.header(), txnId, reason)));
    }

    private List<Action> votedYes(Txn txn) {
        return List.of(toCoordinator(txn, new Payload.TpcPrepared(paxos.header(), txn.id)));
    }

    /**
     * From a node of the cluster the message names as coordinator, and that cluster is not
     * this one: a TPC_PREPARE from inside this cluster is a misrouted message, and
     * coordinating with itself would mean locking N2 against its own coordinator.
     */
    private boolean fromCoordinatorCluster(NodeId from, ClusterId coordinatorCluster) {
        return !coordinatorCluster.equals(myCluster) && topology.clusterOf(from).equals(coordinatorCluster);
    }
}
