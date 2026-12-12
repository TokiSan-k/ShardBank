package io.shardbank.txn;

import io.shardbank.consensus.PaxosCore;
import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.config.Config;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.AccountRef;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.Operation;
import io.shardbank.core.op.ResolvedTxn;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.TimerId;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.core.types.message.Payload;
import io.shardbank.core.types.message.TxnOutcome;
import io.shardbank.shard.Route;
import io.shardbank.shard.Router;
import io.shardbank.shard.ShardMap;
import io.shardbank.storage.StorageEngine;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.SortedMap;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * ARCHITECTURE 11.1, coordinator side (ROADMAP 4.1): the cluster that owns N1 runs a
 * cross-shard SEND_PAYMENT or AMALGAMATE as two-phase commit, and writes every decision
 * into its own Paxos log before acting on it.
 *
 * <p>A pure state machine, like PaxosCore: every input is a method call, every output a
 * returned Action, and nothing here reads a clock or touches the network. One instance per
 * node, one {@link Txn} per transaction this node coordinates. The same node can coordinate
 * one transaction while it is the participant in another, which is why the role belongs to
 * the transaction and not to the node.
 *
 * <p>The decision needs two inputs, and they can arrive in either order:
 * <ul>
 *   <li>this cluster's own 'P' has executed - N1's half is decided and its seq is known;</li>
 *   <li>the participant's vote.</li>
 * </ul>
 * Only with both does it propose 'C' (YES) or 'A' (NO), at that seq. It waits for the 'P'
 * even after a NO, so that every 'A' sits beside the 'P' it cancels (PaxosCore.proposeOutcome).
 *
 * <p>A commit is answered only once c2 ACKs it, when both halves have executed; an abort as
 * soon as this cluster's 'A' has (onOutcomeExecuted says why the two differ).
 *
 * <p>One TPC_TICK runs while this node holds any transaction. It gives up on a vote that has
 * not come within twoPCPrepareMs - an ABORT, decided like a NO (ROADMAP 4.5) - and re-sends a
 * decision c2 has not ACKed (4.4).
 *
 * <p>A new leader takes up the transactions its predecessor left in doubt (recover), and
 * answers participants asking how one ended (onStatusRequest) - ROADMAP 4.8.
 */
public final class TwoPcCoordinator {

    /** Not a seq yet: the 'P' has not executed. Real seqs start at 1. */
    private static final long NO_SEQ = 0;

    private enum Stage {
        /** 'P' proposed and TPC_PREPARE sent. Waiting for the 'P' to execute and for the vote. */
        PREPARING,
        /** 'C' or 'A' proposed. Waiting for it to execute. */
        DECIDING,
        /** 'C', or an 'A' after a timeout, executed and sent to c2. Waiting for its ACK - and after a 'C', so is the client. */
        AWAITING_ACK
    }

    private static final class Txn {
        final TxnId id;
        final TxnType type;
        final ClientRef client;
        final ClusterId participant;
        /** N1's slice of the lock plan: what this cluster locked, so what it releases. */
        final List<Integer> locked;
        Stage stage = Stage.PREPARING;
        /** The 'P' row's seq, once it has executed. The 'C' or 'A' goes at the same seq. */
        long seq = NO_SEQ;
        /** COMMIT after a YES; ABORT after a NO or a timeout; null until one of them. */
        Phase decision;
        /**
         * An ABORT c2 must be told, as a commit is: after a timeout - the lost message may
         * have been its YES - or on recovery, where nobody knows what c2 holds. After a NO
         * it holds nothing, and is told nothing.
         */
        boolean announce;
        /** PREPARING with no vote: ticks seen so far. */
        int ticksWithoutVote;
        /** SERIAL only: the TPC_PREPARE that goes once this cluster's own 'P' has executed. */
        Payload.TpcPrepare heldPrepare;
        /**
         * AWAITING_ACK only: a whole tick period has passed since the decision last went. Set
         * by one tick and acted on by the next - the flag approach PaxosCore's suspicion timer
         * uses - so a decision sent just before a tick is not sent again straight after it.
         */
        boolean resendDue;

        Txn(TxnId id, TxnType type, ClientRef client, ClusterId participant, List<Integer> locked) {
            this.id = id;
            this.type = type;
            this.client = client;
            this.participant = participant;
            this.locked = List.copyOf(locked);
        }
    }

    private final PaxosCore paxos;
    /** The node's one lock table, shared with TxnCore and the participant (see TxnCore). */
    private final LockManager locks;
    private final Resolver resolver;
    /** Read for one thing: how a transaction ended, when a participant asks (onStatusRequest). */
    private final StorageEngine storage;
    /** When TPC_PREPARE goes: with this cluster's 'P' (PARALLEL) or after it has executed (SERIAL). */
    private final Config.PrepareOrder prepareOrder;
    private final ShardMap shardMap;
    private final Topology topology;
    private final ClusterId myCluster;
    /** Sorted, not hashed: section 6 bans iterating a hash map in anything the simulator drives. */
    private final NavigableMap<TxnId, Txn> txns = new TreeMap<>();

    /**
     * One TPC_TICK for every transaction, not a timer each: a TimerId names a kind, not a
     * transaction. The generation makes a firing from an earlier arming harmless (TimerId);
     * armed means a firing of the current generation is still to come.
     */
    private long tickGeneration;
    private boolean tickArmed;

    TwoPcCoordinator(PaxosCore paxos, LockManager locks, Resolver resolver, StorageEngine storage, ShardMap shardMap,
                     Config.PrepareOrder prepareOrder) {
        this.paxos = Objects.requireNonNull(paxos, "paxos");
        this.locks = Objects.requireNonNull(locks, "locks");
        this.resolver = Objects.requireNonNull(resolver, "resolver");
        this.storage = Objects.requireNonNull(storage, "storage");
        this.shardMap = Objects.requireNonNull(shardMap, "shardMap");
        this.prepareOrder = Objects.requireNonNull(prepareOrder, "prepareOrder");
        this.topology = paxos.topology();
        this.myCluster = paxos.cluster();
    }

    /**
     * ARCHITECTURE 11.1 coordinator steps 1-5, for a request TxnCore has already validated,
     * routed and de-duplicated. Either it ends here - contended or insufficient funds, with
     * nothing proposed and nothing sent - or this cluster's 'P' is proposed, and TPC_PREPARE
     * goes to the participant in the same step (PARALLEL) or once that 'P' has executed
     * (SERIAL).
     *
     * <p>WHY PARALLEL IS SAFE (ROADMAP 4.7, ARCHITECTURE 11.5). AMALGAMATE is the case that
     * matters: M = S(N1) + C(N1) is read here and shipped to c2 before anything in c1 has
     * agreed to it.
     * <ol>
     *   <li>M is current if this node really leads. Resolver reads executed state under the
     *       exclusive lock on N1, and every entry that touches N1 holds that lock until it
     *       has executed - so no write to N1 is pending, and none can start, before this
     *       transaction's outcome executes.</li>
     *   <li>If this node has been replaced without knowing it, M may be stale. It still can
     *       never be applied, anywhere:
     *     <ul>
     *       <li>c2 only holds M in its 'P'. Nothing applies a 'P''s deltas but the 'C' beside
     *           it (apply-at-commit, 11.2).</li>
     *       <li>c2 proposes that 'C' only when c1 says COMMIT - on TPC_COMMIT, or a status
     *           answer - and c1 says it only after its own 'C' has executed (THE ONE RULE).</li>
     *       <li>c1 proposes its 'C' only after its own 'P', holding this same M, has executed
     *           - been chosen. A replaced leader's 'P' is not chosen through it: its ballot has
     *           been outbid. If a later leader's NEW_VIEW carries it on regardless, that
     *           leader finds it undecided and aborts it (recover). Either way, no 'C'.</li>
     *     </ul></li>
     *   <li>So a stale M ends in an abort, and an abort applies nothing on either side.</li>
     * </ol>
     * In one line: a stale read can only ever produce an abort, never a wrong commit, because
     * the read's value is only applied if the leader that read it also wins its own round.
     * SERIAL is the obviously-safe baseline - nothing leaves before c1 has agreed - and the
     * differential test holds the two to the same results.
     */
    public List<Action> begin(ClientRef client, Operation op, Route.CrossShard route) {
        if (!paxos.isLeader()) {
            throw new IllegalStateException(myCluster + " is not leading and cannot coordinate " + op);
        }
        requireCoordinator(op, route);

        TxnId txnId = paxos.mintTxnId();
        List<AccountRef> plan = ownSlice(op.lockPlan());
        if (!locks.tryAcquire(plan, txnId, op.type())) {
            return reply(client, Outcome.ABORTED_CONTENDED);
        }
        List<Integer> locked = plan.stream().map(AccountRef::accountId).toList();

        Resolver.Resolution resolution;
        try {
            resolution = resolver.resolve(op, txnId);
        } catch (RuntimeException e) {
            // Nothing logged and nothing sent: no outcome will ever release these (TxnCore 7 + 8).
            locks.release(txnId, locked);
            throw e;
        }
        return switch (resolution) {
            // SEND_PAYMENT's C(N1) < V. Decided here, so nothing crosses the network (11.1 step 3).
            case Resolver.Resolution.Aborted a -> {
                locks.release(txnId, locked);
                yield reply(client, a.outcome());
            }
            case Resolver.Resolution.Resolved r -> prepare(client, op, route.participant(), r.txn(), locked);
        };
    }

    /**
     * Splits the resolved deltas at the cluster boundary: N1's become this cluster's 'P' row,
     * with the operation and the client; N2's go in TPC_PREPARE, already final, and the
     * participant applies them as they are (11.1, THE PARTICIPANT NEVER RECOMPUTES).
     */
    private List<Action> prepare(ClientRef client, Operation op, ClusterId participant,
                                 ResolvedTxn resolved, List<Integer> locked) {
        List<AccountDelta> mine = new ArrayList<>();
        List<AccountDelta> theirs = new ArrayList<>();
        for (AccountDelta delta : resolved.deltas()) {
            ClusterId owner = shardMap.owner(delta.accountId());
            if (owner.equals(myCluster)) {
                mine.add(delta);
            } else if (owner.equals(participant)) {
                theirs.add(delta);
            } else {
                throw new IllegalStateException(op + " resolved a delta for account " + delta.accountId()
                        + " of " + owner + ", which is neither " + myCluster + " nor " + participant);
            }
        }
        if (theirs.isEmpty()) {
            throw new IllegalStateException(op + " was routed cross-shard to " + participant
                    + " but resolved nothing for it: " + resolved);
        }
        // The fee stays here: fee_ledger is per cluster, and only N1's side can ever charge one.
        ResolvedTxn myHalf = new ResolvedTxn(resolved.txnId(), resolved.type(), mine, resolved.feeDelta());

        List<Action> accept = paxos.propose(Phase.PREPARE, LogValue.clientTxn(myHalf, op, client));
        // Only once propose has succeeded, as in TxnCore: if it threw, nothing is in flight.
        Txn txn = new Txn(resolved.txnId(), resolved.type(), client, participant, locked);
        txns.put(txn.id, txn);

        Payload.TpcPrepare tpcPrepare = new Payload.TpcPrepare(paxos.header(), txn.id, txn.type, theirs, myCluster);
        List<Action> actions = new ArrayList<>();
        if (prepareOrder == Config.PrepareOrder.PARALLEL) {
            actions.addAll(toParticipant(txn, tpcPrepare));
        } else {
            txn.heldPrepare = tpcPrepare;
        }
        actions.addAll(accept);
        // From here the vote may never come, so the tick that gives up on it has to be running.
        if (!tickArmed) {
            actions.add(armTick());
        }
        return actions;
    }

    /**
     * This cluster's 'P' has executed: N1's half is decided and its seq is known. One of the
     * decision's two inputs. Anything else is ignored - the participant's own 'P', and every
     * 'P' a backup executes, reach here too.
     */
    public List<Action> onPrepareExecuted(long seq, LogValue value) {
        Txn txn = txns.get(value.resolved().txnId());
        if (txn == null || txn.stage != Stage.PREPARING) {
            return List.of();
        }
        txn.seq = seq;
        List<Action> actions = new ArrayList<>();
        // SERIAL: c1 has agreed to its half, so now c2 may hear of it.
        if (txn.heldPrepare != null) {
            actions.addAll(toParticipant(txn, txn.heldPrepare));
            txn.heldPrepare = null;
        }
        actions.addAll(decideIfReady(txn));
        return actions;
    }

    /** The participant voted YES: its 'P' has executed, and it now waits for this cluster. */
    public List<Action> onPrepared(NodeId from, Payload.TpcPrepared msg) {
        return onVote(from, msg.txnId(), Phase.COMMIT);
    }

    /** The participant voted NO. Unanimity is required, so this alone decides the abort (11.4). */
    public List<Action> onAbortVote(NodeId from, Payload.TpcAbortVote msg) {
        return onVote(from, msg.txnId(), Phase.ABORT);
    }

    /**
     * The first vote counts and later ones change nothing. The participant votes once, so a
     * second vote can only be a duplicate - and a vote after the timeout has decided is late:
     * the abort stands, and c2 learns it from TPC_ABORT. An unknown txn has finished already,
     * or this node stepped down since it sent TPC_PREPARE.
     */
    private List<Action> onVote(NodeId from, TxnId txnId, Phase decision) {
        Txn txn = txns.get(txnId);
        if (txn == null || txn.decision != null || !fromParticipant(from, txn)) {
            return List.of();
        }
        txn.decision = decision;
        return decideIfReady(txn);
    }

    private List<Action> decideIfReady(Txn txn) {
        if (txn.seq == NO_SEQ || txn.decision == null) {
            return List.of();
        }
        txn.stage = Stage.DECIDING;
        // Carries the client: executing THIS row ends the request here, so the client's session
        // belongs in the same storage transaction (ARCHITECTURE 7.3c, WHAT A LogValue HOLDS) -
        // even though a commit's reply then waits for c2's ACK.
        LogValue outcome = new LogValue(new ResolvedTxn(txn.id, txn.type, List.of(), 0), null, txn.client);
        return paxos.proposeOutcome(txn.seq, txn.decision, outcome);
    }

    /**
     * This cluster's 'C' or 'A' has executed, so the decision is durable here (11.1 step 7),
     * and N1 is released: before this, the decision could still be lost along with this
     * leader, and a commit's deltas have not reached N1.
     *
     * <p>An abort is answered now. It applied nothing on either side, so whatever the client
     * reads next is right, and an abort after a timeout must not wait on a c2 that may be
     * down. A commit is not: c2 has not applied its half yet, so a BALANCE(N2) sent the moment
     * the client heard COMMITTED would read the balance from before it - the write would not
     * be linearizable (ARCHITECTURE 12.3). Its answer waits for c2's ACK (onAck).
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
        locks.release(txn.id, txn.locked);

        // Every reason for an abort is something c1 could not get from c2 - a lock, ownership,
        // a quorum, an answer in time - and the client's next step is the same for all of
        // them: try again.
        List<Action> abortAnswer = phase == Phase.ABORT ? reply(txn.client, Outcome.ABORTED_CONTENDED) : List.of();
        // After a NO, c2 locked and logged nothing, so there is nothing to tell it and no ACK
        // to wait for. After a YES or a timeout it may hold a 'P', and only this tells it how
        // that 'P' ends (11.6, THE ONE RULE).
        if (phase == Phase.ABORT && !txn.announce) {
            txns.remove(txn.id);
            return abortAnswer;
        }
        txn.stage = Stage.AWAITING_ACK;
        List<Action> actions = new ArrayList<>(toParticipant(txn, decisionFor(txn)));
        actions.addAll(abortAnswer);
        return actions;
    }

    /**
     * c2 has executed the same outcome: both halves are final, and there is nothing left to
     * re-send. For a commit, this is when the client hears COMMITTED - N2 now shows it too.
     *
     * <p>The COMMITTED names a seq in each cluster (ROADMAP 6.3): this cluster's 'C', and the
     * one c2's ACK carries. The client never hears from c2, so without the second its session
     * token would not cover N2, and a SESSION read of N2 could miss the payment it was just told
     * about. An ACK that carries none (seq 0) leaves c2 out; the client then makes its next
     * read there LINEARIZABLE (ShardBankClient).
     *
     * <p>The answer owed is held in memory only, so a leader that loses its leadership between
     * its 'C' and the ACK loses it too: the client's retry reaches the next leader, which finds
     * the session and answers from it (TxnCore.answerDuplicate). If the first TPC_COMMIT was
     * lost as well, c2 may not have applied its half by then - it asks after twoPCPrepareMs.
     * That window is the one left open (ROADMAP 4.10, FOUND): closing it means the next leader
     * knowing which commits were never ACKed, which only the log could tell it.
     */
    public List<Action> onAck(NodeId from, Payload.TpcAck msg) {
        Txn txn = txns.get(msg.txnId());
        if (txn == null || txn.stage != Stage.AWAITING_ACK || !fromParticipant(from, txn)) {
            return List.of();
        }
        TxnOutcome decided = txn.decision == Phase.COMMIT ? TxnOutcome.COMMITTED : TxnOutcome.ABORTED;
        if (msg.outcome() != decided) {
            // Atomicity is already broken if this happens: fail loudly rather than forget it.
            throw new IllegalStateException(txn.id + " was decided " + decided + " here, but " + from
                    + " acknowledged " + msg.outcome());
        }
        txns.remove(txn.id);
        if (txn.decision != Phase.COMMIT) {
            return List.of();
        }
        SortedMap<ClusterId, Long> seen = ClientReply.seenAt(myCluster, txn.seq);
        if (msg.seq() > 0) {
            seen.put(txn.participant, msg.seq());
        }
        return List.of(new Action.ReplyToClient(new ClientReply(txn.client, Outcome.COMMITTED,
                paxos.currentBallot(), paxos.leaderHint(), false).withSeen(seen)));
    }

    /**
     * Whether this node owes {@code client} the COMMITTED of a request whose 'C' has executed
     * but c2 has not ACKed. The session already holds that request - it was written with the
     * 'C' - so TxnCore asks this before answering a retry from it: the cached answer would
     * reach the client before N2 shows the payment, which is the very thing onAck waits for.
     */
    boolean owesCommitReply(ClientRef client) {
        for (Txn txn : txns.values()) {
            if (txn.stage == Stage.AWAITING_ACK && txn.decision == Phase.COMMIT && client.equals(txn.client)) {
                return true;
            }
        }
        return false;
    }

    /**
     * The coordinator's one timer, running while it holds any transaction:
     * <ul>
     *   <li>ROADMAP 4.5: a vote that has not come in time is given up on (timeOutIfSilent).</li>
     *   <li>ROADMAP 4.4: a decision c2 has not ACKed, and is due, goes again. A lost TPC_COMMIT
     *       would otherwise leave N2 locked and its half never applied, a lost TPC_ABORT would
     *       leave N2 locked, and a lost ACK would leave the transaction here forever. Both ends
     *       are safe to repeat: a participant still deciding ignores the copy, and one that has
     *       finished answers it from its log (TwoPcParticipant).</li>
     * </ul>
     * Re-armed while anything is held, so an idle coordinator has no timer running.
     */
    public List<Action> onTick(TimerId timer) {
        // Re-armed since this firing was queued: a newer one is coming (TimerId).
        if (timer.generation() != tickGeneration) {
            return List.of();
        }
        tickArmed = false;
        if (!paxos.isLeader() || txns.isEmpty()) {
            return List.of();
        }
        List<Action> actions = new ArrayList<>();
        for (Txn txn : txns.values()) {
            switch (txn.stage) {
                case PREPARING -> actions.addAll(timeOutIfSilent(txn));
                case AWAITING_ACK -> {
                    if (txn.resendDue) {
                        actions.addAll(toParticipant(txn, decisionFor(txn)));
                    }
                    txn.resendDue = true;
                }
                // This cluster's own consensus round: nothing to re-send, nobody else to wait for.
                case DECIDING -> { }
            }
        }
        actions.add(armTick());
        return actions;
    }

    /**
     * ROADMAP 4.5: no vote within twoPCPrepareMs counts as a NO. The TPC_PREPARE, c2's
     * leader, or the vote itself may be gone, and N1 stays locked until something decides.
     * Counted in ticks, because nothing here reads a clock. The first tick can come almost at
     * once, so it takes one more than the limit, and the abort never comes early.
     *
     * <p>Only while undecided. Once the vote is in, the wait is for this cluster's own 'P',
     * and giving up on that would decide nothing: only this cluster can decide, and it cannot
     * without a quorum (11.6, f+1 down: safety over liveness).
     */
    private List<Action> timeOutIfSilent(Txn txn) {
        Config.TimeoutConfig timeouts = paxos.timeouts();
        // SERIAL, before its own 'P' has executed: c2 has not been asked yet, so there is no vote to wait for.
        if (txn.decision != null || txn.heldPrepare != null
                || ++txn.ticksWithoutVote <= Math.ceilDiv(timeouts.twoPCPrepareMs(), timeouts.heartbeatMs())) {
            return List.of();
        }
        txn.decision = Phase.ABORT;
        txn.announce = true;
        return decideIfReady(txn);
    }

    /**
     * ROADMAP 4.8: a 'P' of this cluster's that a previous leader left without an executed
     * outcome - handed over by TxnCore.onBecameLeader, with the outcome row the NEW_VIEW
     * holds for it, if any. Everything the log does not hold died with that leader: the
     * vote, the tick, which ACKs had come.
     *
     * <ul>
     *   <li>The view holds its 'C' or 'A': already decided. That row executes when it
     *       commits, and finishes the transaction as if this leader had proposed it -
     *       decision to c2, ACK, and the client's reply where onOutcomeExecuted and onAck
     *       give it.</li>
     *   <li>It holds none: the vote is gone, so this leader decides ABORT. Always safe - no
     *       'C' exists, and only this cluster can make one - and c2 is told, because nobody
     *       knows what it holds. Asking c2 for its vote again would save some transactions,
     *       at the price of a second protocol; an abort costs one retry.</li>
     * </ul>
     *
     * <p>The ABORT is proposed once the 'P' has executed here, as begin()'s path and the
     * participant's recover both wait: at once if it already has, else from onPrepareExecuted.
     * A 'P' this leader only holds through its NEW_VIEW is not chosen yet, and if this leader
     * is replaced first, the next one may give its seq to another transaction's 'P'. An 'A'
     * proposed early can outlive that and end up beside the wrong 'P' - which stops the
     * cluster at that seq for good (bench run 4, ROADMAP 7.4; PaxosCore.proposeOutcome). If
     * this leader keeps leading, its view is chosen and the 'P' executes; if not, the next
     * leader recovers it afresh.
     *
     * <p>Locks N1 until the outcome executes, like begin(). The participant cluster comes
     * from the Operation the row carries, routed with this node's map.
     *
     * @param executed whether the 'P' has executed on this node already
     */
    List<Action> recover(long seq, LogValue prepare, boolean executed, Optional<Phase> logged) {
        ResolvedTxn resolved = prepare.resolved();
        if (!(Router.route(shardMap, prepare.origin()) instanceof Route.CrossShard route)) {
            throw new IllegalStateException(resolved.txnId() + " at seq " + seq + " has a 'P' for "
                    + prepare.origin() + ", which is not cross-shard under this node's map");
        }
        List<Integer> locked = resolved.accounts();
        locks.holdUntilExecuted(resolved.txnId(), resolved.type(), locked);
        Txn txn = new Txn(resolved.txnId(), resolved.type(), prepare.client(), route.participant(), locked);
        txn.announce = true;
        txns.put(txn.id, txn);

        List<Action> actions = new ArrayList<>();
        if (logged.isPresent()) {
            txn.seq = seq;
            txn.decision = logged.get();
            txn.stage = Stage.DECIDING;
        } else {
            // PREPARING with its decision made: decideIfReady proposes it once txn.seq is set,
            // here or by onPrepareExecuted. timeOutIfSilent leaves a decided txn alone.
            txn.decision = Phase.ABORT;
            if (executed) {
                txn.seq = seq;
            }
            actions.addAll(decideIfReady(txn));
        }
        if (!tickArmed) {
            actions.add(armTick());
        }
        return actions;
    }

    /**
     * ROADMAP 4.8: a participant holding a 'P' it may not decide alone asks how it ended.
     * Only the leader answers - every node of this cluster gets the question - and from its
     * log, never from a guess:
     * <ul>
     *   <li>its 'C' or 'A' has executed here: that outcome;</li>
     *   <li>this node is still running it: UNKNOWN - the answer comes, ask again;</li>
     *   <li>neither, and minted under a ballot older than this leader's: ABORTED. This
     *       leader's NEW_VIEW holds every row chosen before its ballot, and recovery took up
     *       every 'P' among them, so a 'P' that is not here was never chosen - and can never
     *       be now: this ballot has outbid the one it was proposed under;</li>
     *   <li>neither, and minted under a newer ballot: UNKNOWN. A newer leader minted it, so
     *       this one has been replaced without knowing yet, and has no say.</li>
     * </ul>
     */
    public List<Action> onStatusRequest(NodeId from, Payload.TpcStatusReq msg) {
        if (!paxos.isLeader() || topology.clusterOf(from).equals(myCluster)) {
            return List.of();
        }
        return List.of(new Action.Send(from, new Payload.TpcStatusResp(paxos.header(), msg.txnId(), statusOf(msg.txnId()))));
    }

    private TxnOutcome statusOf(TxnId txnId) {
        Optional<Phase> ended = storage.executedOutcome(txnId);
        if (ended.isPresent()) {
            return ended.get() == Phase.COMMIT ? TxnOutcome.COMMITTED : TxnOutcome.ABORTED;
        }
        if (txns.containsKey(txnId)) {
            return TxnOutcome.UNKNOWN;
        }
        Ballot minted = new Ballot(txnId.ballotRound(), txnId.node());
        return minted.compareTo(paxos.currentBallot()) < 0 ? TxnOutcome.ABORTED : TxnOutcome.UNKNOWN;
    }

    /**
     * A node that no longer leads cannot propose its outcomes, nor finish them. The new leader
     * recovers these from the log (ROADMAP 4.8); the locks go with TxnCore's clear of the
     * shared table, and a tick still queued finds nothing to do.
     */
    void onSteppedDown() {
        txns.clear();
        tickArmed = false;
    }

    /** The transactions this node is coordinating right now. A copy: for tests and PrintLocks (ROADMAP 3.6). */
    public SortedSet<TxnId> activeTxns() {
        return Collections.unmodifiableSortedSet(new TreeSet<>(txns.keySet()));
    }

    // ---- helpers ------------------------------------------------------------

    /**
     * ROADMAP 4.3, ARCHITECTURE 11.0: N1's owner always coordinates. N1's state decides the
     * outcome - SEND_PAYMENT aborts on C(N1), AMALGAMATE moves S(N1) + C(N1) - so only its
     * owner can decide without asking anyone. A router that picked N2's owner instead would
     * get SEND_PAYMENT through every test where nobody runs short, and then fail on the first
     * AMALGAMATE, trying to read a row this cluster does not have.
     *
     * <p>Throws instead of answering the client: the request already passed TxnCore's own
     * routing, so getting here with the wrong cluster is a bug, not bad input.
     */
    private void requireCoordinator(Operation op, Route.CrossShard route) {
        ClusterId n1Owner = shardMap.owner(op.decidingAccount());
        if (!route.coordinator().equals(n1Owner)) {
            throw new IllegalStateException(route + " for " + op + " names " + route.coordinator()
                    + " as coordinator, but N1 = " + op.decidingAccount() + " belongs to " + n1Owner);
        }
        if (!n1Owner.equals(myCluster)) {
            throw new IllegalStateException(myCluster + " cannot coordinate " + op + ": N1 = "
                    + op.decidingAccount() + " belongs to " + n1Owner);
        }
    }

    /** The accounts of {@code plan} this cluster owns. The rest are the participant's to lock, in its own table. */
    private List<AccountRef> ownSlice(List<AccountRef> plan) {
        return plan.stream().filter(ref -> shardMap.owner(ref.accountId()).equals(myCluster)).toList();
    }

    private boolean fromParticipant(NodeId from, Txn txn) {
        return topology.clusterOf(from).equals(txn.participant);
    }

    /**
     * To every node of the participant cluster. This node does not know which of them leads,
     * and only the leader acts (TwoPcParticipant). That costs three copies where one would
     * do; remembering who answered last is the optimisation, and it can wait.
     */
    private List<Action> toParticipant(Txn txn, Payload msg) {
        return List.of(new Action.Broadcast(topology.nodesIn(txn.participant), msg));
    }

    /** On the heartbeat's period: the same cadence PaxosCore re-sends undecided ACCEPTs at. */
    private Action armTick() {
        tickArmed = true;
        return new Action.SetTimer(new TimerId(TimerId.Kind.TPC_TICK, ++tickGeneration),
                paxos.timeouts().heartbeatMs());
    }

    private Payload decisionFor(Txn txn) {
        return txn.decision == Phase.COMMIT
                ? new Payload.TpcCommit(paxos.header(), txn.id)
                : new Payload.TpcAbort(paxos.header(), txn.id);
    }

    private List<Action> reply(ClientRef client, Outcome outcome) {
        return List.of(new Action.ReplyToClient(new ClientReply(client, outcome,
                paxos.currentBallot(), paxos.leaderHint(), false)));
    }
}
