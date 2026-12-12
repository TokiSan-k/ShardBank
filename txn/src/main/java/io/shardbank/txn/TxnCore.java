package io.shardbank.txn;

import io.shardbank.consensus.ExecutionListener;
import io.shardbank.consensus.PaxosCore;
import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.config.Config;
import io.shardbank.core.op.*;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.AccountState;
import io.shardbank.core.types.log.ClientSession;
import io.shardbank.core.types.log.EntryStatus;
import io.shardbank.core.types.log.LogEntry;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Consistency;
import io.shardbank.core.types.message.ConsistencyLevel;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.core.types.message.WrongShard;
import io.shardbank.shard.Route;
import io.shardbank.shard.Router;
import io.shardbank.shard.ShardMap;
import io.shardbank.storage.StorageEngine;
import io.shardbank.storage.exception.StorageException;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * Decides what a client request should do; PaxosCore decides the order it
 * happens in. ARCHITECTURE 10.1 steps 1-4 live here, step 5 is
 * {@link PaxosCore#propose}.
 *
 * Holds a reference to the node's one PaxosCore rather than extending it: the
 * M4 coordinator and participant propose into the same log, and three classes
 * cannot all BE the same PaxosCore.
 *
 * Only ever sees client requests. Paxos messages go straight from ReplicaCore
 * to PaxosCore, so a backup runs none of this but step 1 - which forwards - and,
 * since M6, a SESSION or EVENTUAL read, which it answers itself (ROADMAP 6.3, 6.4).
 */
public class TxnCore implements ExecutionListener {

    private final PaxosCore paxos;
    private final Resolver resolver;
    private final StorageEngine storage;
    /** This node's map, which is the one that counts - never the client's (ROADMAP 3.2). */
    private final ShardMap shardMap;
    private final ClusterId myCluster;
    private final LockManager locks = new LockManager();

    /**
     * The two halves of 2PC (ROADMAP 4.1), built here over {@link #locks} so that a node has
     * ONE lock table whichever path wants an account: a DEPOSIT, the coordinator of one
     * SEND_PAYMENT and the participant of another must all see each other's locks, or no-wait
     * stops meaning anything.
     */
    private final TwoPcCoordinator coordinator;
    private final TwoPcParticipant participant;

    /**
     * Client id -> timestamp of its request that is proposed but not yet
     * executed (9.7). client_sessions only learns a timestamp at execution, so
     * without this a retry that lands while the original is still in flight
     * would be proposed a second time.
     *
     * An index over the log, not a second source of truth: every entry here is
     * also an unexecuted paxos_log row carrying its ClientRef, which is why it
     * is safe to keep in memory only. M2 refills it from the entries a new
     * leader recovers.
     */
    private final Map<Integer, Long> inFlight = new HashMap<>();

    /**
     * ROADMAP 7.2: whether this node, leading, admits TRANSACT_SAVINGS. Admission only: once
     * one is in the log, every replica executes it, so two nodes configured differently can
     * disagree about what to accept, never about what happened.
     */
    private final boolean transactSavingsEnabled;

    /**
     * With TPC_PREPARE sent in parallel with the coordinator's own 'P' - the design's choice -
     * and TRANSACT_SAVINGS refused, the shipped default.
     */
    public TxnCore(PaxosCore paxos, Resolver resolver, StorageEngine storage, ShardMap shardMap) {
        this(paxos, resolver, storage, shardMap, Config.PrepareOrder.PARALLEL);
    }

    /** TRANSACT_SAVINGS refused, the shipped default. */
    public TxnCore(PaxosCore paxos, Resolver resolver, StorageEngine storage, ShardMap shardMap,
                   Config.PrepareOrder prepareOrder) {
        this(paxos, resolver, storage, shardMap, prepareOrder, false);
    }

    /**
     * @param shardMap               which cluster owns each account, and so which accounts exist at all
     * @param prepareOrder           when the coordinator sends TPC_PREPARE (ROADMAP 4.7)
     * @param transactSavingsEnabled system.enableTransactSavings (ROADMAP 7.2)
     */
    public TxnCore(PaxosCore paxos, Resolver resolver, StorageEngine storage, ShardMap shardMap,
                   Config.PrepareOrder prepareOrder, boolean transactSavingsEnabled) {
        this.transactSavingsEnabled = transactSavingsEnabled;
        this.paxos = Objects.requireNonNull(paxos, "paxos");
        this.resolver = Objects.requireNonNull(resolver, "resolver");
        this.storage = Objects.requireNonNull(storage, "storage");
        this.shardMap = Objects.requireNonNull(shardMap, "shardMap");
        this.myCluster = paxos.cluster();
        this.coordinator = new TwoPcCoordinator(paxos, locks, resolver, storage, shardMap, prepareOrder);
        this.participant = new TwoPcParticipant(paxos, locks, storage, shardMap);
        // Locks are taken here and released at execution, which happens inside
        // PaxosCore - so it has to be able to tell us.
        paxos.setExecutionListener(this);
    }

    /** A write, or a LINEARIZABLE read: what every request was before M6. */
    public List<Action> onClientRequest(ClientRef client, Operation op) {
        return onClientRequest(client, op, Consistency.LINEARIZABLE);
    }

    /**
     * Every rejection happens before a lock, a log slot or a message is spent:
     * the cheap checks first, and each one returns as soon as it fails.
     *
     * @param consistency what a BALANCE asked of its freshness (ARCHITECTURE 12.3). A write
     *                    ignores it: every write goes through the leader's log
     */
    public List<Action> onClientRequest(ClientRef client, Operation op, Consistency consistency) {
        // 1. Only the leader decides anything - except a read that asked for less than
        // LINEARIZABLE (ROADMAP 6.3, 6.4). Any replica may answer that one, so it is never
        // forwarded, and it goes through 2a and 2b on this node, against this node's map.
        boolean anyReplica = op instanceof Balance && consistency.level() != ConsistencyLevel.LINEARIZABLE;
        if (!anyReplica && !paxos.isLeader()) {
            return List.of(new Action.SendClientRequestToLeader(client, op, paxos.leaderHint()));
        }

        // 2a. Bad input. Before ownership, because "no cluster has this account"
        // (don't retry) and "another cluster has it" (retry there) are different answers.
        if (!isValid(op)) {
            return reply(client, Outcome.INVALID_ARGUMENT);
        }

        // 2b. Wrong cluster (ROADMAP 3.2). Routed again with this node's map: the
        // client's may be stale, and its decision only chose where to send. The
        // question is "do I own N1?", not "do I own every account" - N2 living
        // elsewhere is what a correctly routed cross-shard operation looks like.
        Route route = Router.route(shardMap, op);
        if (!route.target().equals(myCluster)) {
            return wrongShard(client, op);
        }

        // 3. BALANCE (1.6): read-only, so no lock, no slot, and no timestamp -
        // it skips exactly-once entirely, because running a read twice is harmless.
        // It may wait - for the 6.2 fallback, or for a replica to catch up to a
        // session token (6.3) - but it waits holding nothing, at every level (6.5).
        // After 2b on purpose: a node holds rows only for its own cluster's accounts
        // (3.4), so a foreign account would fail the read below instead of refusing cleanly.
        if (op instanceof Balance b) {
            return switch (consistency.level()) {
                case LINEARIZABLE -> readBalance(client, b);
                case SESSION -> paxos.sessionRead(b.n(), consistency.sessionSeq(),
                        () -> List.of(balanceReply(client, b)));
                // 6.4: whatever this replica has executed, now.
                case EVENTUAL -> List.of(balanceReply(client, b));
            };
        }

        // 4. Exactly-once (1.5). A duplicate never reaches a lock or a slot.
        if (isDuplicate(client)) {
            return answerDuplicate(client);
        }

        // 5-8 across two clusters (ROADMAP 4.4): this cluster owns N1, so it coordinates.
        if (route instanceof Route.CrossShard crossShard) {
            return beginCrossShard(client, op, crossShard);
        }

        // 5 + 6. No-wait: if anything in the plan is held, give up now.
        TxnId txnId = paxos.mintTxnId();
        if (!locks.tryAcquire(op.lockPlan(), txnId, op.type())) {
            return reply(client, Outcome.ABORTED_CONTENDED);
        }

        // 7 + 8. Locks now stay held until onExecuted, so the balances resolve
        // reads cannot change underneath it before this entry is applied.
        Resolver.Resolution resolution;
        try {
            resolution = resolver.resolve(op, txnId);
        } catch (RuntimeException e) {
            // Nothing reached the log, so no onExecuted will ever release these:
            // without this, one failed read locks its accounts until step-down.
            // propose() is deliberately NOT covered: once it has persisted the
            // entry, releasing early would let a new request resolve against a
            // balance that entry is about to change. A leak is the safer failure.
            locks.release(txnId, op.accounts());
            throw e;
        }
        return switch (resolution) {
            case Resolver.Resolution.Resolved r -> {
                List<Action> accept = paxos.propose(Phase.SINGLE, LogValue.clientTxn(r.txn(), op, client));
                // Only once propose has succeeded: an entry that never reached
                // the log must not make its retries look like duplicates.
                inFlight.put(client.clientId(), client.timestamp());
                yield accept;
            }
            // An abort was never logged, so it leaves no trace in either the
            // session or inFlight: the client may retry with the same timestamp.
            case Resolver.Resolution.Aborted a -> {
                locks.release(txnId, op.accounts());
                yield reply(client, a.outcome());
            }
        };
    }

    /**
     * The coordinator locks N1, resolves, and proposes this cluster's 'P' with TPC_PREPARE
     * beside it - or refuses at once (contended, insufficient funds) having proposed
     * nothing. Only the first is in flight: its reply comes when the 'C' or 'A' executes,
     * and a retry before then must not start a second transaction.
     */
    private List<Action> beginCrossShard(ClientRef client, Operation op, Route.CrossShard route) {
        List<Action> actions = coordinator.begin(client, op, route);
        boolean answered = actions.stream().anyMatch(a -> a instanceof Action.ReplyToClient);
        // Only once begin has proposed, as on the single-shard path: a request that never
        // reached the log must not make its retries look like duplicates.
        if (!answered) {
            inFlight.put(client.clientId(), client.timestamp());
        }
        return actions;
    }

    /**
     * 12.0 and ROADMAP 6.2: one atomic read of one row, served by the leader from its own
     * executed state - but only at a moment PaxosCore can show that state is current: under
     * a lease at once, otherwise once the fallback confirms it (PaxosCore.linearizableRead).
     * A leader deposed by a partition it has not noticed therefore answers nothing, where it
     * used to answer from a state the new leader had already moved past.
     *
     * <p>The row is read when the read RUNS, not when it arrives: a parked read answers
     * with what the leader holds then. No lock either way (6.5, ARCHITECTURE 12.3): a parked
     * read waits on its own, and no write ever waits on it.
     */
    private List<Action> readBalance(ClientRef client, Balance op) {
        return paxos.linearizableRead(() -> List.of(balanceReply(client, op)));
    }

    /**
     * One atomic read of one row, from this node's executed state, as it is when this runs -
     * at every level; the levels differ only in when they let it run. The reply says how far
     * this node had executed (6.3): the session token a client builds from it then makes every
     * later SESSION read at least this fresh, wherever it lands - its monotonic reads.
     */
    private Action.ReplyToClient balanceReply(ClientRef client, Balance op) {
        AccountState row = storage.account(op.n())
                .orElseThrow(() -> new StorageException("account " + op.n()
                        + " passed validation but is not in storage - was it seeded?"));
        return new Action.ReplyToClient(answer(client, Outcome.COMMITTED, row, null,
                ClientReply.seenAt(myCluster, storage.lastAppliedSeq())));
    }

    /**
     * 9.7. At or below the executed watermark: already done. At or below an
     * in-flight timestamp: being done right now.
     */
    private boolean isDuplicate(ClientRef client) {
        Optional<ClientSession> session = storage.clientSession(client.clientId());
        if (session.isPresent() && client.timestamp() <= session.get().lastTs()) {
            return true;
        }
        Long pending = inFlight.get(client.clientId());
        return pending != null && client.timestamp() <= pending;
    }

    /**
     * Only the request whose reply is actually cached gets it resent. Anything
     * else stays unanswered on purpose:
     *  - still in flight: its real reply is coming once it executes, and a
     *    retry after that lands on the cached reply;
     *  - a cross-shard commit whose 'C' has executed here but c2 has not ACKed:
     *    cached already, but the coordinator answers it when the ACK comes
     *    (TwoPcCoordinator.onAck), and answering from the cache would beat N2;
     *  - older than the last executed request: its reply is gone, and the
     *    client has already moved past it, so nobody is waiting for it.
     */
    private List<Action> answerDuplicate(ClientRef client) {
        Optional<ClientSession> session = storage.clientSession(client.clientId());
        if (session.isEmpty() || session.get().lastTs() != client.timestamp()
                || coordinator.owesCommitReply(client)) {
            return List.of();
        }
        // The session does not keep the seq the request executed at, but it executed here, so
        // this node's cursor is at or past it: a token that high still covers the write (6.3).
        // A cross-shard commit's other cluster is not in it - only the ACK knew that seq - and
        // the client makes its next read there LINEARIZABLE instead (ShardBankClient).
        return List.of(new Action.ReplyToClient(new ClientReply(client, Outcome.COMMITTED,
                paxos.currentBallot(), paxos.leaderHint(), session.get().lastPenaltyApplied())
                .withSeen(ClientReply.seenAt(myCluster, storage.lastAppliedSeq()))));
    }

    /** Account -> holder, a copy. PrintLocks (ROADMAP 3.6) and invariant I5 read it. */
    public SortedMap<Integer, LockEntry> heldLocks() {
        return locks.snapshot();
    }

    /** ReplicaCore hands it the votes and ACKs; tests start transactions on it directly until 4.4. */
    TwoPcCoordinator coordinator() {
        return coordinator;
    }

    /** ReplicaCore hands it TPC_PREPARE, TPC_COMMIT and TPC_ABORT. */
    TwoPcParticipant participant() {
        return participant;
    }

    // ---- ExecutionListener ---------------------------------------------------

    /**
     * Routed by row. Both 2PC halves hear every 'P', 'C' and 'A', and each ignores the
     * transactions it is not part of - which on a backup is all of them, since a backup's
     * coordinator and participant never start one.
     */
    @Override
    public List<Action> onExecuted(long seq, Phase phase, LogValue value) {
        return switch (phase) {
            // 10.1 step 7, single-shard: locks are released once the entry is applied.
            case SINGLE -> {
                ResolvedTxn resolved = value.resolved();
                locks.release(resolved.txnId(), resolved.accounts());
                finished(value.client());
                yield List.of();
            }
            // No release here: a 'P''s locks are held until its outcome has executed, and
            // the half that took them releases them then.
            case PREPARE -> both(coordinator.onPrepareExecuted(seq, value), participant.onPrepareExecuted(seq, value));
            case COMMIT, ABORT -> {
                // The coordinator's outcome row carries the client: its request is over either way.
                finished(value.client());
                yield both(coordinator.onOutcomeExecuted(seq, phase, value),
                        participant.onOutcomeExecuted(seq, phase, value));
            }
        };
    }

    /**
     * The request has executed, so the in-flight mark has done its job: after an 'N' or a
     * 'C' the session holds the timestamp, and after an 'A' the client may retry with it.
     * Removed only if it is still THIS request's: a newer request from the same client may
     * have replaced it already.
     */
    private void finished(ClientRef client) {
        if (client != null) {
            inFlight.remove(client.clientId(), client.timestamp());
        }
    }

    private static List<Action> both(List<Action> first, List<Action> second) {
        return Stream.concat(first.stream(), second.stream()).toList();
    }

    /**
     * A node that is no longer leader will not see its proposals through, and
     * the next leader has its own table. Holding these would only block requests
     * if this node ever leads again.
     */
    @Override
    public void onSteppedDown() {
        locks.clear();
        inFlight.clear();
        coordinator.onSteppedDown();
        participant.onSteppedDown();
    }

    /**
     * ROADMAP 2.4 and 4.8. The old leader's pending rows are this leader's now, so they get
     * what this leader gives its own: accounts locked until they are applied - otherwise a
     * new request resolves against a balance one of them is about to change - and clients
     * marked in flight - otherwise a retry of one of them starts a second time.
     *
     * <ul>
     *   <li>'N': locked until it executes, as at 2.4.</li>
     *   <li>'P': an in-doubt cross-shard transaction. Its 2PC state died with the old
     *       leader's memory, so the half it belongs to rebuilds it from the row, and takes
     *       its locks until the outcome. The row says which half (ARCHITECTURE 7.3c, BY
     *       ROW): only the coordinator's 'P' carries the Operation.</li>
     *   <li>'C' and 'A': handed over with their 'P', which needs to know whether the view
     *       already holds its outcome.</li>
     * </ul>
     * In seq order, because a later row's lock replaces an earlier one's: the account must
     * stay held until the LAST pending row on it is applied (LockManager.holdUntilExecuted).
     */
    @Override
    public List<Action> onBecameLeader(List<LogEntry> pending) {
        locks.clear();
        inFlight.clear();
        Map<Long, Phase> outcomes = new TreeMap<>();
        for (LogEntry entry : pending) {
            if (entry.phase() == Phase.COMMIT || entry.phase() == Phase.ABORT) {
                outcomes.put(entry.seq(), entry.phase());
            }
        }
        List<Action> actions = new ArrayList<>();
        for (LogEntry entry : pending) {
            LogValue value = entry.logValue();
            ClientRef client = value.client();
            if (client != null) {
                inFlight.merge(client.clientId(), client.timestamp(), Math::max);
            }
            switch (entry.phase()) {
                case SINGLE -> {
                    ResolvedTxn resolved = value.resolved();
                    locks.holdUntilExecuted(resolved.txnId(), resolved.type(), resolved.accounts());
                }
                case PREPARE -> {
                    Optional<Phase> decided = Optional.ofNullable(outcomes.get(entry.seq()));
                    boolean executed = entry.status() == EntryStatus.EXECUTED;
                    actions.addAll(value.origin() != null
                            ? coordinator.recover(entry.seq(), value, executed, decided)
                            : participant.recover(entry.seq(), value, executed, decided));
                }
                case COMMIT, ABORT -> { }
            }
        }
        return actions;
    }

    // ---- helpers ------------------------------------------------------------

    /**
     * ARCHITECTURE 10.1 step 1: accounts in range, amounts positive (TRANSACT_SAVINGS: enabled,
     * and non-zero), and the two accounts of an arity-2 operation distinct (ROADMAP 3.3). "In range" means some
     * cluster owns the account - whether this one does is 2b's question, not this one's.
     */
    private boolean isValid(Operation op) {
        for (int account : op.accounts()) {
            if (!shardMap.contains(account)) {
                return false;
            }
        }
        return switch (op) {
            case Balance b         -> true;
            case DepositChecking d -> d.v() > 0;
            case WriteCheck w      -> w.v() > 0;
            // ROADMAP 7.2: only where the config enables it. V may be negative - a withdrawal
            // from savings, refused at resolution if it would overdraw - but not zero, which
            // would hold a lock and a Paxos round to change nothing.
            case TransactSavings t -> transactSavingsEnabled && t.v() != 0;
            case SendPayment s     -> s.v() > 0 && s.n1() != s.n2();
            case Amalgamate a      -> a.n1() != a.n2();
        };
    }

    /**
     * Names EVERY account of op this cluster does not own, with its owner - not just the
     * first one found. See {@link WrongShard} for what naming only one costs the client.
     */
    private List<Action> wrongShard(ClientRef client, Operation op) {
        SortedMap<Integer, ClusterId> owners = new TreeMap<>();
        for (int account : op.accounts()) {
            ClusterId owner = shardMap.owner(account);
            if (!owner.equals(myCluster)) {
                owners.put(account, owner);
            }
        }
        return List.of(new Action.ReplyToClient(answer(client, Outcome.WRONG_SHARD, null,
                new WrongShard(shardMap.epoch(), owners), new TreeMap<>())));
    }

    /** A decision made before consensus: nothing was logged, so this node answers now. */
    private List<Action> reply(ClientRef client, Outcome outcome) {
        return List.of(new Action.ReplyToClient(answer(client, outcome, null, null, new TreeMap<>())));
    }

    /**
     * A reply this node makes itself, on a follower too since M6 (a SESSION or EVENTUAL read,
     * and its refusals). It names the leader as far as this node knows: itself under its
     * ballot; the leader it follows, under the ballot it has promised; or - mid-election - none.
     */
    private ClientReply answer(ClientRef client, Outcome outcome, AccountState balance, WrongShard wrongShard,
                               SortedMap<ClusterId, Long> seen) {
        NodeId leader = paxos.leaderHint();
        Ballot ballot = paxos.isLeader() ? paxos.currentBallot() : leader == null ? null : paxos.promisedBallot();
        return new ClientReply(client, outcome, ballot, leader, false, balance, wrongShard, seen);
    }
}
