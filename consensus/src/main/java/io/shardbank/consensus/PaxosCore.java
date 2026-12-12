package io.shardbank.consensus;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.config.Config;
import io.shardbank.core.op.*;
import io.shardbank.core.time.Clock;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.TimerId;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.AcceptLogEntry;
import io.shardbank.core.types.log.EntryStatus;
import io.shardbank.core.types.log.LogEntry;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.core.types.message.Payload;
import io.shardbank.storage.StorageEngine;
import io.shardbank.storage.exception.StorageException;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Supplier;
import java.util.random.RandomGenerator;

public class PaxosCore {

    /** One log slot. paxos_log is keyed by (seq, phase), so everything here is too. */
    private record Slot(long seq, Phase phase) implements Comparable<Slot> {
        /** Same order as MemoryStorage's LogKey: seq, then Phase declaration order. */
        @Override
        public int compareTo(Slot o) {
            int bySeq = Long.compare(seq, o.seq);
            return bySeq != 0 ? bySeq : phase.compareTo(o.phase);
        }
    }

    /**
     * ROADMAP 6.2: a read that arrived when this leader could not yet prove its state was
     * current. {@code arrivedAt} is on this node's clock; {@code read} reads and replies.
     */
    private record ParkedRead(long arrivedAt, Supplier<List<Action>> read) {}

    /**
     * ROADMAP 6.3: a SESSION read of {@code account} that arrived before this node had executed
     * as far as the client's token, {@code sessionSeq}. {@code arrivedAt} is on this node's clock.
     */
    private record SessionRead(int account, long sessionSeq, long arrivedAt, Supplier<List<Action>> read) {}

    /** A campaign in progress (ARCHITECTURE 9.3): the ballot asked for, and who has promised it. */
    private static final class Election {
        private final Ballot ballot;
        /** What the PREPARE asked for: every promise, this node's own included, starts here (2.8). */
        private final long fromSeq;
        /** Sorted, because 2.3 iterates it and section 6 bans iterating a hash map. */
        private final NavigableMap<NodeId, List<AcceptLogEntry>> promises = new TreeMap<>();

        private Election(Ballot ballot, long fromSeq) {
            this.ballot = ballot;
            this.fromSeq = fromSeq;
        }
    }

    /**
     * "No seq at all", for an empty view. There are no checkpoints until ROADMAP 9.7; an
     * election starts from the candidate's first unfinished seq instead (2.8).
     */
    private static final long NO_CHECKPOINT = 0L;

    /**
     * At most this many slots per CATCHUP_RESP (2.5), so a node that was down for an hour
     * catches up in chunks rather than in one message the size of the log.
     */
    static final int MAX_CATCHUP_ENTRIES = 256;

    /** At most this many undecided slots re-sent per heartbeat, lowest first (2.4). */
    static final int MAX_RESENDS_PER_HEARTBEAT = 256;

    /**
     * Follower side, 6.1: on this node's clock, it votes for no one (and campaigns for no one)
     * before this. Pushed out by every heartbeat it accepts. Set once at construction as well,
     * so a node killed and restarted keeps the promise it may have made just before it died,
     * which lived only in memory.
     */
    private long promiseUntil;

    private final Payload.MetaHeader header;
    private final NodeId me;
    private final ClusterId myCluster;
    private final Topology topology;
    private final StorageEngine storage;
    private final Config.TimeoutConfig timeouts;
    private final RandomGenerator jitter;
    private Ballot promisedBallot;

    /**
     * The ballot this node proposes under, or null when it is not leading.
     * Kept apart from promisedBallot on purpose: the promise is what this node
     * will accept, this is what it is running. They are equal while it leads
     * and diverge the moment another proposer's higher ballot arrives, which
     * is exactly when acks for the old proposal must stop counting.
     */
    private Ballot currentBallot;

    /** Non-null only while this node is a candidate. Never at the same time as currentBallot. */
    private Election election;

    /** Who this node believes leads its cluster, from the last leader message (2.1); null when it knows of none. */
    private NodeId leaderHint;

    /**
     * ROADMAP 2.1, the flag approach. Set by any message from the current leader and
     * read, then cleared, once per suspicion period: the question each period answers
     * is "did the leader say anything at all since the last check".
     */
    private boolean heardFromLeader;

    /**
     * ARCHITECTURE 9.3's duelling-proposer rule: another node's PREPARE was promised
     * within the last prepareBackoffMs, so it is already running and this node should
     * not knock its ballot out with one of its own.
     */
    private boolean sawRecentPrepare;

    /** Current arming of each timer kind; a firing from any older arming is stale (TimerId). */
    private final EnumMap<TimerId.Kind, Long> timerGenerations = new EnumMap<>(TimerId.Kind.class);

    /** Leader side: the next slot propose() hands out. */
    private long nextSeq;

    private long txnCounter = 0;

    /**
     * Leader side only: every slot proposed under currentBallot that has not reached a
     * quorum yet, with the peers that have ACCEPTED it so far (this node is the +1).
     * A slot leaves when its COMMIT goes out, so a late ack from the slowest backup
     * finds nothing and cannot broadcast a second COMMIT. Sorted, because each
     * heartbeat re-sends the LOWEST of these first - they are what execution waits on.
     * Bounded by what is in flight, not by the log.
     */
    private final NavigableMap<Slot, Set<NodeId>> undecided = new TreeMap<>();

    /**
     * Leader side only, ROADMAP 6.1: per follower, the sentAt of the newest heartbeat under
     * currentBallot it has acked. Every value is a reading of THIS node's clock, echoed
     * back, so the lease never compares one node's clock with another's.
     */
    private final NavigableMap<NodeId, Long> ackedSentAt = new TreeMap<>();

    /**
     * Leader side only, 6.1: on this node's clock, no rival can be elected before this.
     * The leader's mirror of a follower's promiseUntil. Reset to "already past" whenever
     * a leadership starts, so a lease is only ever built from acks to that leadership.
     */
    private long leaseUntil;

    /**
     * Leader side only, 6.1: the NEW_VIEW rows this node had not executed when it took
     * over. Until they have run, its state can lack a write the previous leader already
     * answered, and a lease alone does not make a local read correct (canServeLeaseRead).
     */
    private final Set<Slot> viewToExecute = new TreeSet<>();

    /**
     * Leader side only, 6.2: reads waiting for the fallback, in arrival order. In memory
     * only, like a client's open call: a crash or a step-down drops them unanswered, and
     * the client's retry finds whoever leads then.
     */
    private final List<ParkedRead> parkedReads = new ArrayList<>();

    /**
     * Any role, 6.3: SESSION reads waiting for this node to catch up to their token, in arrival
     * order. Unlike parkedReads they survive a change of leader - any replica may answer them,
     * leading or not - but not a crash, and not clientRequestMs.
     */
    private final List<SessionRead> sessionReads = new ArrayList<>();

    /**
     * 2.5. The highest seq this node knows to be decided somewhere - from a leader's
     * heartbeat, or from a COMMIT it could not apply - and the top of the last range it
     * asked for, so a burst of COMMITs it cannot apply produces one request, not one each.
     */
    private long catchUpTarget;
    private long catchUpRequestedTo;

    /** lastAppliedSeq when the previous heartbeat arrived: behind AND not moving is a hole. */
    private long appliedAtLastHeartbeat;

    private Clock clock;

    /**
     * Executed 'P' rows whose 'C' or 'A' has not executed here yet: seq -> the accounts the
     * 'P' holds deltas for. The cursor does not run an entry touching one of these accounts
     * until that outcome has (drainExecute). Rebuilt at construction from storage's copy of
     * the same set (StorageEngine.awaitingOutcome), so a restart keeps waiting.
     */
    private final NavigableMap<Long, List<Integer>> awaitingOutcome = new TreeMap<>();

    private ExecutionListener listener = ExecutionListener.NONE;

    /**
     * Every node starts as a follower that knows of no leader (ROADMAP 2.1 replaces M1's
     * leader-by-configuration). The first suspicion period with no leader in it starts an
     * election, which is how a fresh cluster gets its first leader as well as how a
     * running one replaces a dead one.
     *
     * @param _timeouts heartbeatMs, leaderSuspicionMs and prepareBackoffMs are read here
     * @param _jitter   seeded source for the suspicion-period jitter. Injected, never made
     *                  here: a simulation seed must replay the same elections (ARCHITECTURE 6)
     */
    public PaxosCore(Payload.MetaHeader _header, Topology _topology, StorageEngine storageEngine,
                     Clock clock, Config.TimeoutConfig _timeouts, RandomGenerator _jitter){
        header = _header;
        me = new NodeId(_header.senderNodeId());
        myCluster = new ClusterId(_header.senderClusterId());
        topology = _topology;
        storage = storageEngine;
        this.clock = clock;
        timeouts = Objects.requireNonNull(_timeouts, "timeouts");
        jitter = Objects.requireNonNull(_jitter, "jitter");
        if(!topology.nodesIn(myCluster).contains(me)){
            throw new IllegalArgumentException(me + " is not in cluster " + myCluster);
        }
        // The restart promise (6.1). Here and not in start(): a driver can let a message in
        // before it calls start() - Node did, between opening its transport and starting the
        // core - and a PREPARE answered in that gap is a vote inside a promise this node may
        // have made before it crashed. Counting from construction is safe however late start()
        // comes: the crash came before this constructor ran, so the promise lost with it ended
        // no later than leaseDurationMs from now.
        updatePromiseLease();
        promisedBallot = storageEngine.promisedBallot();
        // Only used once leading, and becomeLeader() sets it from the merged log.
        nextSeq = storageEngine.lastAppliedSeq() + 1;
        // So the very first heartbeat after a restart already counts as "not moving".
        appliedAtLastHeartbeat = storageEngine.lastAppliedSeq();
        // ARCHITECTURE 15.4 step 3: one query over paxos_log_keys, not a decode of the log.
        awaitingOutcome.putAll(storageEngine.awaitingOutcome());
    }

    /**
     * The driver calls this once, before any other event. Arms the first suspicion period,
     * and runs what this node's log holds committed but not executed (15.4 step 2): rows
     * a crash caught between their COMMIT and their execution. Without this they wait for
     * the next COMMIT or catch-up to start the cursor again, and a 'P''s outcome among them
     * keeps that 'P''s accounts held until then.
     *
     * The timer comes first, so it is the first action on any log. What the cursor runs here
     * is a follower's execution - every node starts as one - so it answers no client.
     *
     * <p>The restart promise is not set here but in the constructor, so it holds even for a
     * driver that breaks the "before any other event" rule above.
     */ 
    public List<Action> start(){
        List<Action> actions = new ArrayList<>();
        actions.add(arm(TimerId.Kind.SUSPICION, suspicionPeriodMillis()));
        actions.addAll(drainExecute());
        return actions;
    }

    private void updatePromiseLease(){
        promiseUntil = clock.deadlineAfterMillis(timeouts.leaseDurationMs());
    }

    private boolean isUnderPromiseLease(){
        return !clock.isPast(promiseUntil);
    }


    public boolean isLeader(){
        return currentBallot != null;
    }

    /**
     * ROADMAP 6.1/6.2: may this node answer a read from its own state right now and be
     * linearizable? Leading, holding every write the previous leader answered, and inside
     * a lease no rival can be elected in. A read must ask at the moment it answers, not
     * only when it arrives: promising a higher ballot steps this node down in between.
     */
    public boolean canServeLeaseRead(){
        return isLeader() && viewExecuted() && !clock.isPast(leaseUntil);
    }

    private boolean viewExecuted(){
        return viewToExecute.isEmpty();
    }

    /**
     * ROADMAP 6.2, leader only. Runs {@code read} - a read of this node's executed state and
     * the reply built from it - at a moment when that state holds every write any client has
     * been told about. Under a lease that is now. Otherwise the read is parked, and the
     * fallback runs it once it can prove the same thing another way.
     *
     * <p>The fallback is a confirmation round, not a log entry: a parked read runs as soon
     * as this node still leads, its view has executed, and EITHER a lease holds again OR f
     * followers have acked a heartbeat this node sent after the read arrived. The second
     * needs no clock bound. Each of those f followers had promised no higher ballot when that
     * heartbeat reached it, or it would not have acked; nor had this node, or it would have
     * stepped down. That is f+1 nodes, so no rival had collected f+1 promises - been elected -
     * before the read arrived, and every write answered before then was answered by this
     * leader after executing it, or is in the view it has executed.
     *
     * <p>Strictly after the read: a heartbeat at the same clock reading may have left before
     * the read arrived. The read rides the next periodic heartbeat; nothing is sent for it.
     *
     * @return what {@code read} returned, if it ran now; nothing if it was parked
     */
    public List<Action> linearizableRead(Supplier<List<Action>> read){
        Objects.requireNonNull(read, "read");
        if(!isLeader()){
            throw new IllegalStateException(me + " is not leading and cannot serve a linearizable read");
        }
        if(canServeLeaseRead()){
            return read.get();
        }
        parkedReads.add(new ParkedRead(clock.monotonicNanos(), read));
        return List.of();
    }

    /** Reads waiting for the 6.2 fallback. Zero on a node that is not leading. */
    public int parkedReadCount(){
        return parkedReads.size();
    }

    /**
     * Runs every parked read that may run now (linearizableRead). Called whenever the answer
     * can change: an ack arrived, or a row executed - the last row of the view, perhaps.
     */
    private List<Action> serveParkedReads(){
        if(parkedReads.isEmpty() || !isLeader() || !viewExecuted()) return List.of();
        boolean leased = !clock.isPast(leaseUntil);
        OptionalLong confirmed = quorumAckedSentAt();
        List<Action> actions = new ArrayList<>();
        Iterator<ParkedRead> it = parkedReads.iterator();
        while(it.hasNext()){
            ParkedRead parked = it.next();
            // Subtract then compare, as everywhere a monotonic reading is compared.
            if(leased || (confirmed.isPresent() && confirmed.getAsLong() - parked.arrivedAt() > 0)){
                it.remove();
                actions.addAll(parked.read().get());
            }
        }
        return actions;
    }

    /**
     * Nobody waits for a read this old any more: the client has given up on it. Without this
     * a leader cut off from its followers would park every read sent to it until it heard of
     * the next leader, however long that took.
     */
    private void expireParkedReads(){
        long maxAgeNanos = timeouts.clientRequestMs() * 1_000_000L;
        parkedReads.removeIf(parked -> clock.isPast(parked.arrivedAt() + maxAgeNanos));
    }

    /**
     * ROADMAP 6.3, any node, leading or not. Runs {@code read} - a read of {@code account} from
     * this node's executed state, and the reply built from it - once that state holds everything
     * of this cluster's log up to {@code sessionSeq}, the client's session token. Now, if it
     * already does; otherwise the read waits here, holding nothing (6.5), until execution
     * catches up, and is dropped unanswered after clientRequestMs.
     *
     * <p>No lease and no message: the question is only "have I executed that far", and the
     * answer is in this node's own storage. Every token is a seq some node of this cluster has
     * executed, so it is decided, and every live replica gets there.
     *
     * @return what {@code read} returned, if it ran now; nothing if it waits
     * @see #hasExecutedThrough
     */
    public List<Action> sessionRead(int account, long sessionSeq, Supplier<List<Action>> read){
        Objects.requireNonNull(read, "read");
        if(hasExecutedThrough(account, sessionSeq)){
            return read.get();
        }
        // Here as well as on the suspicion timer: a node whose cursor never moves would
        // otherwise only shed them once a period.
        expireSessionReads();
        sessionReads.add(new SessionRead(account, sessionSeq, clock.monotonicNanos(), read));
        return List.of();
    }

    /**
     * 6.3: does this node's row for {@code account} reflect every entry of this cluster's log up
     * to {@code seq}? Two conditions, because a 'C' runs out of seq order (ARCHITECTURE 11.2):
     * <ul>
     *   <li>the cursor has reached {@code seq} - every 'N' and 'P' up to it has executed;</li>
     *   <li>no 'P' at or below {@code seq} that touches {@code account} is still awaiting its
     *       outcome here. The cursor passed that 'P' when it executed, but a 'C' applies its
     *       deltas at the 'P''s seq, later: a node can have lastAppliedSeq = 9 and still not
     *       show the payment its 'C'(5) carries. The cursor alone would say yes.</li>
     * </ul>
     * A 'P' above {@code seq} does not count. A client whose token is below it has never had a
     * reply from a node past it, so it cannot have seen that transaction's outcome.
     */
    public boolean hasExecutedThrough(int account, long seq){
        if(storage.lastAppliedSeq() < seq) return false;
        for(Map.Entry<Long, List<Integer>> open : awaitingOutcome.headMap(seq, true).entrySet()){
            if(open.getValue().contains(account)) return false;
        }
        return true;
    }

    /** SESSION reads waiting for this node to catch up (sessionRead). */
    public int waitingSessionReadCount(){
        return sessionReads.size();
    }

    /** Runs every waiting SESSION read this node has now caught up to. Called after each drain. */
    private List<Action> serveSessionReads(){
        if(sessionReads.isEmpty()) return List.of();
        List<Action> actions = new ArrayList<>();
        Iterator<SessionRead> it = sessionReads.iterator();
        while(it.hasNext()){
            SessionRead waiting = it.next();
            if(hasExecutedThrough(waiting.account(), waiting.sessionSeq())){
                it.remove();
                actions.addAll(waiting.read().get());
            }
        }
        return actions;
    }

    /** As expireParkedReads: past clientRequestMs, the client has gone elsewhere. */
    private void expireSessionReads(){
        long maxAgeNanos = timeouts.clientRequestMs() * 1_000_000L;
        sessionReads.removeIf(waiting -> clock.isPast(waiting.arrivedAt() + maxAgeNanos));
    }

    public boolean isCandidate(){
        return election != null;
    }

    /** Who this node believes leads its cluster; null while it knows of none. */
    public NodeId leaderHint(){
        return leaderHint;
    }

    /** The ballot this node proposes under; null when it is not leading. Replies carry it. */
    public Ballot currentBallot(){
        return currentBallot;
    }

    /**
     * The highest ballot this node has promised. On a follower, the ballot of the leader it
     * follows - or of a campaign newer than it. A follower's reply to a SESSION or EVENTUAL read
     * names its leaderHint with this (6.3, 6.4); a newer leader's reply replaces it at the client.
     */
    public Ballot promisedBallot(){
        return promisedBallot;
    }

    /** The cluster this node replicates for. TxnCore checks request ownership against it (ROADMAP 3.2). */
    public ClusterId cluster(){
        return myCluster;
    }

    /** What every message this node sends carries. The 2PC halves stamp their messages with it too. */
    public Payload.MetaHeader header(){
        return header;
    }

    /** Which nodes make up each cluster. The 2PC coordinator addresses the participant cluster through it. */
    public Topology topology(){
        return topology;
    }

    /** The node's timeouts. The 2PC coordinator's tick runs on the heartbeat, and its vote timeout is twoPCPrepareMs. */
    public Config.TimeoutConfig timeouts(){
        return timeouts;
    }

    /** One listener: at M1 that is TxnCore, which owns the locks execution releases. */
    public void setExecutionListener(ExecutionListener l){
        listener = Objects.requireNonNull(l, "listener");
    }

    /**
     * A TxnId under the ballot this node is proposing with. The counter lives
     * here, beside currentBallot, because it restarts whenever the ballot
     * changes (TxnId: node + round + counter is unique only per ballot).
     */
    public TxnId mintTxnId(){
        return TxnId.mint(currentBallot, txnCounter++);
    }

    /**
     * Leader only. Put an already-decided value into the next slot: assign seq, persist,
     * ACCEPT to the peers. Never looks inside the value - client entries, M2 no-ops and
     * M4 'P' entries all come through here.
     *
     * Not 'C' or 'A': those never get a seq of their own (ROADMAP 4.2), see proposeOutcome.
     */
    public List<Action> propose(Phase phase, LogValue value){
        if(phase == Phase.COMMIT || phase == Phase.ABORT){
            throw new IllegalArgumentException(phase + " shares its 'P' row's seq: use proposeOutcome");
        }
        if(!isLeader()){
            throw new IllegalStateException(me + " is not leading and cannot propose");
        }
        return acceptAndBroadcast(nextSeq++, phase, value);
    }

    /**
     * Leader only, ROADMAP 4.2. The 'C' or 'A' row of a cross-shard transaction, at the
     * seq its 'P' row already holds: one transaction, one seq, two rows (ARCHITECTURE 7.3).
     * nextSeq does not move. The transaction took its place in the order when its 'P' did;
     * an outcome at a later seq would put other entries between the two halves of it.
     *
     * Each check is against this leader's own log, and each failure is a caller bug:
     *   - a 'P' row for THIS txn is at seq - an outcome needs something to decide;
     *   - that 'P' is CHOSEN (committed or executed here), not only accepted - see below;
     *   - no row of the OTHER outcome is at seq - one transaction, one decision.
     * Proposing the SAME outcome again is allowed: that is what a retry looks like, and
     * accept() confirms an identical value.
     *
     * <p><b>Why the 'P' must be chosen first</b> (found by bench run 4, ROADMAP 7.4). The 'P'
     * and its outcome are two Paxos instances. A 'P' that is only accepted can still lose its
     * seq: if this leader is replaced before a quorum accepts it, a later leader that never saw
     * it may put ANOTHER transaction's 'P' there. The outcome proposed beside it is a separate
     * row, and can survive that - accepted by a node the lost 'P' never reached. A later merge
     * then holds one transaction's 'P' and another's outcome at one seq, every replica commits
     * the pair, storage refuses to execute it (JpaStorage.executedPrepare), and since execution
     * is in order the cluster stops at that seq for good. A chosen 'P' can never be replaced,
     * so an outcome proposed beside one always sits beside its own.
     *
     * <p>Callers propose once the 'P' has executed (TwoPcCoordinator, TwoPcParticipant, both
     * also when recovering, 4.8).
     */
    public List<Action> proposeOutcome(long seq, Phase phase, LogValue value){
        if(phase != Phase.COMMIT && phase != Phase.ABORT){
            throw new IllegalArgumentException("proposeOutcome takes 'C' or 'A', not " + phase);
        }
        if(!isLeader()){
            throw new IllegalStateException(me + " is not leading and cannot propose");
        }
        TxnId txnId = value.resolved().txnId();
        LogEntry prepare = storage.logEntry(seq, Phase.PREPARE)
                .orElseThrow(() -> new IllegalStateException("no 'P' at seq " + seq + " to put "
                        + phase + " of " + txnId + " beside"));
        TxnId prepared = prepare.logValue().resolved().txnId();
        if(!prepared.equals(txnId)){
            throw new IllegalStateException("the 'P' at seq " + seq + " is " + prepared + ", not " + txnId);
        }
        if(prepare.status() == EntryStatus.ACCEPTED){
            throw new IllegalStateException("the 'P' of " + txnId + " at seq " + seq + " is not chosen yet: "
                    + "it could still lose its seq to another transaction's, leaving " + phase + " beside that");
        }
        Phase other = phase == Phase.COMMIT ? Phase.ABORT : Phase.COMMIT;
        if(storage.logEntry(seq, other).isPresent()){
            throw new IllegalStateException("seq " + seq + " already holds " + other + " for " + txnId
                    + "; proposing " + phase + " as well would decide it both ways");
        }
        return acceptAndBroadcast(seq, phase, value);
    }

    /** Persisted here BEFORE broadcasting: onAccepted's +1 counts this node, so it must hold the value already. */
    private List<Action> acceptAndBroadcast(long seq, Phase phase, LogValue value){
        try{
            storage.accept(seq, phase, currentBallot, value);
        } catch (RuntimeException ex){
            throw ex instanceof StorageException se ? se
                    : new StorageException("Error in PaxosCore: ", ex);
        }
        undecided.put(new Slot(seq, phase), new TreeSet<>());
        return broadcast(new Payload.Accept(header, currentBallot, seq, phase, value));
    }

    public List<Action> onMessageRecieved(NodeId from, Payload msg) {
        // The acceptors are exactly this cluster's nodes (ROADMAP 3.4). Nothing else checks
        // who a message is from: without this, a PROMISE or ACCEPTED from another cluster
        // would count toward a quorum here, and an ACCEPT would be written into this
        // cluster's log and make this node follow another cluster's leader. Peers never send
        // across clusters, so this guards against a misrouted message or a node started
        // with a different config - and against M4, whose TPC_* traffic between leaders
        // shares the transport.
        if (!topology.nodesIn(myCluster).contains(from)) return List.of();
        return switch (msg){
            case Payload.Accept a -> onAccept(from, a);
            case Payload.Accepted a -> onAccepted(from, a);
            case Payload.Commit c -> onCommit(from, c);
            case Payload.Prepare p -> onPrepare(from, p);
            case Payload.Promise p -> onPromise(from, p);
            case Payload.NewView nv -> onNewView(from, nv);
            case Payload.Heartbeat hb -> onHeartbeat(from, hb);
            case Payload.HeartbeatAck hack -> onHeartbeatAck(from, hack);
            case Payload.CatchUpReq req -> onCatchUpReq(from, req);
            case Payload.CatchUpResp resp -> onCatchUpResp(from, resp);
            default -> throw new IllegalStateException("Unexpected value: " + msg);
        };
    }

    // ---- timers (ROADMAP 2.1) -------------------------------------------------

    public List<Action> onTimer(TimerId timer){
        // Re-armed since this firing was queued: the core has already moved on (TimerId).
        if(timer.generation() != generation(timer.kind())) return List.of();
        return switch (timer.kind()){
            case HEARTBEAT -> onHeartbeatTimer();
            case SUSPICION -> onSuspicionTimer();
            case PREPARE_QUIET -> {
                sawRecentPrepare = false;
                yield List.of();
            }
            case TPC_TICK, TPC_STATUS -> throw new IllegalStateException(
                    timer.kind() + " is a 2PC timer: ReplicaCore routes it to TwoPcCoordinator or TwoPcParticipant");
        };
    }

    /**
     * Leader: tell every follower it is still here and how far it has executed, re-send
     * whatever has not reached a quorum yet, then go again.
     */
    private List<Action> onHeartbeatTimer(){
        // Stepped down since this was armed. Not re-arming is what ends the chain.
        if(!isLeader()) return List.of();
        expireParkedReads();
        List<Action> actions = new ArrayList<>(broadcast(
                new Payload.Heartbeat(header, currentBallot, storage.lastAppliedSeq(), clock.monotonicNanos())));
        actions.addAll(resendUndecided());
        actions.add(arm(TimerId.Kind.HEARTBEAT, timeouts.heartbeatMs()));
        return actions;
    }

    /**
     * Nothing else re-sends a lost ACCEPT or ACCEPTED, and a single lost NEW_VIEW would
     * otherwise leave every recovered slot short of a quorum forever. Catch-up cannot
     * rescue those, because nobody holds them committed yet. So each heartbeat
     * re-proposes the lowest undecided slots, to the peers that have not answered them.
     * An acceptor treats a repeat exactly like the first copy, so this is always safe.
     */
    private List<Action> resendUndecided(){
        List<Action> actions = new ArrayList<>();
        int resent = 0;
        for(Map.Entry<Slot, Set<NodeId>> pending : undecided.entrySet()){
            if(resent++ == MAX_RESENDS_PER_HEARTBEAT) break;
            Slot slot = pending.getKey();
            List<NodeId> silent = new ArrayList<>();
            for(NodeId peer : peers()){
                if(!pending.getValue().contains(peer)) silent.add(peer);
            }
            if(silent.isEmpty()) continue;
            LogValue value = storage.logEntry(slot.seq(), slot.phase())
                    .orElseThrow(() -> new StorageException("undecided slot " + slot + " is not in the log"))
                    .logValue();
            actions.add(new Action.Broadcast(silent,
                    new Payload.Accept(header, currentBallot, slot.seq(), slot.phase(), value)));
        }
        return actions;
    }

    /**
     * One timer per period instead of a reset on every leader message: fire, read "was
     * the leader heard from since last time", clear the answer, start the next period.
     * A dead leader is therefore noticed between one and two periods after its last
     * message. The period runs on a leader too, so one that steps down is already being
     * watched without anyone having to remember to start it.
     */
    private List<Action> onSuspicionTimer(){
        boolean suspect = !isLeader() && !heardFromLeader && !sawRecentPrepare;
        heardFromLeader = false;
        // Every role runs this timer, and any role may hold SESSION reads (6.3).
        expireSessionReads();
        List<Action> actions = new ArrayList<>();
        if(suspect){
            // A candidate lands here too when its campaign did not finish in a
            // period: it tries again one round higher.
            actions.addAll(startElection());
        }
        actions.add(arm(TimerId.Kind.SUSPICION, suspicionPeriodMillis()));
        return actions;
    }

    /**
     * leaderSuspicionMs plus up to half of it again, drawn fresh every period. The
     * spread is what stops every follower of a dead leader from firing in the same
     * millisecond and duelling (9.3).
     */
    private long suspicionPeriodMillis(){
        long base = timeouts.leaderSuspicionMs();
        return base + jitter.nextLong(base / 2 + 1);
    }

    private Action arm(TimerId.Kind kind, long delayMillis){
        long next = generation(kind) + 1;
        timerGenerations.put(kind, next);
        return new Action.SetTimer(new TimerId(kind, next), delayMillis);
    }

    private long generation(TimerId.Kind kind){
        return timerGenerations.getOrDefault(kind, 0L);
    }

    // ---- election: PREPARE / PROMISE (ROADMAP 2.2) ------------------------------

    /**
     * Paxos phase 1a, ARCHITECTURE 9.3 step 1. One round above the highest ballot this
     * node has PROMISED, not above its own last ballot, so it beats every ballot it has
     * seen. Promised to itself, on disk, before PREPARE leaves.
     *
     * <p>It asks only for the log from its first unfinished seq up (ROADMAP 2.8). Asking
     * from seq 1 made every election cost the whole log - read, shipped, merged and written
     * again by every node, one storage transaction per row - and on a bench run 2,200 rows
     * long that cost was what kept elections coming (7.4, run 4). Fixed here, at the start
     * of the campaign: while it runs, the first unfinished seq can only move up - an outcome
     * executes, or more rows do - since a new 'P' only ever executes at lastApplied + 1.
     * So the value asked for never leaves out a seq the merge needs.
     */
    private List<Action> startElection(){
        if(isUnderPromiseLease()){
            return List.of();
        }
        Ballot ballot = Ballot.next(promisedBallot, me);
        storage.promise(ballot);
        promisedBallot = ballot;
        leaderHint = null;
        long fromSeq = firstUnfinishedSeq();
        election = new Election(ballot, fromSeq);
        // Its own promise is one of the f+1, log included (9.3 step 3). The topology
        // has at least three nodes, so this alone is never a quorum.
        election.promises.put(me, acceptLog(fromSeq));
        return broadcast(new Payload.Prepare(header, ballot, fromSeq));
    }

    /**
     * The first seq this node is not finished with (ROADMAP 2.8). Below it, every seq has
     * executed its 'N', or its 'P' and that 'P''s outcome, so every value chosen there is
     * known here and no voter's log could change one.
     *
     * <p>Not simply lastApplied + 1: a 'C' or 'A' goes at its 'P''s seq, which the cursor
     * passed when the 'P' executed. A 'C' chosen there by the old leader, and never
     * committed, may be held only by the voters; asked from lastApplied + 1, they would not
     * report it, the merge would not carry it, nobody would recover the 'P', and the
     * coordinator would answer the participant ABORTED beside a chosen 'C'. awaitingOutcome
     * holds exactly those 'P's, kept by execute() and rebuilt at restart.
     */
    private long firstUnfinishedSeq(){
        return awaitingOutcome.isEmpty() ? storage.lastAppliedSeq() + 1 : awaitingOutcome.firstKey();
    }

    /**
     * Paxos phase 1b, 9.3 step 2. The promise is on disk BEFORE the PROMISE exists: a
     * node that promised, crashed and came back without it could accept an old
     * leader's ACCEPT that the new leader had counted on it refusing - two values
     * decided at one seq. Returning the reply as an action after storage.promise() has
     * returned is what gives that order.
     */
    private List<Action> onPrepare(NodeId from, Payload.Prepare prepare){

        if(isUnderPromiseLease()){
            return List.of();
        }

        Ballot ballot = prepare.ballot();
        // An older campaign. Silence: promising it would be breaking a promise.
        if(ballot.compareTo(promisedBallot) < 0) return List.of();

        // Equal is a duplicate of a PREPARE already promised: that promise is durable,
        // and answering again is what makes this handler idempotent (ARCHITECTURE 3).
        if(ballot.isGreaterThan(promisedBallot)){
            storage.promise(ballot);
            promisedBallot = ballot;
            // Its owner is only a candidate so far, so there is no leader to point at.
            yieldTo(ballot, null);
        }

        sawRecentPrepare = true;
        List<Action> actions = new ArrayList<>();
        actions.add(arm(TimerId.Kind.PREPARE_QUIET, timeouts.prepareBackoffMs()));
        actions.add(new Action.Send(from, new Payload.Promise(header, ballot, acceptLog(prepare.fromSeq()))));
        return actions;
    }

    /** 9.3 step 3: f+1 promises for this campaign's ballot, counting its own, and it leads. */
    private List<Action> onPromise(NodeId from, Payload.Promise promise){
        // Only the campaign still running counts. A promise for an earlier ballot of
        // ours, or one arriving after this campaign won or was abandoned, is noise.
        if(election == null || !promise.ballot().equals(election.ballot)) return List.of();

        election.promises.putIfAbsent(from, promise.acceptLog());   // a duplicate is not a second vote
        if(election.promises.size() < topology.quorumSize(myCluster)) return List.of();
        return becomeLeader();
    }

    /**
     * Everything this node has accepted from fromSeq up (9.3; ROADMAP 2.8): the candidate
     * already knows every value chosen below that, so rows there would teach it nothing.
     */
    private List<AcceptLogEntry> acceptLog(long fromSeq){
        List<AcceptLogEntry> log = new ArrayList<>();
        for(LogEntry entry : storage.logEntriesBetween(fromSeq, Long.MAX_VALUE)){
            log.add(AcceptLogEntry.of(entry));
        }
        return log;
    }

    // ---- NEW_VIEW (ROADMAP 2.3) -------------------------------------------------

    /**
     * This node now leads ballot b. Before anything new, it proposes the old log again
     * under b (9.4): the merged view, no-ops in the holes, accepted here first - as
     * propose() does - and then sent as one NEW_VIEW instead of an ACCEPT per slot.
     *
     * From here it is the M1 path (2.4): every slot of the view is undecided under b,
     * onAccepted() counts the ACCEPTEDs each follower sends back, and drainExecute()
     * applies them in order. It skips what this node already executed without being told,
     * because it starts from lastAppliedSeq + 1 and execute() refuses to apply twice.
     */
    private List<Action> becomeLeader(){
        Election won = election;
        election = null;
        currentBallot = won.ballot;
        leaderHint = me;
        // TxnId is unique per (node, round, counter); a new ballot is a new round.
        txnCounter = 0;
        // Anything left from an earlier leadership of ours is proposed again below, and
        // its ACCEPTEDs must be counted under this ballot.
        undecided.clear();
        // Acks to an earlier leadership of ours are promises to that one, not to b.
        ackedSentAt.clear();
        leaseUntil = clock.monotonicNanos();
        viewToExecute.clear();
        parkedReads.clear();

        List<AcceptLogEntry> view = mergePromises(won);
        List<LogEntry> pending = new ArrayList<>();
        long applied = storage.lastAppliedSeq();
        for(AcceptLogEntry entry : view){
            // Already executed here means already chosen, and the merge can only have
            // picked the chosen value, so accept() confirms it rather than changing it.
            // A different value would throw - that is I3 breaking, and it should be loud.
            storage.accept(entry.seq(), entry.phase(), currentBallot, entry.value());
            // Still counted even if executed here: the followers that have not executed
            // it need this slot's COMMIT under b, and that needs a quorum under b.
            Slot slot = new Slot(entry.seq(), entry.phase());
            undecided.put(slot, new TreeSet<>());
            // Not run here yet: past the cursor, or an outcome whose 'P' is still awaiting
            // it. Any other row of the view the cursor has already executed.
            if(entry.seq() > applied || (isOutcome(entry.phase()) && awaitingOutcome.containsKey(entry.seq()))){
                viewToExecute.add(slot);
            }
            // From the view, not from this node's own log: the view is what the merge chose,
            // and the log can still hold a stale minority row beside it (mergePromises).
            if(entry.seq() > applied || awaitingOutcome.containsKey(entry.seq())){
                pending.add(storage.logEntry(entry.seq(), entry.phase()).orElseThrow());
            }
        }
        long top = view.isEmpty() ? NO_CHECKPOINT : view.getLast().seq();
        nextSeq = Math.max(top, applied) + 1;

        List<Action> actions = new ArrayList<>(broadcast(new Payload.NewView(header, currentBallot, view)));
        // Before any client request can reach TxnCore under this leadership.
        actions.addAll(listener.onBecameLeader(pending));
        actions.add(arm(TimerId.Kind.HEARTBEAT, timeouts.heartbeatMs()));
        return actions;
    }

    /**
     * ARCHITECTURE 9.4.
     *
     * Per slot, the value accepted under the HIGHEST ballot wins. If anything was
     * decided in that slot it was decided at some ballot b0, a majority accepted it
     * then, and every proposal since b0 carried the same value - so the highest ballot
     * any promise reports is either b0 or later, and holds the decided value either way.
     * A value from a lower ballot may never have been decided, and must lose.
     *
     * Every seq from the PREPARE's fromSeq up to the highest one reported that NO promise
     * mentions gets a no-op: execution is strictly in order, so a hole would block it
     * forever, and nobody can know what the old leader meant to put there.
     *
     * Only seqs from fromSeq up take part (ROADMAP 2.8). A voter that predates the field
     * answers with its whole log, and a stale minority row below fromSeq would then meet
     * no rival - this node's own promise stops at fromSeq - and win a seq whose chosen
     * value this node has already executed.
     *
     * Keyed by slot, like paxos_log - and then across the phases of one seq (ROADMAP 4.8),
     * because each (seq, phase) is its own Paxos instance. A stale row accepted by a
     * minority would otherwise be proposed again beside the chosen one, and decided too:
     * an 'N' where a 'P' was chosen, a 'C' where an 'A' was - one transaction decided
     * both ways - or one transaction's outcome beside another's 'P'. See keepOneRowPerRole.
     */
    private List<AcceptLogEntry> mergePromises(Election won){
        NavigableMap<Slot, AcceptLogEntry> merged = new TreeMap<>();
        for(List<AcceptLogEntry> log : won.promises.values()){
            for(AcceptLogEntry entry : log){
                if(entry.seq() < won.fromSeq) continue;
                merged.merge(new Slot(entry.seq(), entry.phase()), entry,
                        (kept, other) -> other.ballot().isGreaterThan(kept.ballot()) ? other : kept);
            }
        }
        keepOneRowPerRole(merged);

        long top = merged.isEmpty() ? NO_CHECKPOINT : merged.lastKey().seq();
        // From the PREPARE's fromSeq: everything below it executed here, so it has no hole.
        // Above it, this node's own promise holds every row it executed, so a seq that no
        // promise mentions is a real hole, never one of those.
        for(long seq = won.fromSeq; seq <= top; seq++){
            // SINGLE is the first phase, so this finds any slot at all at this seq.
            Slot atOrAfter = merged.ceilingKey(new Slot(seq, Phase.SINGLE));
            if(atOrAfter == null || atOrAfter.seq() != seq){
                LogValue noop = LogValue.internal(ResolvedTxn.noop(mintTxnId()));
                merged.put(new Slot(seq, Phase.SINGLE), new AcceptLogEntry(seq, Phase.SINGLE, currentBallot, noop));
            }
        }

        List<AcceptLogEntry> view = new ArrayList<>(merged.size());
        for(AcceptLogEntry entry : merged.values()){
            view.add(entry.withBallot(currentBallot));
        }
        return view;
    }

    /**
     * A seq has two roles, and each is one decision even though it spans two slots: the
     * entry ('N' or 'P') and, for a 'P', its outcome ('C' or 'A'). Per role, the row with
     * the higher ballot wins, by the same argument as the per-slot merge: whichever row was
     * chosen at b0 was accepted by a majority at b0, so every later leader saw it and
     * proposed nothing else in that role - and a row from a ballot below the winner's can
     * never have been chosen.
     *
     * <p>Equal ballots cannot happen - one leader never proposes both rows of a role - so
     * they throw. An outcome is dropped with its 'P' if the 'P' lost: it decides nothing.
     *
     * <p>"Its 'P'" is the one with the outcome's TxnId. The per-slot merge can replace one
     * transaction's 'P' with another's at the same seq - a 'P' accepted by a minority loses to
     * a later leader's - and the outcome row, a slot of its own, does not go with it. Kept, it
     * would sit beside a 'P' it does not decide, and once chosen no replica could execute that
     * seq, or anything after it (bench run 4, ROADMAP 7.4). proposeOutcome now waits for a
     * chosen 'P', so no new outcome can be orphaned; this drops any the log already holds.
     */
    private static void keepOneRowPerRole(NavigableMap<Slot, AcceptLogEntry> merged){
        TreeSet<Long> seqs = new TreeSet<>();
        for(Slot slot : merged.keySet()){
            seqs.add(slot.seq());
        }
        for(long seq : seqs){
            dropLoser(merged, seq, Phase.SINGLE, Phase.PREPARE);
            dropLoser(merged, seq, Phase.COMMIT, Phase.ABORT);
            AcceptLogEntry prepare = merged.get(new Slot(seq, Phase.PREPARE));
            for(Phase outcome : List.of(Phase.COMMIT, Phase.ABORT)){
                AcceptLogEntry row = merged.get(new Slot(seq, outcome));
                if(row != null && (prepare == null
                        || !prepare.value().resolved().txnId().equals(row.value().resolved().txnId()))){
                    merged.remove(new Slot(seq, outcome));
                }
            }
        }
    }

    private static void dropLoser(NavigableMap<Slot, AcceptLogEntry> merged, long seq, Phase one, Phase other){
        AcceptLogEntry a = merged.get(new Slot(seq, one));
        AcceptLogEntry b = merged.get(new Slot(seq, other));
        if(a == null || b == null) return;
        if(a.ballot().equals(b.ballot())){
            throw new IllegalStateException("seq " + seq + " has both " + one + " and " + other
                    + " accepted under " + a.ballot() + ": one leader proposed both");
        }
        merged.remove(new Slot(seq, a.ballot().isGreaterThan(b.ballot()) ? other : one));
    }

    /**
     * 2.4, follower side. Every entry is an ACCEPT under the NEW_VIEW's ballot (9.4):
     * re-accepted even if this node accepted it before under an older ballot, and
     * ACCEPTED even if it already executed it - the leader needs that ack for its quorum
     * on the slot, and accept() only confirms a value it already holds committed.
     */
    private List<Action> onNewView(NodeId from, Payload.NewView newView){
        Ballot ballot = newView.ballot();
        // Below the promise: another election has happened since this view was sent.
        if(!followLeader(from, ballot)) return List.of();

        List<Action> actions = new ArrayList<>(newView.entries().size());
        for(AcceptLogEntry entry : newView.entries()){
            if(!entry.ballot().equals(ballot)){
                throw new IllegalStateException("NEW_VIEW under " + ballot + " carries seq "
                        + entry.seq() + " under " + entry.ballot());
            }
            storage.accept(entry.seq(), entry.phase(), ballot, entry.value());
            actions.add(new Action.Send(from, new Payload.Accepted(header, ballot, entry.seq(), entry.phase())));
        }
        return actions;
    }

    /**
     * 2.1, and the 2.5 hole check. Behind the leader's commitIndex is normal for a moment
     * under load - its COMMITs are still in flight - so a follower only asks when it is
     * behind AND has not executed anything since the previous heartbeat. That is also
     * the only way an idle cluster finds a hole: with no traffic, no COMMIT ever fails.
     */
    private List<Action> onHeartbeat(NodeId from, Payload.Heartbeat heartbeat){
        if(!followLeader(from, heartbeat.ballot())) return List.of();

        long applied = storage.lastAppliedSeq();
        boolean stalled = applied == appliedAtLastHeartbeat;
        appliedAtLastHeartbeat = applied;
        catchUpTarget = Math.max(catchUpTarget, heartbeat.commitIndex());
        // 6.1: no vote for anyone else until this runs out.
        updatePromiseLease();
        List<Action> actions = new ArrayList<>();
        actions.add(new Action.Send(from,
                new Payload.HeartbeatAck(header, heartbeat.ballot(), heartbeat.sentAtNanos())));

        // Forced: a stalled node re-asks every heartbeat, which is also how a lost
        // CATCHUP_REQ or CATCHUP_RESP gets retried.
        if(stalled) actions.addAll(requestCatchUp(from, true));
        actions.addAll(requestOutcomes(from));
        return actions;
    }

    /**
     * 6.1, leader side. The follower's promise started when the heartbeat REACHED it,
     * which is after the heartbeat's sentAt, so a lease counted from sentAt on this
     * node's clock can only end before that promise does, never after it.
     *
     * The follower needs no reply. What comes back is any parked read this ack releases (6.2).
     */
    private List<Action> onHeartbeatAck(NodeId from, Payload.HeartbeatAck heartbeatAck){
        // An ack under any other ballot is a promise to a leadership that is over. A
        // non-leader holds no lease at all.
        if(!isLeader() || !heartbeatAck.ballot().equals(currentBallot)) return List.of();

        // Acks can overtake each other, and an older one must not pull a promise back.
        ackedSentAt.merge(from, heartbeatAck.echoedSentAtNanos(),
                (kept, echoed) -> echoed - kept > 0 ? echoed : kept);
        renewLease();
        return serveParkedReads();
    }

    /**
     * The lease runs from the f-th freshest ack: the newest heartbeat that f followers
     * have ALL promised on. With this node that is f+1, and any f+1 a rival collects must
     * include one of them, who refuses its PREPARE until that promise runs out (onPrepare).
     * Each follower's value only grows, so the lease never moves backwards.
     */
    private void renewLease(){
        OptionalLong promisedFrom = quorumAckedSentAt();
        if(promisedFrom.isPresent()){
            leaseUntil = promisedFrom.getAsLong() + leaseNanosAfterDrift();
        }
    }

    /**
     * The sentAt of the newest heartbeat under currentBallot that f followers have all acked
     * - with this node, f+1. Empty until f have acked anything. The lease runs from it, and
     * the 6.2 fallback compares it with when a read arrived.
     */
    private OptionalLong quorumAckedSentAt(){
        int f = topology.f(myCluster);
        if(ackedSentAt.size() < f) return OptionalLong.empty();
        List<Long> newestFirst = new ArrayList<>(ackedSentAt.values());
        // Subtract then compare, like Clock's helpers: nanoTime values may wrap.
        newestFirst.sort((a, b) -> Long.signum(b - a));
        return OptionalLong.of(newestFirst.get(f - 1));
    }

    /**
     * leaseDurationMs as the leader may count it on its own clock. The follower times its
     * promise on ITS clock, and each clock may drift by clockDriftPpm either way; the worst
     * case is the leader's running slow while the follower's runs fast, so the leader gives
     * up twice the drift. Rounded up, because rounding the margin down rounds the lease up.
     */
    private long leaseNanosAfterDrift(){
        long leaseNanos = timeouts.leaseDurationMs() * 1_000_000L;
        long margin = (long) Math.ceil(leaseNanos * 2.0 * timeouts.clockDriftPpm() / 1_000_000.0);
        return leaseNanos - margin;
    }

    // ---- catch-up (ROADMAP 2.5) ---------------------------------------------------

    /**
     * ARCHITECTURE 9.5, pull. Asks {@code from} for [lastAppliedSeq + 1, catchUpTarget],
     * at most one chunk. Unforced, it asks only past what it already asked for, so a
     * burst of COMMITs this node cannot apply costs one request, not one per COMMIT.
     *
     * Not triggered by an ACCEPT beyond the hole, although 9.5 lists that: under
     * pipelining that is every ACCEPT, not a sign that anything is missing.
     */
    private List<Action> requestCatchUp(NodeId from, boolean force){
        long next = storage.lastAppliedSeq() + 1;
        if(catchUpTarget < next) return List.of();
        long to = Math.min(catchUpTarget, next + MAX_CATCHUP_ENTRIES - 1);
        if(!force && to <= catchUpRequestedTo) return List.of();
        catchUpRequestedTo = to;
        return List.of(new Action.Send(from, new Payload.CatchUpReq(header, next, to)));
    }

    /**
     * The other gap: a 'C' or 'A' this node missed sits at a seq the cursor has already
     * passed, so requestCatchUp's range never covers it - and a missed 'C' leaves this
     * replica's balances short of the leader's for good. So while a 'P' awaits its outcome
     * here, every heartbeat asks for that seq alone. The answer carries decided rows only,
     * so until the outcome is decided it brings nothing new, and asking again is harmless.
     */
    private List<Action> requestOutcomes(NodeId from){
        List<Action> actions = new ArrayList<>(awaitingOutcome.size());
        for(long seq : awaitingOutcome.keySet()){
            actions.add(new Action.Send(from, new Payload.CatchUpReq(header, seq, seq)));
        }
        return actions;
    }

    /**
     * Answers with what is DECIDED here and nothing else. An ACCEPTED slot is only a
     * vote this node cast, and the requester must never install a vote as a result.
     * Any node may answer; at M2 it is always the leader that is asked.
     */
    private List<Action> onCatchUpReq(NodeId from, Payload.CatchUpReq req){
        if(req.fromSeq() < 1 || req.toSeq() < req.fromSeq()) return List.of();
        long to = Math.min(req.toSeq(), req.fromSeq() + MAX_CATCHUP_ENTRIES - 1);
        List<AcceptLogEntry> decided = new ArrayList<>();
        for(LogEntry entry : storage.logEntriesBetween(req.fromSeq(), to)){
            if(entry.status() != EntryStatus.ACCEPTED){
                decided.add(AcceptLogEntry.of(entry));
            }
        }
        return decided.isEmpty() ? List.of()
                : List.of(new Action.Send(from, new Payload.CatchUpResp(header, decided)));
    }

    /**
     * Installs each decided value (learnChosen: no vote, no promise change), executes
     * whatever that unblocks, and asks for the next chunk straight away if it made
     * progress and is still behind - a long gap drains at network speed, not one chunk
     * per heartbeat. No progress means the peer had nothing useful; the next heartbeat
     * decides whether to ask again.
     */
    private List<Action> onCatchUpResp(NodeId from, Payload.CatchUpResp resp){
        long before = storage.lastAppliedSeq();
        for(AcceptLogEntry entry : resp.entries()){
            storage.learnChosen(entry.seq(), entry.phase(), entry.ballot(), entry.value());
        }
        List<Action> actions = new ArrayList<>(drainExecute());
        if(storage.lastAppliedSeq() > before){
            actions.addAll(requestCatchUp(from, true));
        }
        return actions;
    }

    // ---- following a leader -------------------------------------------------------

    /**
     * A message from a leader at or above this node's promise: the current suspicion
     * period has heard from the leader, and this is who clients should be sent to. A
     * ballot below the promise belongs to a leader that has been replaced and has not
     * noticed yet; its messages must not keep this node from electing a new one.
     *
     * A higher ballot is promised here too, durably, and not only when an ACCEPT
     * carries it. An idle cluster sends nothing but heartbeats, and a follower whose
     * promise stayed below its leader's ballot would open its next campaign below it
     * and spend a whole period being ignored. Promising more only ever means refusing
     * more, so this is safe whenever it happens.
     *
     * @return false if the message came from a leader this node no longer follows
     */
    private boolean followLeader(NodeId from, Ballot ballot){
        if(ballot.compareTo(promisedBallot) < 0 || from.equals(me)) return false;
        if(ballot.isGreaterThan(promisedBallot)){
            storage.promise(ballot);
            promisedBallot = ballot;
        }
        yieldTo(ballot, from);
        heardFromLeader = true;
        leaderHint = from;
        return true;
    }

    /**
     * This node has seen a ballot above the one it is leading or campaigning with, so
     * that leadership or campaign can no longer finish: stop it. newLeader is null when
     * the higher ballot's owner is still only a candidate.
     */
    private void yieldTo(Ballot higher, NodeId newLeader){
        if(isLeader() && higher.isGreaterThan(currentBallot)){
            stepDown(newLeader);
        }
        if(election != null && higher.isGreaterThan(election.ballot)){
            election = null;
        }
    }

    // ---- normal operation ------------------------------------------------------

    private List<Action> onAccept(NodeId from, Payload.Accept acceptMsg){
        try{
            if(acceptMsg.ballot().compareTo(promisedBallot)<0) return List.of();

            storage.accept(acceptMsg.seq(), acceptMsg.phase(), acceptMsg.ballot(), acceptMsg.value());
            Payload.Accepted acceptedMsg = new Payload.Accepted(header, acceptMsg.ballot(), acceptMsg.seq(), acceptMsg.phase());
            if(acceptMsg.ballot().compareTo(promisedBallot) > 0){
                promisedBallot = acceptedMsg.ballot();
            }
            // Accepting a higher ballot means someone else is proposing and we have
            // promised not to help our own proposal or campaign any more.
            followLeader(from, acceptMsg.ballot());

            return List.of(new Action.Send(from, acceptedMsg));
        } catch (RuntimeException ex){
            throw new StorageException("Error in PaxosCore: ",ex);
        }
    }

    /**
     * Leader side, ARCHITECTURE 9.1 step 4: f+1 acks including this node's own
     * decides the slot, and the leader broadcasts COMMIT.
     */
    private List<Action> onAccepted(NodeId from, Payload.Accepted acceptedMsg){
        try{
            // An ack under any other ballot answers a proposal this node is no
            // longer running, and must not count toward the current one. A
            // non-leader is running no proposal at all.
            if(!isLeader() || !acceptedMsg.ballot().equals(currentBallot)) return List.of();

            Slot slot = new Slot(acceptedMsg.seq(), acceptedMsg.phase());
            // Decided already (a late or re-sent ack), or never proposed under this ballot.
            Set<NodeId> slotAcks = undecided.get(slot);
            if(slotAcks == null) return List.of();
            slotAcks.add(from);

            // +1 is this node: the leader persisted the entry before it
            // broadcast ACCEPT, so it is already part of its own quorum.
            if(slotAcks.size() + 1 < topology.quorumSize(myCluster)) return List.of();

            undecided.remove(slot);

            // The leader accepted this slot under this ballot before anyone
            // else did, so false here is not the backup's catch-up case below:
            // it means quorum was reached on a slot this node never accepted.
            if(!storage.markCommitted(acceptedMsg.seq(), acceptedMsg.phase(), acceptedMsg.ballot())){
                throw new StorageException("quorum at seq " + acceptedMsg.seq()
                        + " phase " + acceptedMsg.phase() + " but no entry accepted under ballot "
                        + acceptedMsg.ballot());
            }
            // COMMIT first, then replies: ARCHITECTURE 9.1 steps 4 and 6.
            List<Action> actions = new ArrayList<>(broadcast(new Payload.Commit(header,
                    acceptedMsg.ballot(), acceptedMsg.seq(), acceptedMsg.phase())));
            actions.addAll(drainExecute());
            return actions;
        } catch (RuntimeException ex){
            throw ex instanceof StorageException se ? se
                    : new StorageException("Error in PaxosCore: ", ex);
        }
    }

    /** Backup side, ARCHITECTURE 9.1 step 5. */
    private List<Action> onCommit(NodeId from, Payload.Commit commitMsg){
        try{
            followLeader(from, commitMsg.ballot());
            // false means this node holds no entry accepted under the COMMIT's
            // ballot: it missed the chosen value, and executing whatever it has
            // instead is exactly the divergence the ballot check prevents. It
            // catches up rather than executing (2.5): the sender holds it committed.
            if(!storage.markCommitted(commitMsg.seq(), commitMsg.phase(), commitMsg.ballot())){
                // An outcome at a seq the cursor has passed: requestCatchUp's range starts
                // above it, so ask for that seq alone.
                if(isOutcome(commitMsg.phase()) && commitMsg.seq() <= storage.lastAppliedSeq()){
                    return List.of(new Action.Send(from,
                            new Payload.CatchUpReq(header, commitMsg.seq(), commitMsg.seq())));
                }
                catchUpTarget = Math.max(catchUpTarget, commitMsg.seq());
                return requestCatchUp(from, false);
            }
            return drainExecute();
        } catch (RuntimeException ex){
            throw ex instanceof StorageException se ? se
                    : new StorageException("Error in PaxosCore: ", ex);
        }
    }

    /**
     * Execution is the one thing that must run in seq order; acceptance need not, so a
     * COMMIT can land before its predecessor's (ARCHITECTURE 9.1). An early COMMIT just
     * waits, and the COMMIT that fills the gap executes everything queued behind it.
     *
     * <ul>
     *   <li>'N' and 'P' rows move the cursor (lastAppliedSeq) one seq at a time - whichever
     *       of the two the next seq holds.</li>
     *   <li>A 'C' or 'A' shares its 'P''s seq, which the cursor has already passed. It runs
     *       as soon as it is committed and its 'P' has executed, and before the cursor moves
     *       on, so a node that is behind replays P, its outcome, then the next seq.</li>
     *   <li>The cursor stops at an entry that touches an account of a 'P' still awaiting its
     *       outcome here. The leader never stops there: the 'P''s locks keep any such entry
     *       from being proposed until the outcome has executed, so that order - outcome
     *       first - is the one the leader applied. A backup outside the quorum can hold the
     *       entry before it has the outcome, and running it first would apply the two the
     *       other way round: harmless for additions, a different balance for AMALGAMATE's
     *       set(N1, 0, 0).</li>
     * </ul>
     *
     * <p>Every executed row goes to the listener, and what it returns - a 2PC vote, the
     * proposal of an outcome, a TPC_COMMIT, a cross-shard reply - is returned from here.
     * PaxosCore's own replies are the leader's (ARCHITECTURE 9.1 step 6), for 'N' rows only:
     * a cross-shard client is answered by TwoPcCoordinator once the outcome is known.
     *
     * <p>Parked reads go last (6.2): the last row of a new leader's view may just have run,
     * and a read served after the whole drain sees everything this event executed. So do the
     * SESSION reads waiting for the cursor, or for a 'P''s outcome, to reach their token (6.3).
     */
    private List<Action> drainExecute() {
        List<Action> actions = new ArrayList<>();
        // One entry per pass, outcomes first, so a 'P''s outcome runs before the seq after it.
        boolean ran = true;
        while (ran) {
            ran = executeDecidedOutcome(actions) || executeNext(actions);
        }
        actions.addAll(serveParkedReads());
        actions.addAll(serveSessionReads());
        return actions;
    }

    /**
     * Runs one committed 'C' or 'A' whose 'P' has executed here. False if there is none.
     * Only COMMITTED rows are picked, so execute() applies it and takes it off awaitingOutcome.
     */
    private boolean executeDecidedOutcome(List<Action> actions) {
        for (long seq : awaitingOutcome.keySet()) {
            Optional<LogEntry> commit = committed(seq, Phase.COMMIT);
            Optional<LogEntry> abort = committed(seq, Phase.ABORT);
            if (commit.isPresent() && abort.isPresent()) {
                throw new IllegalStateException("seq " + seq + " has both a 'C' and an 'A' committed");
            }
            Optional<LogEntry> outcome = commit.or(() -> abort);
            if (outcome.isPresent()) {
                execute(outcome.get(), actions);
                return true;
            }
        }
        return false;
    }

    /**
     * Runs the 'N' or 'P' at the cursor's next seq. False if that seq is not committed
     * here yet, or touches an account whose 'P' still awaits its outcome.
     */
    private boolean executeNext(List<Action> actions) {
        long next = storage.lastAppliedSeq() + 1;
        Optional<LogEntry> single = committed(next, Phase.SINGLE);
        Optional<LogEntry> prepare = committed(next, Phase.PREPARE);
        if (single.isPresent() && prepare.isPresent()) {
            throw new IllegalStateException("seq " + next + " has both an 'N' and a 'P' committed");
        }
        Optional<LogEntry> entry = single.or(() -> prepare);
        if (entry.isEmpty() || waitsForAnOutcome(entry.get())) {
            return false;
        }
        execute(entry.get(), actions);
        return true;
    }

    private boolean waitsForAnOutcome(LogEntry entry) {
        List<Integer> accounts = entry.logValue().resolved().accounts();
        for (List<Integer> held : awaitingOutcome.values()) {
            for (int account : accounts) {
                if (held.contains(account)) return true;
            }
        }
        return false;
    }

    /**
     * A false from execute() means the entry was already applied, and everyone who had to
     * hear about it heard then. awaitingOutcome and viewToExecute are updated before the
     * listener runs, so whatever the listener proposes or reads already sees this row as
     * executed.
     */
    private void execute(LogEntry entry, List<Action> actions) {
        if (!storage.execute(entry.seq(), entry.phase())) {
            return;
        }
        viewToExecute.remove(new Slot(entry.seq(), entry.phase()));
        LogValue value = entry.logValue();
        switch (entry.phase()) {
            case PREPARE -> awaitingOutcome.put(entry.seq(), value.resolved().accounts());
            case COMMIT, ABORT -> awaitingOutcome.remove(entry.seq());
            case SINGLE -> { }
        }
        actions.addAll(listener.onExecuted(entry.seq(), entry.phase(), value));
        if (entry.phase() == Phase.SINGLE && isLeader() && value.client() != null) {
            // chargedFee() is the one definition of penaltyApplied, shared
            // with the cached reply in client_sessions. The seq goes into the
            // client's session token (6.3): a SESSION read after this one must
            // reach a replica that has executed it.
            actions.add(new Action.ReplyToClient(new ClientReply(value.client(),
                    Outcome.COMMITTED, currentBallot, me, value.resolved().chargedFee())
                    .withSeen(ClientReply.seenAt(myCluster, entry.seq()))));
        }
    }

    private Optional<LogEntry> committed(long seq, Phase phase) {
        return storage.logEntry(seq, phase).filter(e -> e.status() == EntryStatus.COMMITTED);
    }

    private static boolean isOutcome(Phase phase) {
        return phase == Phase.COMMIT || phase == Phase.ABORT;
    }

    /**
     * Stop proposing. Outstanding acks answer a proposal that can no longer
     * be finished under this ballot; the next leader's NEW_VIEW proposes those
     * slots again (2.3).
     *
     * Parked reads are dropped, not answered: this node can no longer prove its state is
     * current, and an answer now is exactly the stale read 6.2 exists to prevent.
     */
    private void stepDown(NodeId newLeader) {
        currentBallot = null;
        leaderHint = newLeader;
        undecided.clear();
        ackedSentAt.clear();
        parkedReads.clear();
        listener.onSteppedDown();
    }

    /**
     * Every other node in this cluster. Consensus is intra-cluster (ARCHITECTURE 8).
     *
     * <p>One Broadcast rather than N Sends: the recipients differ but the message does
     * not, and saying so lets the transport encode it once.
     */
    private List<Action> broadcast(Payload msg) {
        List<NodeId> peers = peers();
        return peers.isEmpty() ? List.of() : List.of(new Action.Broadcast(peers, msg));
    }

    private List<NodeId> peers() {
        List<NodeId> peers = new ArrayList<>();
        for (NodeId peer : topology.nodesIn(myCluster)) {
            if (!peer.equals(me)) {
                peers.add(peer);
            }
        }
        return peers;
    }
}
