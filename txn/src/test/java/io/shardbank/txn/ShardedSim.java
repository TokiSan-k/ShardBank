package io.shardbank.txn;

import io.shardbank.consensus.PaxosCore;
import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.config.Config;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.Operation;
import io.shardbank.core.time.Scheduler;
import io.shardbank.core.time.VirtualClock;
import io.shardbank.core.time.VirtualScheduler;
import io.shardbank.core.time.VirtualTimeline;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.Event;
import io.shardbank.core.types.TimerId;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.EntryStatus;
import io.shardbank.core.types.log.LogEntry;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Consistency;
import io.shardbank.core.types.message.Payload;
import io.shardbank.shard.Router;
import io.shardbank.shard.ShardMap;
import io.shardbank.storage.memory.MemoryStorage;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Random;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * The default sharded system in one thread (ARCHITECTURE 6, 17.1): three clusters of three
 * nodes, laid out as config/cluster-3x3.yaml, each node a real ReplicaCore - PaxosCore and
 * TxnCore - over its own MemoryStorage, and one VirtualScheduler standing in for the network
 * and every node's timer thread. ROADMAP 3.4's "three independent Paxos groups in one process
 * tree", minus the processes; 3.7's tests are written against it.
 *
 * <p>Grown from consensus/'s ClusterSim, which cannot be reused: consensus/ may not see
 * TxnCore, and ClusterSim models one cluster. Same rules: single-threaded, sorted
 * collections, every random draw from the seed; a crash keeps the node's storage and a
 * restart builds fresh cores over it, exactly as a real crash keeps its SQLite file.
 *
 * <p>Clients hold the correct map and send to whichever node of the target cluster believes
 * it leads - misrouting is TxnCoreRoutingTest's subject, not this harness's. A request that
 * finds no leader is lost, as a real client's would be until it timed out and retried.
 *
 * <p>The same 9000 accounts can also live in ONE cluster of three nodes (ROADMAP 4.10): every
 * operation is then single-shard, which is the reference the sharded layout is checked against.
 *
 * <p>For ROADMAP 6.6, a node's clock can run fast or slow ({@link #setDriftPpm}), and its timers
 * run on that clock; links between two nodes can be cut while clients still reach both
 * ({@link #cut}); and a request can be sent to one chosen node ({@link #submitTo}), the way a
 * client that still believes in a deposed leader would - or, with a SESSION or EVENTUAL level
 * (ROADMAP 6.3, 6.4), the way any client reads from a follower.
 */
final class ShardedSim {

    static final ClusterId C1 = new ClusterId(1);
    static final ClusterId C2 = new ClusterId(2);
    static final ClusterId C3 = new ClusterId(3);
    static final int ACCOUNTS = 9000;
    static final long INITIAL_SAVINGS = 10;
    static final long INITIAL_CHECKING = 10;
    static final long PENALTY = 1;

    /** heartbeat 250, suspicion 1000, prepare backoff 150 - the shipped configs. */
    private static final Config.TimeoutConfig TIMEOUTS = new Config.TimeoutConfig(250, 1000, 150, 5000, 2000, 500, 200);
    private static final long MIN_LATENCY_MILLIS = 1;
    private static final long MAX_LATENCY_MILLIS = 10;

    private final class SimNode {
        final NodeId id;
        final ClusterId cluster;
        final MemoryStorage storage;
        /**
         * This machine's view of the one timeline, with its own origin (ROADMAP 6.1). Outlives a
         * crash, like the hardware it stands for, so a drift set on it survives a restart.
         */
        final VirtualClock clock;
        final Map<TimerId.Kind, Scheduler.Cancellable> timers = new EnumMap<>(TimerId.Kind.class);
        PaxosCore paxos;
        TxnCore txn;
        ReplicaCore core;
        boolean up;
        /** Bumped by every crash, so a previous life's timers and deliveries die with it. */
        int incarnation;

        SimNode(NodeId id) {
            this.id = id;
            this.cluster = topology.clusterOf(id);
            this.clock = VirtualClock.forNode(timeline, id.value(), seed, 0L);
            this.storage = new MemoryStorage(cluster.value());
            // What ReplicaMain does: this cluster's accounts and no others (3.4).
            storage.seedIfEmpty(accountsByCluster.get(cluster), INITIAL_SAVINGS, INITIAL_CHECKING);
        }
    }

    final VirtualTimeline timeline = new VirtualTimeline();
    final VirtualScheduler scheduler = new VirtualScheduler(timeline);

    private final long seed;
    private final Config.PrepareOrder prepareOrder;
    /** ROADMAP 7.2: leaders admit TRANSACT_SAVINGS. Off, the shipped default, unless enabled. */
    private boolean transactSavings;
    private final Random network;
    private final Config config;
    private final Topology topology;
    private final ShardMap shardMap;
    private final Map<ClusterId, List<Integer>> accountsByCluster = new TreeMap<>();
    private final NavigableMap<NodeId, SimNode> nodes = new TreeMap<>();
    private final Map<ClientRef, ClientReply> replies = new HashMap<>();
    private final Map<ClientRef, Long> submittedAtNanos = new HashMap<>();
    private final Map<ClientRef, Long> repliedAtNanos = new HashMap<>();
    /** Who sent each client's first reply. */
    private final Map<ClientRef, NodeId> repliedBy = new HashMap<>();
    private final List<Leadership> leaderships = new ArrayList<>();
    private final List<String> trace = new ArrayList<>();

    /** {@code node} began leading under {@code ballot} at virtual time {@code sinceNanos}. */
    record Leadership(NodeId node, Ballot ballot, long sinceNanos) {}

    /** Lose the next {@code remaining} messages that match, from {@code from} or anyone if null. Checked in the order added. */
    private static final class DropRule {
        final NodeId from;
        final Predicate<Payload> which;
        int remaining;

        DropRule(NodeId from, Predicate<Payload> which, int remaining) {
            this.from = from;
            this.which = which;
            this.remaining = remaining;
        }

        boolean matches(NodeId sender, Payload msg) {
            return remaining > 0 && (from == null || from.equals(sender)) && which.test(msg);
        }
    }

    private final List<DropRule> dropRules = new ArrayList<>();
    /** Cut off from everyone, in both directions, clients included - but still running. */
    private final Set<NodeId> isolated = new TreeSet<>();
    /** Links that lose everything, both ways: pairs of nodes. Only ever asked contains(). */
    private final Set<Set<NodeId>> cuts = new HashSet<>();
    /** Each message is lost with this chance. Zero draws nothing, so older seeds replay unchanged. */
    private double lossProbability;
    private int nextClientId = 1;
    /** submitWithoutDrawing's own client ids, far above submit()'s, so neither shifts the other's. */
    private int nextQuietClientId = 1_000_000;
    private long delivered;
    private long crossClusterSends;
    private long lostRequests;

    ShardedSim(long seed) {
        this(seed, Config.PrepareOrder.PARALLEL);
    }

    /** @param prepareOrder when every coordinator sends TPC_PREPARE (ROADMAP 4.7) */
    ShardedSim(long seed, Config.PrepareOrder prepareOrder) {
        this(seed, prepareOrder, 3);
    }

    /**
     * @param clusters 3 for the shipped layout, or 1: the same accounts in one cluster of
     *                 three nodes, n1-n3, where no operation is ever cross-shard (ROADMAP 4.10)
     */
    ShardedSim(long seed, Config.PrepareOrder prepareOrder, int clusters) {
        this.seed = seed;
        this.prepareOrder = prepareOrder;
        this.network = new Random(seed);
        this.config = config(clusters);
        this.topology = Topology.create(config);
        this.shardMap = ShardMap.create(config, topology);
        for (ClusterId cluster : topology.clusters()) {
            accountsByCluster.put(cluster, shardMap.accountsOf(cluster));
        }
        for (ClusterId cluster : topology.clusters()) {
            for (NodeId id : topology.nodesIn(cluster)) {
                nodes.put(id, new SimNode(id));
            }
        }
    }

    // ---- lifecycle ------------------------------------------------------------

    /** Every node, from its next start on, admits TRANSACT_SAVINGS. Call before startAll(). */
    ShardedSim enableTransactSavings() {
        if (nodes.values().stream().anyMatch(n -> n.up)) {
            throw new IllegalStateException("enable TRANSACT_SAVINGS before any node starts");
        }
        transactSavings = true;
        return this;
    }

    void startAll() {
        for (NodeId id : nodes.keySet()) {
            start(id);
        }
    }

    /** Boots a node from whatever its storage holds - first start and restart alike. */
    void start(NodeId id) {
        SimNode node = nodes.get(id);
        if (node.up) throw new IllegalStateException(id + " is already up");
        node.up = true;
        // Seeded per node AND per life, so a restarted node does not replay its old jitter.
        SplittableRandom jitter = new SplittableRandom(seed * 1_000_003L + id.value() * 7_919L + node.incarnation);
        node.paxos = new PaxosCore(new Payload.MetaHeader(id.value(), node.cluster.value(), shardMap.epoch()),
                topology, node.storage, node.clock, TIMEOUTS, jitter);
        node.txn = new TxnCore(node.paxos, new Resolver(node.storage, PENALTY), node.storage, shardMap, prepareOrder,
                transactSavings);
        node.core = new ReplicaCore(node.paxos, node.txn);
        record(node, "starts");
        apply(node, node.core.start());
    }

    /** kill -9: in-memory state and pending timers go, the storage stays. */
    void crash(NodeId id) {
        SimNode node = nodes.get(id);
        node.up = false;
        node.incarnation++;
        node.timers.values().forEach(Scheduler.Cancellable::cancel);
        node.timers.clear();
        record(node, "crashes");
    }

    void restart(NodeId id) {
        start(id);
    }

    void runForMillis(long millis) {
        scheduler.advanceByMillis(millis);
    }

    /**
     * The network loses the next {@code times} messages matching {@code which}, wherever they
     * are going. Without this the network here never loses anything, and nothing that only
     * a lost message exercises - a retry - would ever run.
     */
    void drop(Predicate<Payload> which, int times) {
        dropRules.add(new DropRule(null, which, times));
    }

    /** As {@link #drop(Predicate, int)}, but only what {@code from} sends. */
    void drop(NodeId from, Predicate<Payload> which, int times) {
        dropRules.add(new DropRule(from, which, times));
    }

    /** The network heals: from now on it loses nothing. */
    void stopDropping() {
        dropRules.clear();
    }

    /** From now on every message, between any two nodes, is lost with chance {@code p}. */
    void loseMessages(double p) {
        if (p < 0 || p >= 1) throw new IllegalArgumentException("loss probability " + p);
        lossProbability = p;
    }

    /**
     * A partition of one: {@code id} keeps running - its timers fire, it may still believe it
     * leads - but nothing it sends arrives, nothing reaches it, and no client can reach it.
     * Unlike {@link #crash}, it keeps its memory, which is how a deposed leader that has not
     * noticed gets made.
     */
    void isolate(NodeId id) {
        isolated.add(id);
        record(nodes.get(id), "is isolated");
    }

    void reconnect(NodeId id) {
        if (isolated.remove(id)) record(nodes.get(id), "is reconnected");
    }

    boolean isIsolated(NodeId id) {
        return isolated.contains(id);
    }

    /**
     * The link between {@code a} and {@code b} loses everything, both ways, until {@link #healCuts}.
     * Unlike {@link #isolate}, each keeps every other link, clients included: a leader cut from
     * its followers this way still takes requests, which is how a deposed leader gets asked.
     */
    void cut(NodeId a, NodeId b) {
        if (a.equals(b)) throw new IllegalArgumentException("a node has no link to itself: " + a);
        cuts.add(Set.of(a, b));
        trace.add(nowMillis() + "ms link " + a + " - " + b + " cut");
    }

    void healCuts() {
        cuts.clear();
        trace.add(nowMillis() + "ms every cut link healed");
    }

    /**
     * {@code id}'s clock runs {@code ppm} parts per million fast (positive) or slow, from now on
     * (VirtualClock.setDriftPpm), and so do its timers: a node whose clock runs fast fires its
     * timers early in real time, as a real one would. Survives a crash, like the hardware.
     */
    void setDriftPpm(NodeId id, double ppm) {
        nodes.get(id).clock.setDriftPpm(ppm);
        trace.add(nowMillis() + "ms " + id + " clock drift " + ppm + " ppm");
    }

    /**
     * Runs in 10 ms steps until {@link #quiet()}, for at most {@code maxMillis}. Whether it got
     * there is the return value: a system that never quiets down is a liveness bug, and the
     * caller decides whether this run should have reached it.
     */
    boolean runUntilQuiet(long maxMillis) {
        for (long waited = 0; waited < maxMillis; waited += 10) {
            if (quiet()) return true;
            runForMillis(10);
        }
        return quiet();
    }

    /**
     * Nothing left in motion: each cluster has exactly one leader, nobody is cut off, the
     * leaders hold no lock and no 2PC transaction, and every up node has applied as far as its
     * leader, with an outcome beside every 'P' it executed. Down nodes are not waited for.
     */
    boolean quiet() {
        if (!isolated.isEmpty()) return false;
        for (ClusterId cluster : topology.clusters()) {
            List<NodeId> leaders = leadersOf(cluster);
            if (leaders.size() != 1) return false;
            SimNode leader = nodes.get(leaders.getFirst());
            if (!leader.txn.heldLocks().isEmpty()
                    || !leader.txn.coordinator().activeTxns().isEmpty()
                    || !leader.txn.participant().activeTxns().isEmpty()) {
                return false;
            }
            long applied = leader.storage.lastAppliedSeq();
            for (NodeId id : topology.nodesIn(cluster)) {
                SimNode node = nodes.get(id);
                if (node.up && (node.storage.lastAppliedSeq() != applied || hasOpenPrepare(node.storage))) {
                    return false;
                }
            }
        }
        return true;
    }

    private static boolean hasOpenPrepare(MemoryStorage storage) {
        for (LogEntry entry : storage.logEntriesBetween(1, storage.lastAppliedSeq())) {
            if (entry.phase() == Phase.PREPARE && !outcomeExecuted(storage, entry.seq())) {
                return true;
            }
        }
        return false;
    }

    private static boolean outcomeExecuted(MemoryStorage storage, long seq) {
        return Stream.of(Phase.COMMIT, Phase.ABORT).anyMatch(phase -> storage.logEntry(seq, phase)
                .filter(e -> e.status() == EntryStatus.EXECUTED).isPresent());
    }

    // ---- clients ----------------------------------------------------------------

    /**
     * One request from a fresh client, sent to the cluster the Router names. Which node
     * receives it is decided on arrival, not on sending: whoever believes it leads then.
     */
    ClientRef submit(Operation op) {
        ClientRef client = new ClientRef(nextClientId++, 1);
        submittedAtNanos.put(client, timeline.nowNanos());
        deliverRequest(client, op);
        return client;
    }

    /**
     * The same request again, under the same ClientRef: what a real client does once its first
     * try has gone unanswered (ShardBankClient). Exactly-once is the cluster's job from here.
     */
    void retry(ClientRef client, Operation op) {
        deliverRequest(client, op);
    }

    /**
     * One request from a fresh client, to {@code to} whatever it believes - a client still
     * talking to a leader that has been replaced. A follower forwards it, and forwards are lost
     * here (apply), so it is answered only if {@code to} leads when it arrives.
     */
    ClientRef submitTo(NodeId to, Operation op) {
        return submitTo(to, op, Consistency.LINEARIZABLE);
    }

    /**
     * As {@link #submitTo(NodeId, Operation)}, asking for {@code consistency}. A SESSION or
     * EVENTUAL BALANCE is answered by {@code to} itself, leading or not (ROADMAP 6.3, 6.4):
     * this is how a client reads from a follower.
     */
    ClientRef submitTo(NodeId to, Operation op, Consistency consistency) {
        ClientRef client = new ClientRef(nextClientId++, 1);
        submittedAtNanos.put(client, timeline.nowNanos());
        SimNode node = nodes.get(to);
        int life = node.incarnation;
        scheduler.schedule(latency(), () -> {
            if (!node.up || node.incarnation != life || isolated.contains(to)) {
                lostRequests++;
                return;
            }
            step(node, () -> node.core.step(new Event.ClientRequest(client, op, consistency)));
        });
        return client;
    }

    /**
     * As {@link #submit}, but arriving after exactly {@code latencyMillis}, under a client id of
     * its own range, and drawing nothing from the network's random stream. Adding these
     * requests to a run therefore leaves every other message's timing as it was, which is what
     * lets ROADMAP 6.5 compare a run with reads to the same run without them, event for event.
     */
    ClientRef submitWithoutDrawing(Operation op, long latencyMillis) {
        return submitWithoutDrawing(op, latencyMillis, Consistency.LINEARIZABLE);
    }

    /** As {@link #submitWithoutDrawing(Operation, long)}, asking for {@code consistency}: 6.5 at every level. */
    ClientRef submitWithoutDrawing(Operation op, long latencyMillis, Consistency consistency) {
        ClientRef client = new ClientRef(nextQuietClientId++, 1);
        submittedAtNanos.put(client, timeline.nowNanos());
        ClusterId target = Router.route(shardMap, op).target();
        scheduler.schedule(latencyMillis, () -> {
            Optional<SimNode> leader = believedLeader(target);
            if (leader.isEmpty() || isolated.contains(leader.get().id)) {
                lostRequests++;
                return;
            }
            step(leader.get(), () -> leader.get().core.step(new Event.ClientRequest(client, op, consistency)));
        });
        return client;
    }

    private void deliverRequest(ClientRef client, Operation op) {
        ClusterId target = Router.route(shardMap, op).target();
        scheduler.schedule(latency(), () -> {
            Optional<SimNode> leader = believedLeader(target);
            if (leader.isEmpty() || isolated.contains(leader.get().id)) {
                lostRequests++;
                trace.add(nowMillis() + "ms " + client + " lost: no reachable leader in " + target);
                return;
            }
            step(leader.get(), () -> leader.get().core.step(new Event.ClientRequest(client, op)));
        });
    }

    Optional<ClientReply> reply(ClientRef client) {
        return Optional.ofNullable(replies.get(client));
    }

    /** Virtual time from submit() to the first reply, if there has been one. */
    OptionalLong latencyNanos(ClientRef client) {
        Long replied = repliedAtNanos.get(client);
        return replied == null ? OptionalLong.empty() : OptionalLong.of(replied - submittedAtNanos.get(client));
    }

    /** Virtual time {@code client} was submitted. */
    long submittedAtNanos(ClientRef client) {
        return submittedAtNanos.get(client);
    }

    /** Virtual time of {@code client}'s first reply, if it has had one. */
    OptionalLong repliedAtNanos(ClientRef client) {
        Long replied = repliedAtNanos.get(client);
        return replied == null ? OptionalLong.empty() : OptionalLong.of(replied);
    }

    /** Which node sent {@code client}'s first reply, if any did. */
    Optional<NodeId> repliedBy(ClientRef client) {
        return Optional.ofNullable(repliedBy.get(client));
    }

    /** Every leadership any node has begun, in the order they began. */
    List<Leadership> leaderships() {
        return List.copyOf(leaderships);
    }

    // ---- observation ----------------------------------------------------------

    List<ClusterId> clusters() {
        return List.copyOf(topology.clusters());
    }

    List<NodeId> nodesIn(ClusterId cluster) {
        return topology.nodesIn(cluster);
    }

    List<Integer> accountsOf(ClusterId cluster) {
        return accountsByCluster.get(cluster);
    }

    ShardMap shardMap() {
        return shardMap;
    }

    PaxosCore paxos(NodeId id) {
        return nodes.get(id).paxos;
    }

    TxnCore txn(NodeId id) {
        return nodes.get(id).txn;
    }

    MemoryStorage storage(NodeId id) {
        return nodes.get(id).storage;
    }

    boolean isUp(NodeId id) {
        return nodes.get(id).up;
    }

    /** Up nodes of {@code cluster} that believe they lead it. */
    List<NodeId> leadersOf(ClusterId cluster) {
        List<NodeId> out = new ArrayList<>();
        for (NodeId id : topology.nodesIn(cluster)) {
            SimNode node = nodes.get(id);
            if (node.up && node.paxos.isLeader()) out.add(id);
        }
        return out;
    }

    /** The client operations node {@code id} has executed, in seq order. No-ops excluded. */
    List<Operation> executedClientOps(NodeId id) {
        MemoryStorage storage = nodes.get(id).storage;
        List<Operation> out = new ArrayList<>();
        for (LogEntry entry : storage.logEntriesBetween(1, storage.lastAppliedSeq())) {
            if (entry.logValue().client() != null) {
                out.add(entry.logValue().origin());
            }
        }
        return out;
    }

    /** Messages any node sent to a node of another cluster. Must stay 0 until M4's 2PC. */
    long crossClusterSends() {
        return crossClusterSends;
    }

    long lostRequests() {
        return lostRequests;
    }

    /** Leadership, lifecycle and client outcomes, timestamped. Identical for identical seeds. */
    List<String> trace() {
        List<String> out = new ArrayList<>(trace);
        out.add("delivered=" + delivered + " crossCluster=" + crossClusterSends + " lost=" + lostRequests);
        return out;
    }

    long nowMillis() {
        return timeline.nowNanos() / 1_000_000L;
    }

    // ---- the driver: what Node does for real ------------------------------------

    /** If two nodes believe they lead (a deposed one that has not noticed), the higher ballot. */
    private Optional<SimNode> believedLeader(ClusterId cluster) {
        return leadersOf(cluster).stream()
                .map(nodes::get)
                .max(Comparator.comparing((SimNode n) -> n.paxos.currentBallot()));
    }

    private void apply(SimNode node, List<Action> actions) {
        for (Action action : actions) {
            switch (action) {
                case Action.Send s -> send(node.id, s.to(), s.msg());
                case Action.Broadcast b -> b.to().forEach(to -> send(node.id, to, b.msg()));
                case Action.SetTimer t -> setTimer(node, t);
                case Action.ReplyToClient r -> {
                    replies.put(r.reply().client(), r.reply());
                    repliedAtNanos.putIfAbsent(r.reply().client(), timeline.nowNanos());
                    repliedBy.putIfAbsent(r.reply().client(), node.id);
                    record(node, "replies " + r.reply().outcome() + " to " + r.reply().client());
                }
                // A follower got it: clients here only send to a believed leader, so this
                // is a leader that stepped down in between. Node drops these too.
                case Action.SendClientRequestToLeader f -> {
                    lostRequests++;
                    record(node, "drops forward for " + f.client());
                }
            }
        }
    }

    private void setTimer(SimNode node, Action.SetTimer set) {
        int life = node.incarnation;
        Scheduler.Cancellable previous = node.timers.put(set.timer().kind(),
                scheduler.scheduleNanos(realNanos(node, set.delayMillis()), () -> {
                    if (node.up && node.incarnation == life) {
                        step(node, () -> node.core.step(new Event.TimerFired(set.timer())));
                    }
                }));
        if (previous != null) previous.cancel();
    }

    /**
     * How long {@code delayMillis} on {@code node}'s clock takes in virtual time: a clock that
     * runs fast gets there sooner. Rounded up, so the node's own clock has always reached the
     * deadline when the timer fires. Exactly delayMillis at zero drift, so older seeds replay.
     */
    private static long realNanos(SimNode node, long delayMillis) {
        long nanos = delayMillis * 1_000_000L;
        double ppm = node.clock.driftPpm();
        return ppm == 0 ? nanos : (long) Math.ceil(nanos / (1 + ppm / 1_000_000.0));
    }

    private void send(NodeId from, NodeId to, Payload msg) {
        if (!topology.clusterOf(from).equals(topology.clusterOf(to))) {
            crossClusterSends++;
        }
        for (DropRule rule : dropRules) {
            if (rule.matches(from, msg)) {
                rule.remaining--;
                trace.add(nowMillis() + "ms " + from + " -> " + to + " " + msg.getClass().getSimpleName() + " lost");
                return;
            }
        }
        // Not traced: at a few percent of every message, the trace would be mostly this.
        if (isolated.contains(from) || isolated.contains(to) || isCut(from, to)
                || (lossProbability > 0 && network.nextDouble() < lossProbability)) {
            return;
        }
        SimNode target = nodes.get(to);
        int life = target.incarnation;
        scheduler.schedule(latency(), () -> {
            // Down now, or crashed and restarted since this was sent: the bytes are gone.
            if (!target.up || target.incarnation != life) {
                return;
            }
            delivered++;
            step(target, () -> target.core.step(new Event.MessageRecieved(from, msg)));
        });
    }

    private boolean isCut(NodeId from, NodeId to) {
        return !cuts.isEmpty() && !from.equals(to) && cuts.contains(Set.of(from, to));
    }

    private long latency() {
        return MIN_LATENCY_MILLIS + network.nextLong(MAX_LATENCY_MILLIS - MIN_LATENCY_MILLIS + 1);
    }

    private void step(SimNode node, Supplier<List<Action>> handler) {
        boolean wasLeader = node.paxos.isLeader();
        Ballot before = node.paxos.currentBallot();
        List<Action> actions = handler.get();
        if (!wasLeader && node.paxos.isLeader()) {
            leaderships.add(new Leadership(node.id, node.paxos.currentBallot(), timeline.nowNanos()));
            record(node, "leads " + node.cluster + " at " + node.paxos.currentBallot());
        } else if (wasLeader && !node.paxos.isLeader()) {
            record(node, "steps down from " + before);
        }
        apply(node, actions);
    }

    private void record(SimNode node, String what) {
        trace.add(nowMillis() + "ms " + node.id + " " + what);
    }

    /**
     * config/cluster-3x3.yaml, minus the ports that nothing here opens - or, with one cluster,
     * the same accounts and timeouts on n1-n3 alone.
     */
    private static Config config(int clusters) {
        List<Config.RangeConfig> ranges = switch (clusters) {
            case 1 -> List.of(new Config.RangeConfig(1, ACCOUNTS, C1));
            case 3 -> List.of(
                    new Config.RangeConfig(1, 3000, C1),
                    new Config.RangeConfig(3001, 6000, C2),
                    new Config.RangeConfig(6001, 9000, C3));
            default -> throw new IllegalArgumentException("1 or 3 clusters, not " + clusters);
        };
        List<Config.NodeConfig> nodeConfigs = new ArrayList<>();
        for (int i = 1; i <= 3 * clusters; i++) {
            nodeConfigs.add(new Config.NodeConfig(new NodeId(i), new ClusterId((i - 1) / 3 + 1),
                    "127.0.0.1", 9000 + i, 9100 + i));
        }
        return new Config(
                new Config.SystemConfig(1, clusters, 3, ACCOUNTS, (int) INITIAL_SAVINGS, (int) INITIAL_CHECKING, (int) PENALTY),
                TIMEOUTS,
                new Config.StorageConfig("memory", "./data", "NORMAL", 64, 500),
                new Config.ConsensusConfig(256, 32, 100),
                nodeConfigs,
                new Config.ShardMapConfig(1L, ranges, Map.of()));
    }
}
