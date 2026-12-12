package io.shardbank.consensus;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.time.Scheduler;
import io.shardbank.core.time.VirtualClock;
import io.shardbank.core.time.VirtualScheduler;
import io.shardbank.core.time.VirtualTimeline;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.TimerId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.LogEntry;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.Payload;
import io.shardbank.storage.memory.MemoryStorage;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NavigableSet;
import java.util.Random;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * A deterministic five-node cluster for election tests (ARCHITECTURE 6, 17.1): PaxosCore
 * driven directly, MemoryStorage as each node's disk, and one VirtualScheduler standing in
 * for both the network and every node's timer thread.
 *
 * <p>Not built on transport/'s SimNetwork, because consensus/ may not depend on transport/
 * (ARCHITECTURE 5). This models only what the M2 tests need - latency, loss, cut links and
 * crash-restart. The sim/ module (ROADMAP 0.7) is where the two should eventually meet.
 *
 * <p>A crash keeps the node's MemoryStorage, exactly as a real crash keeps its SQLite file,
 * and a restart builds a fresh PaxosCore over it. Everything the core held only in memory is
 * gone; everything it persisted is not. That split is what 2.2's "persist before replying"
 * is about, so the harness has to get it right.
 *
 * <p>Single-threaded; every collection is sorted; every random draw comes from the seed.
 */
final class ClusterSim {

    private final class SimNode {
        final NodeId id;
        final MemoryStorage storage = new MemoryStorage(Fixtures.C1.value());
        /**
         * This machine's view of the one timeline, with its own origin (ROADMAP 6.1). Outlives a
         * crash, like the hardware it stands for, so a drift set on it survives a restart.
         */
        final VirtualClock clock;
        final Map<TimerId.Kind, Scheduler.Cancellable> timers = new EnumMap<>(TimerId.Kind.class);
        PaxosCore core;
        boolean up;
        /** Bumped by every crash, so a previous life's timers and deliveries die with it. */
        int incarnation;

        SimNode(NodeId id) {
            this.id = id;
            this.clock = VirtualClock.forNode(timeline, id.value(), seed, 0L);
            storage.seedIfEmpty(1, ACCOUNTS, INITIAL_SAVINGS, INITIAL_CHECKING);
        }
    }

    static final int ACCOUNTS = 100;
    static final long INITIAL_SAVINGS = 10;
    static final long INITIAL_CHECKING = 10;

    final VirtualTimeline timeline = new VirtualTimeline();
    final VirtualScheduler scheduler = new VirtualScheduler(timeline);

    private final long seed;
    private final Random network;
    private final Topology topology = Fixtures.fiveNodes();
    private final NavigableMap<NodeId, SimNode> nodes = new TreeMap<>();
    private final NavigableSet<String> cutLinks = new TreeSet<>();
    private final List<String> trace = new ArrayList<>();

    private final List<LogValue> proposed = new ArrayList<>();
    private boolean workloadOn;

    private double dropRate;
    private long minLatencyMillis = 1;
    private long maxLatencyMillis = 10;
    private long delivered;
    private long dropped;

    ClusterSim(long seed) {
        this.seed = seed;
        this.network = new Random(seed);
        for (NodeId id : Fixtures.ALL) {
            nodes.put(id, new SimNode(id));
        }
    }

    ClusterSim dropRate(double rate) {
        this.dropRate = rate;
        return this;
    }

    // ---- lifecycle ------------------------------------------------------------

    void startAll() {
        for (NodeId id : Fixtures.ALL) {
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
        node.core = new PaxosCore(Fixtures.header(id), topology, node.storage, node.clock, Fixtures.TIMEOUTS, jitter);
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

    /** Cuts both directions between a and b until heal(). */
    void cut(NodeId a, NodeId b) {
        cutLinks.add(a + ">" + b);
        cutLinks.add(b + ">" + a);
    }

    void heal() {
        cutLinks.clear();
    }

    void runForMillis(long millis) {
        scheduler.advanceByMillis(millis);
    }

    /**
     * Proposes one value every {@code everyMillis} to whoever believes it leads, until
     * stopWorkload(). Everything proposed is kept in {@link #proposed()}.
     */
    void startWorkload(long everyMillis, java.util.function.Function<PaxosCore, LogValue> resolve) {
        workloadOn = true;
        scheduler.schedule(everyMillis, new Runnable() {
            @Override public void run() {
                if (!workloadOn) return;
                proposed.addAll(proposeToLeaders(resolve));
                scheduler.schedule(everyMillis, this);
            }
        });
    }

    void stopWorkload() {
        workloadOn = false;
    }

    List<LogValue> proposed() {
        return List.copyOf(proposed);
    }

    /**
     * What TxnCore does with a request, minus TxnCore: hand an already-resolved value to
     * every up node that believes it leads. More than one means a deposed leader that has
     * not noticed yet - its proposal is exactly the "commits everywhere or nowhere" case,
     * so it is proposed there too rather than skipped.
     *
     * @return what was proposed, one value per believed leader
     */
    List<LogValue> proposeToLeaders(java.util.function.Function<PaxosCore, LogValue> resolve) {
        List<LogValue> proposed = new ArrayList<>();
        for (NodeId id : leaders()) {
            SimNode node = nodes.get(id);
            LogValue value = resolve.apply(node.core);
            proposed.add(value);
            step(node, () -> node.core.propose(Phase.SINGLE, value));
        }
        return proposed;
    }

    // ---- observation ----------------------------------------------------------

    PaxosCore core(NodeId id) {
        return nodes.get(id).core;
    }

    MemoryStorage storage(NodeId id) {
        return nodes.get(id).storage;
    }

    boolean isUp(NodeId id) {
        return nodes.get(id).up;
    }

    /** Up nodes that believe they lead. */
    List<NodeId> leaders() {
        List<NodeId> out = new ArrayList<>();
        for (SimNode node : nodes.values()) {
            if (node.up && node.core.isLeader()) out.add(node.id);
        }
        return out;
    }

    /** What node {@code id} has executed, in seq order: slot 1 up to its lastAppliedSeq. */
    List<LogValue> executed(NodeId id) {
        MemoryStorage storage = nodes.get(id).storage;
        List<LogValue> out = new ArrayList<>();
        for (LogEntry entry : storage.logEntriesBetween(1, storage.lastAppliedSeq())) {
            out.add(entry.logValue());
        }
        return out;
    }

    /** How many times any node became leader, over the whole run. */
    long leadershipsWon() {
        return trace.stream().filter(line -> line.contains(" leads ")).count();
    }

    /** Leadership and lifecycle events, timestamped. Identical for identical seeds. */
    List<String> trace() {
        List<String> out = new ArrayList<>(trace);
        out.add("delivered=" + delivered + " dropped=" + dropped);
        return out;
    }

    long nowMillis() {
        return timeline.nowNanos() / 1_000_000L;
    }

    // ---- the driver: what Node does for real ------------------------------------

    private void apply(SimNode node, List<Action> actions) {
        for (Action action : actions) {
            switch (action) {
                case Action.Send s -> send(node.id, s.to(), s.msg());
                case Action.Broadcast b -> b.to().forEach(to -> send(node.id, to, b.msg()));
                case Action.SetTimer t -> setTimer(node, t);
                // No clients in an election test.
                case Action.ReplyToClient r -> { }
                case Action.SendClientRequestToLeader f -> { }
            }
        }
    }

    private void setTimer(SimNode node, Action.SetTimer set) {
        int life = node.incarnation;
        Scheduler.Cancellable previous = node.timers.put(set.timer().kind(),
                scheduler.schedule(set.delayMillis(), () -> {
                    if (node.up && node.incarnation == life) {
                        step(node, () -> node.core.onTimer(set.timer()));
                    }
                }));
        if (previous != null) previous.cancel();
    }

    /**
     * The dice are drawn in a fixed order - drop, then latency - so a change of drop
     * rate does not shift every later latency and turn one seed into another run.
     */
    private void send(NodeId from, NodeId to, Payload msg) {
        if (cutLinks.contains(from + ">" + to)) {
            dropped++;
            return;
        }
        if (dropRate > 0 && network.nextDouble() < dropRate) {
            dropped++;
            return;
        }
        long latency = minLatencyMillis + network.nextLong(maxLatencyMillis - minLatencyMillis + 1);
        SimNode target = nodes.get(to);
        int life = target.incarnation;
        scheduler.schedule(latency, () -> {
            // Down now, or crashed and restarted since this was sent: the bytes are gone.
            if (!target.up || target.incarnation != life || cutLinks.contains(from + ">" + to)) {
                dropped++;
                return;
            }
            delivered++;
            step(target, () -> target.core.onMessageRecieved(from, msg));
        });
    }

    private void step(SimNode node, java.util.function.Supplier<List<Action>> handler) {
        boolean wasLeader = node.core.isLeader();
        Ballot before = node.core.currentBallot();
        List<Action> actions = handler.get();
        if (!wasLeader && node.core.isLeader()) {
            record(node, "leads " + node.core.currentBallot());
        } else if (wasLeader && !node.core.isLeader()) {
            record(node, "steps down from " + before);
        }
        apply(node, actions);
    }

    private void record(SimNode node, String what) {
        trace.add(nowMillis() + "ms " + node.id + " " + what);
    }
}
