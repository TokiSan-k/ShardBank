package io.shardbank.transport;

import io.shardbank.core.time.Scheduler;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.message.Payload;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.NavigableMap;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * The simulated network: one per simulation run, shared by every {@link SimTransport}.
 *
 * <p>This is the whole of ARCHITECTURE section 6's "in-memory transport that drops/delays/
 * reorders/partitions per seeded RNG". A message is not serialised and does not touch a
 * socket; it becomes a task on the {@link Scheduler} due at {@code now + latency}, and the
 * scheduler's priority queue is the network.
 *
 * <p><b>Reordering is not implemented, it is emergent.</b> If message A draws 50ms and
 * message B, sent afterwards, draws 5ms, B arrives first. Nothing here sorts or shuffles.
 *
 * <p><b>Determinism.</b> The run is a pure function of the seed, which rests on three
 * things and is easy to break by accident:
 * <ul>
 *   <li>Every collection here is a {@link TreeMap}/{@link TreeSet}. Never a hash collection
 *       - iteration order would vary between JVMs and feed a different RNG draw order.</li>
 *   <li>One {@link Random}, drawn from in a fixed order per message. {@code java.util.Random}
 *       is chosen deliberately over {@code ThreadLocalRandom}: its algorithm is specified in
 *       the javadoc, so a seed replays byte-identically on someone else's machine.</li>
 *   <li>Single-threaded. {@code VirtualTimeline} already enforces this and will throw if a
 *       second thread appears.</li>
 * </ul>
 *
 * <p>Not thread-safe, and deliberately so.
 */
public final class SimNetwork {

    /**
     * A directed link. Direction matters: an asymmetric partition, where A hears B but B
     * does not hear A, is a real fault and the one most likely to break a naive election.
     */
    public record Link(NodeId from, NodeId to) implements Comparable<Link> {
        public Link {
            Objects.requireNonNull(from, "from");
            Objects.requireNonNull(to, "to");
        }

        @Override public int compareTo(Link other) {
            int byFrom = from.compareTo(other.from);
            return byFrom != 0 ? byFrom : to.compareTo(other.to);
        }
    }

    /** Counters for tests and for answering "where did my message go". */
    public record Stats(long sent, long delivered, long dropped, long duplicated, long held) { }

    private final Scheduler scheduler;
    private final Random rng;
    private final long seed;

    private final NavigableMap<NodeId, SimTransport> nodes = new TreeMap<>();
    private final NavigableSet<Link> downLinks = new TreeSet<>();
    private final NavigableSet<NodeId> paused = new TreeSet<>();
    private final NavigableMap<NodeId, Deque<Runnable>> heldByNode = new TreeMap<>();

    private long minLatencyNanos = 1_000_000L;    // 1ms
    private long maxLatencyNanos = 10_000_000L;   // 10ms
    private long selfLatencyNanos;                // loopback: next tick by default
    private double dropRate;
    private double duplicateRate;

    private long sent;
    private long delivered;
    private long dropped;
    private long duplicated;
    private long held;

    public SimNetwork(Scheduler scheduler, long seed) {
        this.scheduler = Objects.requireNonNull(scheduler, "scheduler");
        this.seed = seed;
        this.rng = new Random(seed);
    }

    /** The seed this run was built from. Print it on failure; it is the whole repro. */
    public long seed() {
        return seed;
    }

    // ---- registration -----------------------------------------------------

    void register(NodeId node, SimTransport transport) {
        if (nodes.putIfAbsent(node, transport) != null) {
            throw new IllegalStateException("node already on this network: " + node);
        }
    }

    void deregister(NodeId node) {
        nodes.remove(node);
    }

    // ---- the delivery pipeline --------------------------------------------

    /**
     * One message's whole life. Called by {@link SimTransport#send}.
     *
     * <p>The order of the dice is fixed and must stay fixed: latency is drawn after the
     * drop check, so changing the drop rate does not shift the latency stream and
     * invalidate every seed already recorded in {@code docs/bugs-found.md}.
     */
    void send(NodeId from, NodeId to, Payload msg) {
        Objects.requireNonNull(msg, "msg");
        sent++;

        if (!nodes.containsKey(to)) {
            throw new IllegalArgumentException("no such node on this network: " + to);
        }

        // A paused process is not executing, so it cannot have sent this. Closest honest
        // model given that the caller's code did in fact run: discard it.
        if (paused.contains(from)) {
            dropped++;
            return;
        }

        // Loopback. Never partitioned and never dropped - a node cannot be cut off from
        // itself - but it still goes through the queue, so a node's own message is ordered
        // against everything else in flight rather than being delivered inline.
        if (from.equals(to)) {
            schedule(selfLatencyNanos, from, to, msg);
            return;
        }

        if (downLinks.contains(new Link(from, to))) {
            dropped++;
            return;
        }
        if (dropRate > 0.0 && rng.nextDouble() < dropRate) {
            dropped++;
            return;
        }

        schedule(drawLatencyNanos(), from, to, msg);

        // The duplicate draws its own latency, so it may land before the original.
        if (duplicateRate > 0.0 && rng.nextDouble() < duplicateRate) {
            duplicated++;
            schedule(drawLatencyNanos(), from, to, msg);
        }
    }

    private void schedule(long delayNanos, NodeId from, NodeId to, Payload msg) {
        scheduler.scheduleNanos(delayNanos, () -> arrive(from, to, msg));
    }

    private void arrive(NodeId from, NodeId to, Payload msg) {
        // Paused: the bytes sit in the kernel buffer of a process that is not reading.
        // Hold them and hand them over on resume, in arrival order.
        if (paused.contains(to)) {
            heldByNode.computeIfAbsent(to, n -> new ArrayDeque<>())
                      .addLast(() -> arrive(from, to, msg));
            held++;
            return;
        }
        SimTransport target = nodes.get(to);
        if (target == null) {          // node closed while this was in flight
            dropped++;
            return;
        }
        delivered++;
        target.deliver(from, msg);
    }

    private long drawLatencyNanos() {
        long span = maxLatencyNanos - minLatencyNanos;
        return span == 0L ? minLatencyNanos : minLatencyNanos + rng.nextLong(span + 1);
    }

    // ---- fault injection --------------------------------------------------

    /** Uniform delay drawn per message. Set both equal for a fixed-latency network. */
    public SimNetwork setLatencyRangeNanos(long minNanos, long maxNanos) {
        if (minNanos < 0L) {
            throw new IllegalArgumentException("latency must be >= 0: " + minNanos);
        }
        if (maxNanos < minNanos) {
            throw new IllegalArgumentException("max latency " + maxNanos + " < min " + minNanos);
        }
        this.minLatencyNanos = minNanos;
        this.maxLatencyNanos = maxNanos;
        return this;
    }

    public SimNetwork setLatencyRangeMillis(long minMillis, long maxMillis) {
        return setLatencyRangeNanos(minMillis * 1_000_000L, maxMillis * 1_000_000L);
    }

    /** Delay applied to a node's messages to itself. Zero means "next tick", not "inline". */
    public SimNetwork setSelfLatencyNanos(long nanos) {
        if (nanos < 0L) {
            throw new IllegalArgumentException("latency must be >= 0: " + nanos);
        }
        this.selfLatencyNanos = nanos;
        return this;
    }

    /** Fraction of messages silently discarded, 0.0 to 1.0. Loopback is exempt. */
    public SimNetwork setDropRate(double rate) {
        this.dropRate = checkRate(rate, "dropRate");
        return this;
    }

    /** Fraction of sent messages that arrive twice. The protocol must tolerate it. */
    public SimNetwork setDuplicateRate(double rate) {
        this.duplicateRate = checkRate(rate, "duplicateRate");
        return this;
    }

    private static double checkRate(double rate, String name) {
        if (!(rate >= 0.0 && rate <= 1.0)) {
            throw new IllegalArgumentException(name + " must be in [0,1], was " + rate);
        }
        return rate;
    }

    /** Cuts or restores one direction. Call twice for a symmetric cut. */
    public SimNetwork setLinkUp(NodeId from, NodeId to, boolean up) {
        Link link = new Link(from, to);
        if (up) {
            downLinks.remove(link);
        } else {
            downLinks.add(link);
        }
        return this;
    }

    /** Symmetric split: nothing crosses between the two groups until {@link #heal}. */
    public SimNetwork partition(Set<NodeId> groupA, Set<NodeId> groupB) {
        for (NodeId a : new TreeSet<>(groupA)) {
            for (NodeId b : new TreeSet<>(groupB)) {
                if (a.equals(b)) {
                    throw new IllegalArgumentException("node on both sides of partition: " + a);
                }
                downLinks.add(new Link(a, b));
                downLinks.add(new Link(b, a));
            }
        }
        return this;
    }

    /** Restores every cut link. Does not resume paused nodes. */
    public SimNetwork heal() {
        downLinks.clear();
        return this;
    }

    public boolean isLinkUp(NodeId from, NodeId to) {
        return !downLinks.contains(new Link(from, to));
    }

    /**
     * Stops delivering to {@code node} and discards what it tries to send.
     *
     * <p>This is the transport half of a process pause only. The node's timers still fire,
     * because those live on the scheduler; withholding them belongs to {@code sim/}'s run
     * loop when it grows one. Per {@code VirtualClock}'s javadoc a pause is never modelled
     * as a clock jump - the clock stays correct while the process fails to run.
     */
    public SimNetwork pause(NodeId node) {
        paused.add(node);
        return this;
    }

    /** Resumes {@code node} and re-queues everything held for it, in arrival order. */
    public SimNetwork resume(NodeId node) {
        if (!paused.remove(node)) {
            return this;
        }
        Deque<Runnable> queue = heldByNode.remove(node);
        if (queue != null) {
            for (Runnable redelivery : queue) {
                scheduler.scheduleNanos(0L, redelivery);   // back through the queue, not inline
            }
        }
        return this;
    }

    public boolean isPaused(NodeId node) {
        return paused.contains(node);
    }

    // ---- diagnostics ------------------------------------------------------

    public Stats stats() {
        return new Stats(sent, delivered, dropped, duplicated, held);
    }

    /** Nodes currently on the network, in id order. */
    public Set<NodeId> nodes() {
        return nodes.navigableKeySet();
    }

    @Override public String toString() {
        return "SimNetwork[seed=" + seed + ", nodes=" + nodes.size()
                + ", down=" + downLinks.size() + ", paused=" + paused.size()
                + ", " + stats() + "]";
    }
}
