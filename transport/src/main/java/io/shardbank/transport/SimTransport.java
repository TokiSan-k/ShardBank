package io.shardbank.transport;

import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.message.Payload;

import java.util.Collection;
import java.util.Objects;

/**
 * One node's {@link Transport} in a simulation run. Deliberately thin: every fault lives in
 * {@link SimNetwork}, exactly as a real node knows nothing about the switch that is dropping
 * its packets.
 *
 * <p>Lifecycle mirrors {@code GrpcTransport} so the two are interchangeable to the layer
 * above: {@code listen()} then {@code start()}, never the reverse.
 *
 * <pre>{@code
 * VirtualTimeline timeline  = new VirtualTimeline();
 * VirtualScheduler scheduler = new VirtualScheduler(timeline);
 * SimNetwork net = new SimNetwork(scheduler, seed).setLatencyRangeMillis(1, 10);
 *
 * SimTransport t1 = new SimTransport(n1, net);
 * t1.listen((from, msg) -> node1.onMessage(from, msg));
 * t1.start();
 * // ... same for n2 ...
 * scheduler.advanceByMillis(10_000);
 * }</pre>
 *
 * <p>Single-threaded by construction, so no field here is volatile and none needs to be.
 * A second thread would trip {@code VirtualTimeline}'s owner check first.
 */
public final class SimTransport implements Transport {

    private final NodeId self;
    private final SimNetwork network;

    private Listener listener;
    private boolean started;
    private boolean closed;

    public SimTransport(NodeId self, SimNetwork network) {
        this.self = Objects.requireNonNull(self, "self");
        this.network = Objects.requireNonNull(network, "network");
    }

    public NodeId nodeId() {
        return self;
    }

    /**
     * Hands the message to the network, including when {@code to} is this node: loopback
     * goes through the scheduler queue like anything else, so a node's own message can be
     * reordered against the rest of its traffic instead of being delivered inline.
     */
    @Override public void send(NodeId to, Payload msg) {
        if (!started) throw new IllegalStateException("send() before start()");
        if (closed) throw new IllegalStateException("send() after close()");
        network.send(self, to, msg);
    }

    /**
     * The plain loop. Nothing is serialized in simulation - {@link SimNetwork} carries the
     * {@link Payload} itself - so there is no per-peer encode to hoist out, and fanning out
     * here rather than in the caller keeps one scheduler entry per recipient. That is the
     * point: a simulated broadcast is N independent deliveries, each free to be delayed,
     * reordered or dropped on its own, exactly as it would be on a real network.
     */
    @Override public void send(Collection<NodeId> to, Payload msg) {
        for (NodeId peer : to) {
            send(peer, msg);
        }
    }

    @Override public void listen(Listener listener) {
        if (started) throw new IllegalStateException("listen() must be called before start()");
        this.listener = Objects.requireNonNull(listener, "listener");
    }

    @Override public void start() {
        if (listener == null) throw new IllegalStateException("no listener registered");
        if (started) throw new IllegalStateException("already started");
        network.register(self, this);
        started = true;
    }

    /**
     * Called by {@link SimNetwork} when a scheduled delivery comes due.
     *
     * <p>Exceptions are deliberately NOT caught. In production a listener that throws must
     * not take down a gRPC handler thread; in simulation a listener that throws is the bug
     * the run exists to find, and it should abort the test with the seed in hand.
     */
    void deliver(NodeId from, Payload msg) {
        listener.onMessage(from, msg);
    }

    /** Leaves the network. Messages already in flight to this node are then discarded. */
    @Override public void close() {
        if (!started || closed) {
            return;
        }
        closed = true;
        network.deregister(self);
    }

    @Override public String toString() {
        return "SimTransport[" + self + (closed ? ", closed" : started ? ", started" : ", new") + "]";
    }
}
