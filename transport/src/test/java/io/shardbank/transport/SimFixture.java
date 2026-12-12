package io.shardbank.transport;

import io.shardbank.core.time.VirtualScheduler;
import io.shardbank.core.time.VirtualTimeline;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.message.Payload;

import java.util.ArrayList;
import java.util.List;

/**
 * Shared scaffolding: a timeline, a scheduler, a {@link SimNetwork}, and nodes whose
 * listeners append a readable line to {@link #received} on every delivery.
 *
 * <p>Every test builds its own timeline. {@code VirtualTimeline} binds to the first thread
 * that touches it, so tests must not be run in parallel within a class.
 */
final class SimFixture {

    static final NodeId N1 = new NodeId(1);
    static final NodeId N2 = new NodeId(2);
    static final NodeId N3 = new NodeId(3);

    final VirtualTimeline timeline = new VirtualTimeline();
    final VirtualScheduler scheduler = new VirtualScheduler(timeline);
    final SimNetwork net;
    final List<String> received = new ArrayList<>();

    SimFixture(long seed) {
        this.net = new SimNetwork(scheduler, seed);
    }

    /** A network where every hop takes exactly {@code latencyMillis}, so arrivals are exact. */
    static SimFixture fixedLatency(long seed, long latencyMillis) {
        SimFixture fixture = new SimFixture(seed);
        fixture.net.setLatencyRangeMillis(latencyMillis, latencyMillis);
        return fixture;
    }

    /** Registers a started node that records what it receives. */
    SimTransport node(NodeId id) {
        SimTransport transport = new SimTransport(id, net);
        transport.listen((from, msg) -> received.add(line(id, from, msg)));
        transport.start();
        return transport;
    }

    /** An unstarted, unregistered transport, for lifecycle tests. */
    SimTransport bareNode(NodeId id) {
        return new SimTransport(id, net);
    }

    private String line(NodeId to, NodeId from, Payload msg) {
        return to + "<-" + from + "#" + nonceOf(msg) + "@" + nowMillis() + "ms";
    }

    void advanceMillis(long millis) {
        scheduler.advanceByMillis(millis);
    }

    long nowMillis() {
        return timeline.nowNanos() / 1_000_000L;
    }

    static Payload ping(NodeId from, long nonce) {
        return new Payload.Ping(header(from), nonce, 0L);
    }

    static Payload pong(NodeId from, long nonce) {
        return new Payload.Pong(header(from), nonce, 0L);
    }

    static Payload.MetaHeader header(NodeId from) {
        return new Payload.MetaHeader(from.value(), 1, 0L);
    }

    static long nonceOf(Payload msg) {
        return switch (msg) {
            case Payload.Ping p -> p.nonce();
            case Payload.Pong p -> p.nonce();
            default -> throw new IllegalArgumentException("no nonce on " + msg);
        };
    }
}
