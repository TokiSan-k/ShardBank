package io.shardbank.replica;

import io.shardbank.core.time.Clock;
import io.shardbank.core.time.Scheduler;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.message.Payload;
import io.shardbank.transport.Transport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.LongSupplier;

/**
 * ROADMAP task 0.6's Ping RPC: a liveness probe that rides the ordinary message path.
 *
 * <p><b>Why this is not its own gRPC method.</b> {@code Ping}/{@code Pong} are payload cases
 * 23/24 of {@code NodeMessageEnvelope}, so a ping traverses exactly what {@code Accept} will
 * traverse at M1 - same server, same {@code MessageTranslator}, same {@code Header}, same
 * listener dispatch. The M0 exit criterion ("5 processes that ping each other") therefore
 * exercises the transport consensus will use, and it works unchanged over {@code SimTransport}.
 * A dedicated RPC would prove neither.
 *
 * <p><b>This is NOT a failure detector.</b> Consensus liveness is {@code HEARTBEAT} /
 * {@code HEARTBEAT_ACK} (ARCHITECTURE section 8), and those carry the lease promises that
 * section 12.2's read safety rests on. Nothing here may ever become an input to "is n3 alive"
 * - the numbers below are for {@code /health}, for run-cluster smoke tests and for eyeballing
 * RTT, and that is all.
 *
 * <p>Peers are this node's OWN CLUSTER only, per ARCHITECTURE section 4: nodes of c1 never
 * send to nodes of c2. Keeping the probe inside that boundary means the M0 traffic pattern
 * is the M1 traffic pattern.
 *
 * <p>All state here is confined to the {@link NodeLoop} thread, so no field is volatile.
 */
public final class PingService {

    private static final Logger log = LoggerFactory.getLogger(PingService.class);

    /** M0 smoke-test cadence. Not in config: M1 replaces this probe with HEARTBEAT. */
    public static final long DEFAULT_INTERVAL_MILLIS = 1_000L;

    private final NodeId self;
    private final int selfCluster;
    private final LongSupplier shardEpoch;
    private final Transport transport;
    private final Clock clock;
    private final NodeLoop loop;
    private final long intervalMillis;

    private final Map<NodeId, Peer> peers = new LinkedHashMap<>();   // insertion-ordered, not hashed

    private long nextNonce = 1;
    private Scheduler.Cancellable tick = Scheduler.Cancellable.NOOP;
    private boolean started;

    public PingService(NodeId self,
                       int selfCluster,
                       List<NodeId> clusterPeers,
                       LongSupplier shardEpoch,
                       Transport transport,
                       Clock clock,
                       NodeLoop loop,
                       long intervalMillis) {
        this.self = Objects.requireNonNull(self, "self");
        this.selfCluster = selfCluster;
        this.shardEpoch = Objects.requireNonNull(shardEpoch, "shardEpoch");
        this.transport = Objects.requireNonNull(transport, "transport");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.loop = Objects.requireNonNull(loop, "loop");
        this.intervalMillis = intervalMillis;
        for (NodeId peer : clusterPeers) {
            if (!peer.equals(self)) peers.put(peer, new Peer());
        }
    }

    /**
     * Sends the first round immediately, then every {@code intervalMillis}. Must be called
     * on the loop thread.
     *
     * <p>Immediately, not after one interval: a node that has just come up should produce
     * evidence of reachability now, so run-cluster does not sit silent for a second before
     * the first ping and so a failed start is visible in the log straight away.
     */
    public void start() {
        loop.assertOnLoop();
        if (started) throw new IllegalStateException("already started");
        started = true;
        tick();             // reschedules itself in its finally
    }

    public void stop() {
        tick.cancel();
        started = false;
    }

    /**
     * Handles one inbound message. Called on the loop thread only.
     *
     * @return true if this service consumed the message
     */
    public boolean onMessage(NodeId from, Payload msg) {
        loop.assertOnLoop();
        return switch (msg) {
            case Payload.Ping p -> { onPing(from, p); yield true; }
            case Payload.Pong p -> { onPong(from, p); yield true; }
            // Not ours: Node hands it on to ReplicaCore. Throwing here would stop every
            // consensus message at this line.
            default -> false;
        };
    }

    /**
     * Echoes nonce AND {@code sentAtNanos} back verbatim. We must not substitute our own
     * clock: monotonic origins are per-process (see {@link Clock#monotonicNanos()}), so the
     * sender's timestamp is only meaningful to the sender. Echoing it is what lets the
     * originator compute RTT with no pending-ping table on this side.
     *
     * <p>Idempotent by construction - a duplicated Ping just earns a second Pong, which the
     * asynchronous-network assumption in ARCHITECTURE section 3 requires of every handler.
     */
    private void onPing(NodeId from, Payload.Ping ping) {
        transport.send(from, new Payload.Pong(outboundHeader(), ping.nonce(), ping.sentAtNanos()));
    }

    private void onPong(NodeId from, Payload.Pong pong) {
        Peer peer = peers.get(from);
        if (peer == null) {
            log.debug("{}: pong from non-peer {}, ignored", self, from);
            return;
        }
        // Clearing pendingNonce is what makes this idempotent: a duplicate or a reordered
        // stale pong no longer matches, so one ping records exactly one RTT sample.
        if (peer.pendingNonce == 0 || peer.pendingNonce != pong.nonce()) {
            peer.staleOrDuplicatePongs++;
            return;
        }
        peer.pendingNonce = 0;

        long rtt = clock.monotonicNanos() - pong.sentAtNanos();
        if (rtt < 0) {
            // Crash-stop, non-Byzantine (section 3): a peer does not forge this. A negative
            // RTT means our own echo path corrupted it, so say so instead of recording it.
            log.warn("{}: negative rtt {}ns from {} - echo path is wrong, sample dropped",
                    self, rtt, from);
            return;
        }
        peer.lastRttNanos = rtt;
        peer.pongsReceived++;
        peer.lastPongWallMillis = clock.wallMillis();
    }

    private void tick() {
        try {
            for (Map.Entry<NodeId, Peer> e : peers.entrySet()) {
                NodeId to = e.getKey();
                Peer peer = e.getValue();
                if (peer.pendingNonce != 0) peer.unanswered++;   // reported, never acted on
                long nonce = nextNonce++;
                peer.pendingNonce = nonce;
                peer.pingsSent++;
                try {
                    transport.send(to, new Payload.Ping(outboundHeader(), nonce, clock.monotonicNanos()));
                } catch (RuntimeException ex) {
                    // One unreachable peer must not cost the other peers their ping.
                    log.debug("{}: ping to {} failed", self, to, ex);
                }
            }
        } finally {
            if (started) scheduleNext();     // the tick survives any failure above
        }
    }

    private void scheduleNext() {
        tick = loop.schedule(intervalMillis, this::tick);
    }

    /**
     * {@code GrpcTransport} overwrites this header in {@code MessageTranslator}; {@code
     * SimTransport} passes the payload through untouched. Stamping it correctly here is what
     * makes the two transports agree on what a peer observes.
     */
    private Payload.MetaHeader outboundHeader() {
        return new Payload.MetaHeader(self.value(), selfCluster, shardEpoch.getAsLong());
    }

    /** Immutable snapshot for {@code /health}. Build it on the loop, read it anywhere. */
    public List<PeerLiveness> snapshot() {
        loop.assertOnLoop();
        List<PeerLiveness> out = new ArrayList<>(peers.size());
        peers.forEach((id, p) -> out.add(new PeerLiveness(
                id, p.pingsSent, p.pongsReceived, p.unanswered,
                p.staleOrDuplicatePongs, p.lastRttNanos, p.lastPongWallMillis)));
        return List.copyOf(out);
    }

    public record PeerLiveness(NodeId peer,
                               long pingsSent,
                               long pongsReceived,
                               long unanswered,
                               long staleOrDuplicatePongs,
                               long lastRttNanos,
                               long lastPongWallMillis) { }

    private static final class Peer {
        long pendingNonce;              // 0 = nothing outstanding; nonces start at 1
        long pingsSent;
        long pongsReceived;
        long unanswered;
        long staleOrDuplicatePongs;
        long lastRttNanos = -1;
        long lastPongWallMillis = -1;
    }
}
