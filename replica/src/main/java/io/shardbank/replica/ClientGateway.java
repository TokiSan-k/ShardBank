package io.shardbank.replica;

import io.shardbank.core.op.ClientRef;
import io.shardbank.core.time.Clock;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Payload;
import io.shardbank.transport.Transport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Supplier;

/**
 * Who is waiting for the answer to each client request on this node (ROADMAP 1.7).
 * Loop-confined, like all node state.
 *
 * <p>The core answers a client by ClientRef, never by connection ({@link Action.ReplyToClient}).
 * This class turns that back into a connection. A request has waiters of two kinds:
 * <ul>
 *   <li>a <b>call</b>: the client's own call, open on this node;</li>
 *   <li>a <b>follower</b>: a node of this cluster that forwarded the request here, and
 *       holds the client's call itself.</li>
 * </ul>
 * <pre>
 *   client --Submit--> n2 (follower)               n2 waits: call
 *                      n2 --ForwardedRequest--> n1 n1 waits: follower n2
 *                      n1 executes, ReplyToClient  n1 --RelayedReply--> n2
 *                      n2 completes the call --> client
 * </pre>
 *
 * <p>Two rules keep this small and loop-free:
 * <ol>
 *   <li>A request that arrived forwarded is never forwarded again. If its node is not the
 *       leader any more either, it is dropped, and the client's retry finds the new one.</li>
 *   <li>A reply nobody waits for is dropped. That is the normal case after a failover: the
 *       new leader executes an entry whose client called the old one. The client times
 *       out, retries, and TxnCore answers the retry from the reply cache.</li>
 * </ol>
 * Waiters that never get a reply expire after clientRequestMs, by which time the client
 * has given up on that call anyway.
 */
final class ClientGateway {

    private static final Logger log = LoggerFactory.getLogger(ClientGateway.class);

    private final NodeId me;
    private final Transport transport;
    private final Supplier<Payload.MetaHeader> header;
    private final Clock clock;
    private final long patienceMillis;

    private static final class Waiters {
        final List<Transport.ClientCall> calls = new ArrayList<>();
        final Set<NodeId> followers = new TreeSet<>();
        long deadlineNanos;
    }

    private final Map<ClientRef, Waiters> waiting = new HashMap<>();

    ClientGateway(NodeId me, Transport transport, Supplier<Payload.MetaHeader> header, Clock clock,
                  long patienceMillis) {
        this.me = Objects.requireNonNull(me, "me");
        this.transport = Objects.requireNonNull(transport, "transport");
        this.header = Objects.requireNonNull(header, "header");
        this.clock = Objects.requireNonNull(clock, "clock");
        if (patienceMillis <= 0) throw new IllegalArgumentException("patienceMillis must be positive");
        this.patienceMillis = patienceMillis;
    }

    /** A client's call landed on this node. Register it before the core sees the request. */
    void onCall(ClientRef client, Transport.ClientCall call) {
        waitersOf(client).calls.add(call);
    }

    /** {@code from} forwarded this request here. Register it before the core sees the request. */
    void onForwarded(NodeId from, ClientRef client) {
        waitersOf(client).followers.add(from);
    }

    /**
     * The core says it is not the leader. Only a request whose call is open HERE is forwarded
     * (rule 1). With no leader to forward to, the calls are ended at once, so the client
     * retries now instead of when its deadline runs out.
     */
    void forward(Action.SendClientRequestToLeader fwd) {
        Waiters w = waiting.get(fwd.client());
        if (w == null || w.calls.isEmpty()) {
            log.debug("{}: not forwarding {} again; the client will retry", me, fwd.client());
            return;
        }
        if (fwd.leader() == null || fwd.leader().equals(me)) {
            w.calls.forEach(call -> call.unavailable(me + " is not the leader and knows no leader"));
            w.calls.clear();
            if (w.followers.isEmpty()) waiting.remove(fwd.client());
            return;
        }
        transport.send(fwd.leader(), new Payload.ForwardedRequest(header.get(), fwd.client(), fwd.op()));
    }

    /**
     * An answer for {@code reply.client()}: from this node's core, or relayed by the leader.
     * Goes to everyone waiting here, and is forgotten - a second answer for the same request
     * (a retry's cached reply) finds no waiters and is dropped (rule 2).
     */
    void deliver(ClientReply reply) {
        Waiters w = waiting.remove(reply.client());
        if (w == null) {
            log.debug("{}: no one waiting for {} here", me, reply.client());
            return;
        }
        w.calls.forEach(call -> call.reply(reply));
        for (NodeId follower : w.followers) {
            transport.send(follower, new Payload.RelayedReply(header.get(), reply));
        }
    }

    /** Ends calls past their deadline and forgets followers that never got a reply. */
    void expire() {
        Iterator<Map.Entry<ClientRef, Waiters>> it = waiting.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<ClientRef, Waiters> e = it.next();
            Waiters w = e.getValue();
            if (clock.isPast(w.deadlineNanos)) {
                w.calls.forEach(call -> call.unavailable("no reply for " + e.getKey()
                        + " within " + patienceMillis + " ms"));
                it.remove();
            } else {
                // A client that cancelled is not waiting, whatever its deadline says.
                w.calls.removeIf(call -> !call.isOpen());
                if (w.calls.isEmpty() && w.followers.isEmpty()) it.remove();
            }
        }
    }

    /** Requests with anyone still waiting. For tests and the status page. */
    int waitingCount() {
        return waiting.size();
    }

    private Waiters waitersOf(ClientRef client) {
        Waiters w = waiting.computeIfAbsent(client, c -> new Waiters());
        // Every new waiter restarts the clock: a client that retried is waiting afresh.
        w.deadlineNanos = clock.deadlineAfterMillis(patienceMillis);
        return w;
    }
}
