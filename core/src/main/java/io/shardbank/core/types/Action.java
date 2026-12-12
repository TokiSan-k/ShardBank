package io.shardbank.core.types;

import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.Operation;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Payload;

import java.util.List;

public sealed interface Action {

    record Send(NodeId to, Payload msg) implements Action {}
    record AcceptClientRequest(ClientRef client, Operation op) {}
    /**
     * This node is not the leader: hand the request to the one it believes in (ROADMAP 1.7).
     * The core names the leader because only the core knows it, the same way Send names its
     * peer. {@code leader} is null when no leader is known, mid-election: the driver has
     * nowhere to send it, and the client's retry is what recovers.
     */
    record SendClientRequestToLeader(ClientRef client, Operation op, NodeId leader) implements Action {}
    /**
     * The same message to several peers, kept as ONE action rather than N Sends so the
     * transport can serialize it once (ARCHITECTURE 16, item 6). Consensus is
     * intra-cluster, so this is never the whole topology.
     */
    record Broadcast(List<NodeId> to, Payload msg) implements Action {
        public Broadcast {
            to = List.copyOf(to);
        }
    }

    /**
     * Answer a client. Addressed by client, not by node: the core does not know
     * which connection a request arrived on, and after a failover the node that
     * replies is not the one the client sent to.
     */
    record ReplyToClient(ClientReply reply) implements Action {}

    /**
     * Deliver {@code TimerFired(timer)} in {@code delayMillis}. The core never schedules
     * anything itself; the production driver maps this onto its timer thread and the
     * simulator onto its virtual-time queue, which is what lets both run the same core.
     *
     * <p>A driver may cancel any pending timer of the same kind when a new one is set -
     * the core has already forgotten it (see {@link TimerId}) - but does not have to.
     */
    record SetTimer(TimerId timer, long delayMillis) implements Action {
        public SetTimer {
            if (delayMillis < 0) {
                throw new IllegalArgumentException("negative timer delay: " + delayMillis);
            }
        }
    }
}
