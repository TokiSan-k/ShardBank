package io.shardbank.transport;

import com.google.protobuf.Message;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.Operation;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Consistency;
import io.shardbank.core.types.message.Payload;
import io.shardbank.proto.NodeMessageEnvelope;

import java.util.Collection;

public interface Transport extends AutoCloseable {
    void send(NodeId to, Payload msg);          // outbound, fire-and-forget

    /**
     * One message to several peers. Same fire-and-forget contract as the single-peer
     * send, once per recipient.
     *
     * <p>Abstract rather than a defaulted loop, so that a transport which SERIALIZES has
     * to decide what to do here: a broadcast is the same bytes to every peer, and
     * protobuf messages are immutable, so encoding N of them is N-1 copies too many on
     * the caller's thread (ARCHITECTURE 16, item 6). A transport that hands the
     * {@link Payload} straight on has nothing to save and writes the loop.
     */
    void send(Collection<NodeId> to, Payload msg);
    void listen(Listener listener);

    /**
     * Requests from clients, as opposed to messages from peers (ROADMAP 1.7). Register
     * before start(), like {@link #listen}.
     *
     * <p>Defaulted to ignore it: a transport with no client-facing port has nothing to
     * listen on. The simulator's clients step the core directly.
     */
    default void listenClients(ClientListener listener) { }

    void start();
    @Override void close();

    @FunctionalInterface
    interface Listener {
        void onMessage(NodeId from, Payload msg);
    }

    @FunctionalInterface
    interface ClientListener {
        /**
         * Called on a transport thread. Answer later, from any thread, through {@code call}.
         * {@code consistency} is what the request asked of a read's freshness (ROADMAP 6.3, 6.4).
         */
        void onRequest(ClientRef client, Operation op, Consistency consistency, ClientCall call);
    }

    /**
     * One client's open call. The first completion wins and any later one is ignored,
     * because a request can be answered twice: by a cached reply to a retry, and by the
     * original executing.
     */
    interface ClientCall {
        void reply(ClientReply reply);

        /** Ends the call with no answer. The client should try again, elsewhere or later. */
        void unavailable(String why);

        /** False once completed, or once the client has cancelled or passed its deadline. */
        boolean isOpen();
    }
}
