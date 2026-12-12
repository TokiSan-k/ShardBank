package io.shardbank.replica;

import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.message.Payload;
import io.shardbank.transport.Transport;

import java.util.Collection;
import java.util.Objects;

/**
 * Fail(nodeId) and Recover(nodeId) from ARCHITECTURE 21: while disconnected, the node acts
 * cut off from everyone. Nothing it sends leaves, nothing sent to it arrives, and a client
 * calling it is told UNAVAILABLE.
 *
 * <p>That is all a failure means until M5 ("until now failure has meant act disconnected").
 * The process, its storage and its timers carry on, so a recovered node rejoins through
 * the ordinary paths: heartbeats, catch-up, and its own election if it campaigned while away.
 * The admin port is not on this transport, so the node can still be asked to recover.
 *
 * <p>A decorator, so PingService, Paxos and the client gateway are all cut by one switch,
 * with no check scattered through Node.
 */
final class DisconnectableTransport implements Transport {

    private final Transport inner;
    private final NodeId me;
    private volatile boolean disconnected;

    DisconnectableTransport(Transport inner, NodeId me) {
        this.inner = Objects.requireNonNull(inner, "inner");
        this.me = Objects.requireNonNull(me, "me");
    }

    void disconnect() {
        disconnected = true;
    }

    void reconnect() {
        disconnected = false;
    }

    boolean isDisconnected() {
        return disconnected;
    }

    @Override public void send(NodeId to, Payload msg) {
        if (!disconnected) inner.send(to, msg);
    }

    @Override public void send(Collection<NodeId> to, Payload msg) {
        if (!disconnected) inner.send(to, msg);
    }

    @Override public void listen(Listener listener) {
        inner.listen((from, msg) -> {
            if (!disconnected) listener.onMessage(from, msg);
        });
    }

    @Override public void listenClients(ClientListener listener) {
        inner.listenClients((client, op, consistency, call) -> {
            if (disconnected) {
                call.unavailable(me + " is failed");
            } else {
                listener.onRequest(client, op, consistency, call);
            }
        });
    }

    @Override public void start() {
        inner.start();
    }

    @Override public void close() {
        inner.close();
    }
}
