package io.shardbank.transport;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.Operation;
import io.shardbank.core.topology.NodeAddress;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Consistency;
import io.shardbank.core.types.message.Payload;
import io.shardbank.core.types.translator.ClientMessageTranslator;
import io.shardbank.proto.ClientRequest;
import io.shardbank.proto.ClientServiceGrpc;
import io.shardbank.proto.DeliveryAck;
import io.shardbank.proto.NodeMessageEnvelope;
import io.shardbank.proto.NodeServiceGrpc;
import io.shardbank.transport.types.Peer;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collection;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;

public class GrpcTransport implements Transport{

    private final NodeId selfNodeId;
    private final Topology topology;
    private final MessageTranslator translator;
    private Map<NodeId, Peer> peers = new ConcurrentHashMap<>();

    private Server server;
    private Listener listener;
    private ClientListener clientListener;
    private volatile ExecutorService sender;
    private volatile boolean closed;
    private static final StreamObserver<DeliveryAck> IGNORE = new StreamObserver<>() {
        @Override public void onNext(DeliveryAck ack) { }
        @Override public void onError(Throwable t)   { /* peer down: count it, drop it */ }
        @Override public void onCompleted()          { }
    };

    public GrpcTransport(NodeId nodeId, Topology _topology, LongSupplier shardEpoch){
        selfNodeId = nodeId;
        topology = _topology;
        translator = new MessageTranslator(selfNodeId, topology.clusterOf(nodeId), shardEpoch);
    }

    private Peer peerFor(NodeId to){
        return peers.computeIfAbsent(to, id -> {
            NodeAddress addr = topology.addressOf(id);
            ManagedChannel ch = ManagedChannelBuilder
                    .forAddress(addr.host(), addr.port()).usePlaintext().build();
            return new Peer(ch, NodeServiceGrpc.newStub(ch));
        });
    }

    // No self send shortcut - if node is this then need shortcut.

    /**
     * Fire-and-forget, and genuinely so: the caller never waits on the network.
     *
     * <p>The encode happens HERE, on the caller's thread, because {@link MessageTranslator}
     * is not thread-safe and because the shard epoch stamped on the envelope should be the
     * one current when the core decided to send, not whenever the socket got around to it.
     * Only the RPC is handed off.
     *
     * <p>The hand-off is not an optimisation. {@code peerFor} builds a {@link ManagedChannel}
     * on first use, and the first RPC on a cold JVM pays gRPC's class loading - measured at
     * over a second. The caller is {@code replica}'s single event loop, which at M1 is the
     * thread running Paxos; blocking it there would turn a peer's first message into a
     * node-wide stall. One sender thread, not a pool, so messages still leave in the order
     * the core emitted them.
     */
    @Override
    public void send(NodeId to, Payload msg) {
        // A closed transport DROPS, it does not throw: a node shutting down still has
        // messages in flight toward it, and "the network ate it" is the honest description
        // of what happens to them. Only never-having-started is a programming error.
        if (closed) return;
        ExecutorService out = requireStarted();
        dispatch(out, to, translator.encode(msg));
    }

    /**
     * The broadcast form: ONE encode, N hand-offs.
     *
     * <p>A broadcast is the same envelope to every peer - same header, same payload - and
     * protobuf messages are immutable, so the single {@link MessageTranslator} call here
     * replaces the N that the per-peer loop would make. That matters because of WHERE the
     * encode happens: on the caller's thread, which at M1 is the event loop running Paxos.
     * The saving is the serialization work, not the RPCs, which were already asynchronous.
     *
     * <p>Order is preserved for the same reason the single send preserves it - one sender
     * thread, hand-offs queued in iteration order.
     */
    @Override
    public void send(Collection<NodeId> to, Payload msg) {
        if (closed) return;
        ExecutorService out = requireStarted();
        if (to.isEmpty()) return;               // nothing to encode for
        NodeMessageEnvelope envelope = translator.encode(msg);
        for (NodeId peer : to) {
            dispatch(out, peer, envelope);
        }
    }

    private ExecutorService requireStarted() {
        ExecutorService out = sender;
        if (out == null) throw new IllegalStateException("send() before start()");
        return out;
    }

    /** Hands one already-encoded envelope to the sender thread. Never throws. */
    private void dispatch(ExecutorService out, NodeId to, NodeMessageEnvelope envelope) {
        try {
            out.execute(() -> {
                try {
                    if (closed) return;         // do not build a channel we will never close
                    peerFor(to).stub().deliver(envelope, IGNORE);
                } catch (RuntimeException e) {
                    // Peer unreachable or channel shutting down. Asynchronous network
                    // (section 3): a dropped message is a normal event, not an error.
                }
            });
        } catch (RejectedExecutionException closing) {
            // close() won the race. Same as a drop.
        }
    }

    @Override public void listen(Listener listener) {
        if (server != null) throw new IllegalStateException("listen() before start()");
        this.listener = listener;
    }

    @Override public void listenClients(ClientListener listener) {
        if (server != null) throw new IllegalStateException("listenClients() before start()");
        this.clientListener = listener;
    }

    @Override public void start() {
        if (listener == null) throw new IllegalStateException("no listener registered");
        sender = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "grpc-send-" + selfNodeId.value());
            t.setDaemon(true);
            return t;
        });
        try {
            // One port for both: peers and clients find a node at the same address
            // (ARCHITECTURE 20 gives each node a data port and an admin port, nothing else).
            server = ServerBuilder.forPort(topology.addressOf(selfNodeId).port())
                    .addService(new NodeServiceImpl())
                    .addService(new ClientServiceImpl())
                    .build()
                    .start();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private final class NodeServiceImpl extends NodeServiceGrpc.NodeServiceImplBase {
        @Override
        public void deliver(NodeMessageEnvelope envelope, StreamObserver<DeliveryAck> obs) {
            obs.onNext(DeliveryAck.getDefaultInstance());
            obs.onCompleted();

            NodeId from = new NodeId(envelope.getHeader().getSenderNodeId());
            topology.clusterOf(from);                  // throws if not a known node
            listener.onMessage(from, translator.decode(envelope));
        }
    }

    /**
     * ROADMAP 1.7. Decodes on the gRPC thread and hands over at once: the node answers
     * through the call, from its own loop, when the request has executed - which may be
     * long after this method has returned.
     */
    private final class ClientServiceImpl extends ClientServiceGrpc.ClientServiceImplBase {
        @Override
        public void submit(ClientRequest request, StreamObserver<io.shardbank.proto.ClientReply> obs) {
            ClientRef client;
            Operation op;
            Consistency consistency;
            try {
                client = ClientMessageTranslator.clientOf(request);
                op = ClientMessageTranslator.operationOf(request);
                consistency = ClientMessageTranslator.consistencyOf(request);
            } catch (IllegalArgumentException e) {
                obs.onError(Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
                return;
            }
            ClientListener target = clientListener;
            if (target == null) {
                obs.onError(Status.UNAVAILABLE.withDescription(selfNodeId + " takes no client requests")
                        .asRuntimeException());
                return;
            }
            target.onRequest(client, op, consistency, new GrpcClientCall((ServerCallStreamObserver<io.shardbank.proto.ClientReply>) obs));
        }
    }

    /**
     * The open call behind a {@link ClientCall}. Completing it twice would be a gRPC error,
     * and a request can legitimately be answered twice, so the first completion wins. A
     * completion racing the client's own cancel is swallowed: nobody is listening any more.
     */
    private static final class GrpcClientCall implements ClientCall {
        private final ServerCallStreamObserver<io.shardbank.proto.ClientReply> obs;
        private final AtomicBoolean done = new AtomicBoolean();

        GrpcClientCall(ServerCallStreamObserver<io.shardbank.proto.ClientReply> obs) {
            this.obs = obs;
        }

        @Override public void reply(ClientReply reply) {
            if (!done.compareAndSet(false, true)) return;
            try {
                obs.onNext(ClientMessageTranslator.toProto(reply));
                obs.onCompleted();
            } catch (RuntimeException cancelled) {
                // The client gave up between isOpen() and here.
            }
        }

        @Override public void unavailable(String why) {
            if (!done.compareAndSet(false, true)) return;
            try {
                obs.onError(Status.UNAVAILABLE.withDescription(why).asRuntimeException());
            } catch (RuntimeException cancelled) {
                // As above.
            }
        }

        @Override public boolean isOpen() {
            return !done.get() && !obs.isCancelled();
        }
    }

    @Override public void close() {
        // Sender first: no new RPCs may start against a channel that is shutting down.
        closed = true;
        ExecutorService out = sender;
        sender = null;
        if (out != null) out.shutdownNow();
        if (server != null) server.shutdown();
        peers.values().forEach(p -> p.channel().shutdown());   // all shutdowns first...
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            if (server != null) server.awaitTermination(5, TimeUnit.SECONDS);
            for (Peer p : peers.values()) {
                long left = deadline - System.nanoTime();
                if (left <= 0 || !p.channel().awaitTermination(left, TimeUnit.NANOSECONDS))
                    p.channel().shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();                 // don't swallow it
        }
        peers.clear();
    }
}
