package io.shardbank.replica;

import io.shardbank.consensus.PaxosCore;
import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.config.Config;
import io.shardbank.core.op.Balance;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.Operation;
import io.shardbank.core.time.SystemClock;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Consistency;
import io.shardbank.core.types.message.Payload;
import io.shardbank.shard.ShardMap;
import io.shardbank.storage.memory.MemoryStorage;
import io.shardbank.transport.Transport;
import io.shardbank.txn.ReplicaCore;
import io.shardbank.txn.Resolver;
import io.shardbank.txn.TxnCore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * PaxosCore.start() must come before any other event, and Node opens its transport before its
 * loop gets to that. Whatever arrives in between is dropped. Before this rule, a node restarted
 * after kill -9 could answer a PREPARE in that gap, before start() had set the restart promise
 * (ROADMAP 6.1) - a vote inside a promise the node may have made just before it died. PaxosCore
 * now sets that promise at construction as well (PaxosCoreLeaseTest.restartPromiseNeedsNoStart),
 * so a PREPARE would not show this; a heartbeat does, because a core that saw it acks it.
 *
 * <p>The transport here delivers its messages from inside start(), the earliest moment a real
 * one could. Node is serving by then, so only the start order decides what happens to them.
 */
class NodeStartOrderTest {

    private static final NodeId N1 = new NodeId(1);
    private static final NodeId N2 = new NodeId(2);
    private static final Ballot B = new Ballot(1, N2);

    private final Config config = NodeLoopbackTest.configFor(3);
    private final Topology topology = Topology.create(config);
    private final EarlyTransport transport = new EarlyTransport();
    private Node node;

    @AfterEach void tearDown() {
        if (node != null) node.stop();
    }

    @Test
    @DisplayName("a peer's message that arrives before the core has started is dropped, not handed to the core")
    void earlyMessageIsDropped() {
        transport.onStart(t -> t.listener.onMessage(N2, heartbeat(111)));
        start();

        transport.listener.onMessage(N2, heartbeat(222));
        // The loop runs in order, so by the time this ack goes out the early heartbeat is behind it.
        transport.await(ackTo(222));
        assertThat(transport.sent()).noneMatch(ackTo(111));
    }

    @Test
    @DisplayName("a client request that arrives before the core has started is turned away, not handed to the core")
    void earlyClientIsTurnedAway() {
        RecordingCall early = new RecordingCall();
        RecordingCall later = new RecordingCall();
        Operation read = new Balance(1);
        // EVENTUAL: any node answers it at once, from its own state, so a core that saw it replies.
        transport.onStart(t -> t.clients.onRequest(new ClientRef(7, 1), read, Consistency.EVENTUAL, early));
        start();

        transport.clients.onRequest(new ClientRef(7, 2), read, Consistency.EVENTUAL, later);
        assertThat(later.reply.orTimeout(5, TimeUnit.SECONDS).join().balance()).isNotNull();
        assertThat(early.unavailable).isCompletedWithValueMatching(why -> why.contains("starting"));
        assertThat(early.reply).isNotDone();
    }

    // ---- harness ----------------------------------------------------------

    private void start() {
        MemoryStorage storage = new MemoryStorage(1);
        storage.seedIfEmpty(1, 100, 10, 10);
        PaxosCore paxos = new PaxosCore(new Payload.MetaHeader(N1.value(), 1, config.shardMapConfig().epoch()),
                topology, storage, SystemClock.INSTANCE, config.timeoutConfig(), new SplittableRandom(1));
        ReplicaCore core = new ReplicaCore(paxos,
                new TxnCore(paxos, new Resolver(storage, config.systemConfig().penalty()), storage,
                        ShardMap.create(config, topology)));
        node = new Node(N1, config, topology, storage, transport, SystemClock.INSTANCE, core, 60_000L);
        node.start();
    }

    private static Payload.Heartbeat heartbeat(long sentAt) {
        return new Payload.Heartbeat(new Payload.MetaHeader(N2.value(), 1, 1L), B, 0L, sentAt);
    }

    private static Predicate<Sent> ackTo(long sentAt) {
        return s -> s.to().equals(N2)
                && s.msg() instanceof Payload.HeartbeatAck ack
                && ack.echoedSentAtNanos() == sentAt;
    }

    private record Sent(NodeId to, Payload msg) {}

    /** Records what the node sends; runs {@code onStart} inside start(), as an arrival would. */
    private static final class EarlyTransport implements Transport {
        private final List<Sent> sent = new ArrayList<>();
        private Consumer<EarlyTransport> onStart = t -> { };
        Listener listener;
        ClientListener clients;

        void onStart(Consumer<EarlyTransport> action) {
            onStart = action;
        }

        synchronized List<Sent> sent() {
            return List.copyOf(sent);
        }

        synchronized void await(Predicate<Sent> wanted) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (sent.stream().noneMatch(wanted)) {
                long leftMillis = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
                if (leftMillis <= 0) throw new AssertionError("never sent; saw " + sent);
                try {
                    wait(leftMillis);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            }
        }

        @Override public synchronized void send(NodeId to, Payload msg) {
            sent.add(new Sent(to, msg));
            notifyAll();
        }

        @Override public synchronized void send(Collection<NodeId> to, Payload msg) {
            for (NodeId peer : to) send(peer, msg);
        }

        @Override public void listen(Listener l) { listener = l; }
        @Override public void listenClients(ClientListener l) { clients = l; }
        @Override public void start() { onStart.accept(this); }
        @Override public void close() { }
    }

    private static final class RecordingCall implements Transport.ClientCall {
        final CompletableFuture<ClientReply> reply = new CompletableFuture<>();
        final CompletableFuture<String> unavailable = new CompletableFuture<>();

        @Override public void reply(ClientReply r) { reply.complete(r); }
        @Override public void unavailable(String why) { unavailable.complete(why); }
        @Override public boolean isOpen() { return !reply.isDone() && !unavailable.isDone(); }
    }
}
