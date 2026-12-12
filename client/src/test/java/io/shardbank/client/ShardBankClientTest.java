package io.shardbank.client;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.config.Config;
import io.shardbank.core.op.Balance;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.Operation;
import io.shardbank.core.op.SendPayment;
import io.shardbank.core.time.ManualClock;
import io.shardbank.core.time.SystemClock;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.AccountState;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Consistency;
import io.shardbank.core.types.message.ConsistencyLevel;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.core.types.message.WrongShard;
import io.shardbank.core.types.translator.ClientMessageTranslator;
import io.shardbank.proto.ClientRequest;
import io.shardbank.proto.ClientServiceGrpc;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * ROADMAP 1.7, the client half, against six scripted nodes - c1 = n1..n3 owning 1..50,
 * c2 = n4..n6 owning 51..100 - on real loopback ports. Each fake node answers as its
 * script says: a reply, a gRPC error, or nothing at all.
 */
class ShardBankClientTest {

    private static final ClusterId C1 = new ClusterId(1);
    private static final ClusterId C2 = new ClusterId(2);
    private static final NodeId N1 = new NodeId(1);
    private static final NodeId N2 = new NodeId(2);
    private static final NodeId N3 = new NodeId(3);
    private static final NodeId N4 = new NodeId(4);
    /** Short, so the silent and give-up cases finish quickly. */
    private static final ClientOptions FAST = new ClientOptions(1_500, 200, 20, 100, 3);

    /** What one fake node does with a request. Null means: never answer. */
    @FunctionalInterface
    private interface Script {
        Object answer(NodeId node, ClientRef ref, Operation op);
    }

    private final Map<NodeId, Server> servers = new TreeMap<>();
    private final Map<NodeId, List<ClientRef>> received = new ConcurrentHashMap<>();
    /** What each request asked of its freshness, per node it reached (ROADMAP 6.3, 6.4). */
    private final Map<NodeId, List<Consistency>> levels = new ConcurrentHashMap<>();
    private final List<StreamObserver<?>> held = Collections.synchronizedList(new ArrayList<>());
    private volatile Script script = (node, ref, op) -> committed(ref, node, 1);
    private ShardBankClient client;

    /**
     * A cold JVM's first gRPC call spends over a second loading classes. Paid here, once,
     * so that FAST's short deadlines measure the client and not the class loader.
     */
    @BeforeAll static void warmUp() throws Exception {
        Server server = ServerBuilder.forPort(0).addService(new ClientServiceGrpc.ClientServiceImplBase() {
            @Override
            public void submit(ClientRequest request, StreamObserver<io.shardbank.proto.ClientReply> obs) {
                obs.onNext(ClientMessageTranslator.toProto(committed(ClientMessageTranslator.clientOf(request), N1, 1)));
                obs.onCompleted();
            }
        }).build().start();
        io.grpc.ManagedChannel ch = io.grpc.ManagedChannelBuilder.forAddress("127.0.0.1", server.getPort())
                .usePlaintext().build();
        try {
            ClientServiceGrpc.newBlockingStub(ch).submit(ClientMessageTranslator.toProto(new ClientRef(1, 1), new Balance(7)));
        } finally {
            ch.shutdownNow();
            server.shutdownNow();
        }
    }

    @AfterEach void tearDown() {
        if (client != null) client.close();
        servers.values().forEach(Server::shutdownNow);
    }

    @Test
    @DisplayName("the first request goes to the owning cluster's first node; then straight to the leader a reply named")
    void learnsTheLeaderFromReplies() {
        script = (node, ref, op) -> committed(ref, N2, 1);   // whoever answers names n2
        start();

        client.submit(new DepositChecking(7, 5));
        client.submit(new DepositChecking(7, 5));

        assertThat(received(N1)).hasSize(1);
        assertThat(received(N2)).hasSize(1);
        assertThat(client.believedLeader(C1)).contains(N2);
    }

    @Test
    @DisplayName("a refused call is retried on every node of the cluster with the SAME ClientRef")
    void retryKeepsTheTimestamp() {
        script = (node, ref, op) -> node.equals(N1) ? Status.UNAVAILABLE : committed(ref, N2, 1);
        start();

        ClientReply reply = client.submit(new DepositChecking(7, 5));

        assertThat(reply.outcome()).isEqualTo(Outcome.COMMITTED);
        ClientRef first = received(N1).getFirst();
        // Whichever of n2/n3 answered first; the other's call may be cancelled before it lands.
        assertThat(received(N2).size() + received(N3).size()).isPositive();
        assertThat(received(N2)).allMatch(first::equals);
        assertThat(received(N3)).allMatch(first::equals);
    }

    @Test
    @DisplayName("a node that never answers costs one attempt timeout, then the cluster is asked")
    void silentNodeIsGoneAround() {
        script = (node, ref, op) -> node.equals(N1) ? null : committed(ref, N3, 1);
        start();

        ClientReply reply = client.submit(new Balance(7));

        assertThat(reply.outcome()).isEqualTo(Outcome.COMMITTED);
        assertThat(received(N1)).isNotEmpty();
        assertThat(reply.leaderHint()).as("answered by the cluster, not by the silent n1").isEqualTo(N3);
    }

    @Test
    @DisplayName("WRONG_SHARD re-routes to the named cluster in one retry, and the map remembers it")
    void wrongShardReroutes() {
        // The cluster really owning 7 is c2, whatever the client's config says.
        script = (node, ref, op) -> node.value() <= 3
                ? new ClientReply(ref, Outcome.WRONG_SHARD, new Ballot(1, N1), N1, false, null,
                        new WrongShard(1L, new TreeMap<>(Map.of(7, C2))))
                : committed(ref, N4, 1);
        start();

        assertThat(client.submit(new DepositChecking(7, 5)).outcome()).isEqualTo(Outcome.COMMITTED);
        assertThat(client.submit(new DepositChecking(7, 5)).outcome()).isEqualTo(Outcome.COMMITTED);

        List<ClientRef> toC1 = new ArrayList<>(received(N1));
        toC1.addAll(received(N2));
        toC1.addAll(received(N3));
        assertThat(toC1.stream().distinct().count()).as("only the first request went to c1").isEqualTo(1);
        assertThat(received(N4).stream().distinct().count()).as("both requests reached c2").isEqualTo(2);
        assertThat(client.shardMap().owner(7)).isEqualTo(C2);
    }

    @Test
    @DisplayName("aborts and refusals are answers, returned as they are and never retried")
    void refusalsAreReturned() {
        script = (node, ref, op) -> new ClientReply(ref, Outcome.ABORTED_INSUFFICIENT_FUNDS, new Ballot(1, N1), N1, false);
        start();

        assertThat(client.submit(new DepositChecking(7, 5)).outcome()).isEqualTo(Outcome.ABORTED_INSUFFICIENT_FUNDS);
        assertThat(received(N1)).hasSize(1);
        assertThat(received(N2)).isEmpty();
    }

    @Test
    @DisplayName("an account no cluster owns is still sent, so the leader can say INVALID_ARGUMENT")
    void unknownAccountIsStillSent() {
        script = (node, ref, op) -> new ClientReply(ref, Outcome.INVALID_ARGUMENT, new Ballot(1, N1), N1, false);
        start();

        assertThat(client.submit(new DepositChecking(9_999, 5)).outcome()).isEqualTo(Outcome.INVALID_ARGUMENT);
    }

    @Test
    @DisplayName("with nobody answering, the client gives up at its deadline and says what it gave up on")
    void givesUpAtTheDeadline() {
        script = (node, ref, op) -> Status.UNAVAILABLE;
        start();

        assertThatThrownBy(() -> client.submit(new DepositChecking(7, 5)))
                .isInstanceOf(RequestFailedException.class)
                .hasMessageContaining("DEP").hasMessageContaining("no reply within");
    }

    @Test
    @DisplayName("a request the node could not read is not retried")
    void malformedIsFinal() {
        script = (node, ref, op) -> Status.INVALID_ARGUMENT;
        start();

        assertThatThrownBy(() -> client.submit(new DepositChecking(7, 5))).isInstanceOf(RequestFailedException.class);
        assertThat(received(N2)).isEmpty();
    }

    @Test
    @DisplayName("timestamps strictly increase, and a restarted client with the same id starts above them")
    void timestampsSurviveARestart() {
        ManualClock clock = new ManualClock(0, 1_000_000L);
        startServers();
        client = new ShardBankClient(config(), 9, FAST, clock);
        client.submit(new Balance(7));
        client.submit(new Balance(7));
        client.close();

        clock.advanceMillis(1);
        client = new ShardBankClient(config(), 9, FAST, clock);
        client.submit(new Balance(7));

        List<Long> ts = received(N1).stream().map(ClientRef::timestamp).toList();
        assertThat(ts).hasSize(3).isSorted().doesNotHaveDuplicates();
    }

    @Test
    @DisplayName("a reply naming an older leader does not replace a newer one")
    void olderBallotIsIgnored() {
        script = (node, ref, op) -> node.equals(N1) ? committed(ref, N2, 5) : committed(ref, N3, 3);
        start();

        client.submit(new Balance(7));                 // n1 answers: leader n2 at round 5
        assertThat(client.believedLeader(C1)).contains(N2);
        client.submit(new Balance(7));                 // n2 answers: leader n3 at round 3 - stale
        assertThat(client.believedLeader(C1)).contains(N2);
    }

    @Test
    @DisplayName("6.3: a SESSION read goes to this client's home replica - not the leader - carrying the highest seq any reply has shown it")
    void sessionReadCarriesTheToken() {
        script = (node, ref, op) -> committed(ref, N1, 1).withSeen(ClientReply.seenAt(C1, op instanceof Balance ? 20 : 12));
        start();

        client.submit(new DepositChecking(7, 5));
        assertThat(client.sessionToken(C1)).as("where the deposit executed").isEqualTo(12);
        client.submit(new Balance(7), ConsistencyLevel.SESSION);
        client.submit(new Balance(7), ConsistencyLevel.SESSION);

        // Client 1's home replica in c1 = n1..n3 is n2.
        assertThat(asked(N2)).containsExactly(Consistency.session(12), Consistency.session(20));
        assertThat(client.lastAnsweredBy()).contains(N2);
        assertThat(client.sessionToken(C1)).isEqualTo(20);
    }

    @Test
    @DisplayName("6.4: an EVENTUAL read goes to the home replica too, with no token; a write is linearizable whatever level it asks")
    void eventualAndWrites() {
        script = (node, ref, op) -> committed(ref, N1, 1);
        start();

        client.submit(new DepositChecking(7, 5), ConsistencyLevel.EVENTUAL);
        client.submit(new Balance(7), ConsistencyLevel.EVENTUAL);

        assertThat(asked(N1)).as("the write, to the leader").containsExactly(Consistency.LINEARIZABLE);
        assertThat(asked(N2)).as("the read, to the home replica").containsExactly(Consistency.EVENTUAL);
    }

    @Test
    @DisplayName("6.3: a cross-shard COMMITTED that does not say where it executed in c2 makes the next SESSION read there LINEARIZABLE - once")
    void unknownTokenIsReestablished() {
        script = (node, ref, op) -> op instanceof Balance
                ? committed(ref, node, 1).withSeen(ClientReply.seenAt(C2, 9))
                : committed(ref, N1, 1).withSeen(ClientReply.seenAt(C1, 5));   // c2's seq missing
        start();

        client.submit(new SendPayment(7, 60, 1));
        client.submit(new Balance(60), ConsistencyLevel.SESSION);
        client.submit(new Balance(60), ConsistencyLevel.SESSION);

        assertThat(asked(N4)).as("c2's first node, as a leader would be asked").containsExactly(Consistency.LINEARIZABLE);
        assertThat(asked(new NodeId(5))).as("then the home replica, with the token the leader's reply gave")
                .containsExactly(Consistency.session(9));
    }

    // ---- harness ----------------------------------------------------------------

    private List<Consistency> asked(NodeId node) {
        return levels.getOrDefault(node, List.of());
    }

    private static ClientReply committed(ClientRef ref, NodeId leader, int round) {
        return new ClientReply(ref, Outcome.COMMITTED, new Ballot(round, leader), leader, false,
                new AccountState(7, 10, 10));
    }

    private List<ClientRef> received(NodeId node) {
        return received.getOrDefault(node, List.of());
    }

    private void start() {
        startServers();
        client = new ShardBankClient(config(), 1, FAST, new SystemClock());
    }

    private void startServers() {
        for (int i = 1; i <= 6; i++) {
            NodeId id = new NodeId(i);
            received.put(id, Collections.synchronizedList(new ArrayList<>()));
            try {
                servers.put(id, ServerBuilder.forPort(0).addService(new FakeNode(id)).build().start());
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    private Config config() {
        List<Config.NodeConfig> nodes = new ArrayList<>();
        servers.forEach((id, server) -> nodes.add(new Config.NodeConfig(id, new ClusterId((id.value() - 1) / 3 + 1),
                "127.0.0.1", server.getPort(), 20_000 + id.value())));
        return new Config(
                new Config.SystemConfig(1, 2, 3, 100, 10, 10, 1),
                new Config.TimeoutConfig(250, 1000, 150, 5000, 2000, 500, 200),
                new Config.StorageConfig("memory", "./data", "NORMAL", 64, 500),
                new Config.ConsensusConfig(256, 32, 100),
                nodes,
                new Config.ShardMapConfig(1L, List.of(new Config.RangeConfig(1, 50, C1),
                        new Config.RangeConfig(51, 100, C2)), Map.of()));
    }

    private final class FakeNode extends ClientServiceGrpc.ClientServiceImplBase {
        private final NodeId id;

        FakeNode(NodeId id) {
            this.id = id;
        }

        @Override
        public void submit(ClientRequest request, StreamObserver<io.shardbank.proto.ClientReply> obs) {
            ClientRef ref = ClientMessageTranslator.clientOf(request);
            received.get(id).add(ref);
            levels.computeIfAbsent(id, n -> Collections.synchronizedList(new ArrayList<>()))
                    .add(ClientMessageTranslator.consistencyOf(request));
            Object answer = script.answer(id, ref, ClientMessageTranslator.operationOf(request));
            switch (answer) {
                case null -> held.add(obs);
                case Status status -> obs.onError(status.asRuntimeException());
                case ClientReply reply -> {
                    obs.onNext(ClientMessageTranslator.toProto(reply));
                    obs.onCompleted();
                }
                default -> throw new IllegalStateException("bad script answer " + answer);
            }
        }
    }
}
