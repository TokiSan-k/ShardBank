package io.shardbank.replica;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.shardbank.client.ShardBankClient;
import io.shardbank.consensus.PaxosCore;
import io.shardbank.core.config.Config;
import io.shardbank.core.op.Balance;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.Operation;
import io.shardbank.core.op.WriteCheck;
import io.shardbank.core.time.SystemClock;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.AccountState;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.ConsistencyLevel;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.core.types.message.Payload;
import io.shardbank.core.types.translator.ClientMessageTranslator;
import io.shardbank.proto.ClientServiceGrpc;
import io.shardbank.shard.ShardMap;
import io.shardbank.storage.memory.MemoryStorage;
import io.shardbank.transport.GrpcTransport;
import io.shardbank.txn.ReplicaCore;
import io.shardbank.txn.Resolver;
import io.shardbank.txn.TxnCore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * ROADMAP 1.7 over the real wire: a client's request reaches a node through ClientService,
 * goes through Paxos, and its reply comes back on the same call - sent to the leader, or
 * to a follower that forwards it and relays the answer. Plus Fail/Recover and the Print*
 * endpoints the driver reads (1.8).
 */
class ClientPathLoopbackTest {

    private static final Duration PATIENCE = Duration.ofSeconds(20);

    private final List<Node> nodes = new ArrayList<>();
    private final List<ManagedChannel> channels = new ArrayList<>();
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    private Config config;
    private long nextTs = 1;

    @AfterEach void tearDown() {
        channels.forEach(ManagedChannel::shutdownNow);
        nodes.forEach(n -> {
            try {
                n.stop();
            } catch (RuntimeException e) {
                // One node failing to stop must not hide the others' failures.
            }
        });
    }

    @Test
    @DisplayName("a deposit sent to the leader commits; a BALANCE sent to a follower is forwarded and sees it")
    void leaderAndFollowerBothAnswer() {
        startCluster();
        Node leader = awaitLeader();
        Node follower = otherThan(leader);

        ClientReply deposit = submit(leader, new DepositChecking(42, 5));
        assertThat(deposit.outcome()).isEqualTo(Outcome.COMMITTED);
        assertThat(deposit.leaderHint()).isEqualTo(leader.id());

        ClientReply balance = submit(follower, new Balance(42));
        assertThat(balance.outcome()).isEqualTo(Outcome.COMMITTED);
        assertThat(balance.balance()).isEqualTo(new AccountState(42, 10, 15));

        // Every replica applies it, and the Print* endpoints show it.
        for (Node node : nodes) {
            await(node.id() + " applied the deposit",
                    () -> get(node, "/print/balance?account=42").equals("S=10 C=15 (25)\n"));
        }
        assertThat(get(leader, "/print/log")).contains("DEP(42, 5)").contains("42:C+5");
        assertThat(get(leader, "/print/db")).containsPattern("\\s42\\s+10\\s+15\\s+25");
    }

    @Test
    @DisplayName("a write sent to a follower is forwarded, committed, and answered through that follower")
    void writeThroughFollower() {
        startCluster();
        Node follower = otherThan(awaitLeader());

        ClientReply reply = submit(follower, new WriteCheck(42, 25));

        assertThat(reply.outcome()).isEqualTo(Outcome.COMMITTED);
        assertThat(reply.penaltyApplied()).as("S + C = 20 < 25 takes the penalty").isTrue();
    }

    @Test
    @DisplayName("a failed node refuses clients while the others carry on, and serves again once recovered")
    void failAndRecover() {
        startCluster();
        Node leader = awaitLeader();
        Node failed = otherThan(leader);

        assertThat(post(failed, "/fail")).contains("failed");
        assertThat(get(failed, "/health")).contains("\"failed\":true");
        assertThatThrownBy(() -> submit(failed, new Balance(42)))
                .isInstanceOfSatisfying(StatusRuntimeException.class,
                        e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE));
        assertThat(submit(leader, new DepositChecking(42, 1)).outcome())
                .as("two of three is still a quorum").isEqualTo(Outcome.COMMITTED);

        post(failed, "/recover");
        // It may have to learn the leader again first - or win an election itself - so
        // it is allowed a few refusals before it answers.
        await(failed.id() + " answers again", () -> {
            try {
                return submit(failed, new Balance(42)).outcome() == Outcome.COMMITTED;
            } catch (StatusRuntimeException e) {
                return false;
            }
        });
        await(failed.id() + " caught up", () -> get(failed, "/print/balance?account=42").equals("S=10 C=11 (21)\n"));
    }

    @Test
    @DisplayName("the client library rides out a failed leader: same request, answered by the next one")
    void clientLibrarySurvivesLeaderFailure() {
        startCluster();
        Node oldLeader = awaitLeader();
        try (ShardBankClient client = new ShardBankClient(config, 1)) {
            assertThat(client.submit(new DepositChecking(42, 5)).outcome()).isEqualTo(Outcome.COMMITTED);
            assertThat(client.believedLeader(oldLeader.cluster())).contains(oldLeader.id());

            post(oldLeader, "/fail");
            // The believed leader refuses; the followers have no leader for about a second,
            // then elect one; the retries reach it. One submit() call covers all of that.
            ClientReply reply = client.submit(new DepositChecking(42, 5));

            assertThat(reply.outcome()).isEqualTo(Outcome.COMMITTED);
            assertThat(reply.leaderHint()).isNotEqualTo(oldLeader.id());
            assertThat(client.submit(new Balance(42)).balance()).isEqualTo(new AccountState(42, 10, 20));
        }
    }

    @Test
    @DisplayName("6.3/6.4 over the wire: with the leader failed, followers still answer SESSION and EVENTUAL reads themselves - and the SESSION read shows the client's own deposit")
    void followersAnswerWeakReadsWithoutALeader() {
        startCluster();
        Node leader = awaitLeader();
        try (ShardBankClient client = new ShardBankClient(config, 1)) {
            assertThat(client.submit(new DepositChecking(42, 5)).outcome()).isEqualTo(Outcome.COMMITTED);
            assertThat(client.sessionToken(leader.cluster())).as("the deposit's seq").isPositive();
            for (Node node : nodes) {
                await(node.id() + " applied the deposit",
                        () -> get(node, "/print/balance?account=42").equals("S=10 C=15 (25)\n"));
            }
            post(leader, "/fail");

            ClientReply session = client.submit(new Balance(42), ConsistencyLevel.SESSION);
            NodeId sessionFrom = client.lastAnsweredBy().orElseThrow();
            ClientReply eventual = client.submit(new Balance(42), ConsistencyLevel.EVENTUAL);

            assertThat(session.balance()).isEqualTo(new AccountState(42, 10, 15));
            assertThat(sessionFrom).as("not the failed leader").isNotEqualTo(leader.id());
            assertThat(eventual.balance()).isEqualTo(new AccountState(42, 10, 15));
            assertThat(client.lastAnsweredBy()).isPresent().get().isNotEqualTo(leader.id());
        }
    }

    // ---- harness ----------------------------------------------------------------

    private void startCluster() {
        config = NodeLoopbackTest.configFor(3);
        Topology topology = Topology.create(config);
        ShardMap shardMap = ShardMap.create(config, topology);
        for (Config.NodeConfig nc : config.nodeConfigs()) {
            NodeId id = nc.nodeId();
            MemoryStorage storage = new MemoryStorage(topology.clusterOf(id).value());
            storage.seedIfEmpty(shardMap.accountsOf(topology.clusterOf(id)),
                    config.systemConfig().initialSavings(), config.systemConfig().initialChecking());
            PaxosCore paxos = new PaxosCore(
                    new Payload.MetaHeader(id.value(), topology.clusterOf(id).value(), config.shardMapConfig().epoch()),
                    topology, storage, SystemClock.INSTANCE, config.timeoutConfig(), new SplittableRandom(id.value()));
            ReplicaCore core = new ReplicaCore(paxos, new TxnCore(paxos,
                    new Resolver(storage, config.systemConfig().penalty()), storage, shardMap));
            Node node = new Node(id, config, topology, storage,
                    new GrpcTransport(id, topology, () -> config.shardMapConfig().epoch()),
                    new SystemClock(), core);
            nodes.add(node);
            node.start();
        }
    }

    private Node awaitLeader() {
        await("a leader", () -> nodes.stream().filter(this::leads).count() == 1);
        return nodes.stream().filter(this::leads).findFirst().orElseThrow();
    }

    private boolean leads(Node node) {
        return get(node, "/health").contains("\"role\":\"leader\"");
    }

    private Node otherThan(Node node) {
        return nodes.stream().filter(n -> !n.id().equals(node.id())).findFirst().orElseThrow();
    }

    /** One call, as the client library will make it: a fresh timestamp and a deadline. */
    private ClientReply submit(Node node, Operation op) {
        int port = config.nodeConfigs().stream().filter(nc -> nc.nodeId().equals(node.id()))
                .findFirst().orElseThrow().port();
        ManagedChannel ch = ManagedChannelBuilder.forAddress("127.0.0.1", port).usePlaintext().build();
        channels.add(ch);
        io.shardbank.proto.ClientReply reply = ClientServiceGrpc.newBlockingStub(ch)
                .withDeadlineAfter(5, TimeUnit.SECONDS)
                .submit(ClientMessageTranslator.toProto(new ClientRef(1, nextTs++), op));
        return ClientMessageTranslator.fromProto(reply);
    }

    private String get(Node node, String path) {
        return send(HttpRequest.newBuilder(uri(node, path)).GET().timeout(Duration.ofSeconds(5)).build());
    }

    private String post(Node node, String path) {
        return send(HttpRequest.newBuilder(uri(node, path)).POST(HttpRequest.BodyPublishers.noBody())
                .timeout(Duration.ofSeconds(5)).build());
    }

    private static URI uri(Node node, String path) {
        return URI.create("http://127.0.0.1:" + node.adminPort() + path);
    }

    private String send(HttpRequest request) {
        try {
            return http.send(request, HttpResponse.BodyHandlers.ofString()).body();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + PATIENCE.toNanos();
        RuntimeException last = null;
        while (System.nanoTime() < deadline) {
            try {
                if (condition.getAsBoolean()) return;
                last = null;
            } catch (RuntimeException e) {
                last = e;
            }
            try {
                TimeUnit.MILLISECONDS.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
        throw new AssertionError("timed out waiting for: " + what, last);
    }
}
