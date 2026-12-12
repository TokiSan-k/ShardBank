package io.shardbank.replica;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.shardbank.consensus.PaxosCore;
import io.shardbank.core.config.Config;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.Operation;
import io.shardbank.core.time.SystemClock;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.message.ClientReply;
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

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * ROADMAP 5.2 over the real wire: the /crashpoint and /check endpoints crash-test.ps1
 * drives. The halt is a counter here - a real one would take the test JVM with it - so
 * the "halted" node carries on, and what is checked is that the point fired, where, and
 * only on a node started with crash points on.
 */
class CrashPointLoopbackTest {

    private static final Duration PATIENCE = Duration.ofSeconds(20);

    private final List<Node> nodes = new ArrayList<>();
    private final Map<NodeId, AtomicInteger> halts = new HashMap<>();
    private final ByteArrayOutputStream err = new ByteArrayOutputStream();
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
    @DisplayName("armed over HTTP, a point fires on the leader's next matching send and is then spent")
    void armedPointFires() {
        startCluster(true);
        Node leader = awaitLeader();

        assertThat(post(leader, "/crashpoint?name=before-send:Commit:N")).isEqualTo(leader.id() + " armed before-send:Commit:N (1 to go)\n");
        assertThat(get(leader, "/crashpoint")).contains("before-send:Commit:N (1 to go)");

        // The counter stands in for the halt, so the deposit still goes through.
        assertThat(submit(leader, new DepositChecking(42, 5)).outcome()).isEqualTo(Outcome.COMMITTED);

        assertThat(halts.get(leader.id())).hasValue(1);
        assertThat(err.toString(StandardCharsets.UTF_8)).contains("CRASHPOINT before-send:Commit:N " + leader.id());
        assertThat(get(leader, "/crashpoint")).contains("none armed");
        nodes.stream().filter(n -> !n.id().equals(leader.id()))
                .forEach(n -> assertThat(halts.get(n.id())).as(n.id() + " was not armed").hasValue(0));
    }

    @Test
    @DisplayName("a typo is a 400, DELETE disarms, and a node started without --crashpoints has no such endpoint")
    void armingIsGuarded() {
        startCluster(false);
        Node withPoints = nodes.get(0);
        Node without = nodes.get(2);

        HttpResponse<String> typo = send(request(withPoints, "/crashpoint?name=before-send:TpcComit")
                .POST(HttpRequest.BodyPublishers.noBody()).build());
        assertThat(typo.statusCode()).isEqualTo(400);
        assertThat(typo.body()).contains("unknown payload type TpcComit");

        post(withPoints, "/crashpoint?name=before-reply&nth=3");
        assertThat(get(withPoints, "/crashpoint")).contains("before-reply (3 to go)");
        send(request(withPoints, "/crashpoint").DELETE().build());
        assertThat(get(withPoints, "/crashpoint")).contains("none armed");

        HttpResponse<String> absent = send(request(without, "/crashpoint?name=before-reply")
                .POST(HttpRequest.BodyPublishers.noBody()).build());
        assertThat(absent.statusCode()).isEqualTo(404);
    }

    @Test
    @DisplayName("/check: once settled, every replica reports the same sum, fees and digest, and no locks or doubt")
    void checkAgreesAcrossReplicas() {
        startCluster(true);
        Node leader = awaitLeader();
        assertThat(submit(leader, new DepositChecking(42, 5)).outcome()).isEqualTo(Outcome.COMMITTED);

        await("every replica applied the deposit", () -> nodes.stream()
                .allMatch(n -> get(n, "/check").contains("\"sum\":2005,")));
        String digest = field(get(leader, "/check"), "digest");
        for (Node n : nodes) {
            String check = get(n, "/check");
            assertThat(field(check, "digest")).as(n.id() + "'s digest").isEqualTo(digest);
            assertThat(check).contains("\"fees\":0,").contains("\"inDoubt\":0,").contains("\"locks\":0}");
        }
        assertThat(get(leader, "/check")).contains("\"role\":\"leader\"");
    }

    // ---- harness ----------------------------------------------------------------

    /** Crash points on n1 and n2, and on n3 too if {@code all} - any of them may end up leading. */
    private void startCluster(boolean all) {
        config = NodeLoopbackTest.configFor(3);
        Topology topology = Topology.create(config);
        ShardMap shardMap = ShardMap.create(config, topology);
        PrintStream errStream = new PrintStream(err, true, StandardCharsets.UTF_8);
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
            AtomicInteger count = new AtomicInteger();
            halts.put(id, count);
            CrashPoints points = id.value() == 3 && !all
                    ? CrashPoints.disabled()
                    : CrashPoints.forTest(id, count::incrementAndGet, errStream);
            Node node = new Node(id, config, topology, storage,
                    new GrpcTransport(id, topology, () -> config.shardMapConfig().epoch()),
                    new SystemClock(), core, points);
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

    private static String field(String json, String name) {
        return json.replaceAll("(?s).*\"" + name + "\":\"([^\"]*)\".*", "$1");
    }

    private String get(Node node, String path) {
        return send(request(node, path).GET().build()).body();
    }

    private String post(Node node, String path) {
        return send(request(node, path).POST(HttpRequest.BodyPublishers.noBody()).build()).body();
    }

    private static HttpRequest.Builder request(Node node, String path) {
        return HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + node.adminPort() + path))
                .timeout(Duration.ofSeconds(10));
    }

    private HttpResponse<String> send(HttpRequest request) {
        try {
            return http.send(request, HttpResponse.BodyHandlers.ofString());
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
