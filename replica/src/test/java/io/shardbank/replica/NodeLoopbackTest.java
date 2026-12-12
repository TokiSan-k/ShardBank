package io.shardbank.replica;

import io.shardbank.consensus.PaxosCore;
import io.shardbank.core.config.Config;
import io.shardbank.core.time.SystemClock;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.message.Payload;
import io.shardbank.shard.ShardMap;
import io.shardbank.storage.StorageEngine;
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
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Three real node processes-in-one-JVM on loopback: real gRPC, real sockets, real threads.
 *
 * <p>{@code PingServiceTest} pins the protocol against a recording transport; this pins the
 * WIRE. It is the only thing that proves a {@code Payload.Ping} survives
 * {@code MessageTranslator.encode} -> socket -> {@code NodeServiceImpl.deliver} -> decode ->
 * {@code NodeLoop} and comes back as a Pong. A header-stamping or oneof-mapping bug is
 * invisible to every other test in this module.
 *
 * <p>Named ...Test, not ...IT, on purpose: surefire's default includes skip {@code *IT.java}
 * (that is failsafe's convention) and this project runs no failsafe. The M0 exit criterion is
 * that {@code mvn test} passes, so a test that {@code mvn test} silently skips is worse than
 * no test at all. It costs about ten seconds.
 *
 * <p>Three and not two because {@code Topology} enforces 2f+1 with f >= 1: a two-node cluster
 * is not a legal topology, so the smallest honest test of M0's "processes that ping each
 * other" is f=1.
 */
class NodeLoopbackTest {

    private static final ClusterId C1 = new ClusterId(1);
    private static final long PING_INTERVAL_MILLIS = 100L;
    private static final Duration PATIENCE = Duration.ofSeconds(20);

    private final List<Node> nodes = new ArrayList<>();
    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(2))
            .build();

    @AfterEach void tearDown() {
        nodes.forEach(n -> {
            try {
                n.stop();
            } catch (RuntimeException e) {
                // One node failing to stop must not hide the others' failures.
            }
        });
        nodes.clear();
    }

    @Test
    @DisplayName("three nodes ping each other over real gRPC and report it on /health")
    void nodesPingEachOtherOverGrpc() {
        Config config = configFor(3);
        Topology topology = Topology.create(config);
        startAll(config, topology);

        // Every node must see a pong from BOTH peers, which means the full round trip
        // worked in both directions for all six ordered pairs.
        for (Node node : nodes) {
            int port = node.adminPort();
            await("every peer of " + node.id() + " answered", () -> {
                String body = get(port, "/health").body();
                return peerCount(body) == 2 && !body.contains("\"pongsReceived\":0");
            });
        }
    }

    @Test
    @DisplayName("three nodes elect exactly one leader over real gRPC and real timer threads")
    void nodesElectOneLeader() {
        // The simulator drives PaxosCore directly. This is the only test of the real
        // wiring: SetTimer -> timer thread -> NodeLoop -> TimerFired, PREPARE/PROMISE/
        // NEW_VIEW/HEARTBEAT through MessageTranslator, and PingService letting them past.
        Config config = configFor(3);
        startAll(config, Topology.create(config));

        await("exactly one leader", () -> leaderCount() == 1);
        String leader = leaderName();
        // Two full suspicion periods later: still one leader, still the same one.
        try {
            TimeUnit.MILLISECONDS.sleep(2_500);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
        assertThat(leaderCount()).isEqualTo(1);
        assertThat(leaderName()).isEqualTo(leader);
    }

    private long leaderCount() {
        return nodes.stream().filter(n -> get(n.adminPort(), "/health").body().contains("\"role\":\"leader\"")).count();
    }

    private String leaderName() {
        return nodes.stream().filter(n -> get(n.adminPort(), "/health").body().contains("\"role\":\"leader\""))
                .map(n -> n.id().toString()).findFirst().orElse("none");
    }

    @Test
    @DisplayName("/health reports liveness and /ready reports readiness, both 200 when up")
    void healthAndReadyAnswer() {
        Config config = configFor(3);
        startAll(config, Topology.create(config));
        int port = nodes.getFirst().adminPort();

        HttpResponse<String> health = get(port, "/health");
        assertThat(health.statusCode()).isEqualTo(200);
        assertThat(health.headers().firstValue("Content-Type")).hasValue("application/json");
        assertThat(health.body())
                .contains("\"node\":\"n1\"")
                .contains("\"cluster\":\"c1\"")
                .contains("\"live\":true")
                .contains("\"loopResponsive\":true")
                .contains("\"serving\":true")
                .contains("\"storageOpen\":true")
                .contains("\"shardMapEpoch\":1");

        assertThat(get(port, "/ready").statusCode()).isEqualTo(200);
        assertThat(get(port, "/ready").body()).contains("\"ready\":true");
    }

    @Test
    @DisplayName("the admin port answers on a node whose peers are all absent")
    void healthAnswersWithNoPeersReachable() {
        // Only n1 is started. Its pings to n2/n3 go nowhere, which must not stop it
        // reporting - a node alone in a dead cluster is exactly when you curl it.
        Config config = configFor(3);
        Topology topology = Topology.create(config);
        start(config, topology, new NodeId(1));

        int port = nodes.getFirst().adminPort();
        HttpResponse<String> health = get(port, "/health");

        assertThat(health.statusCode()).isEqualTo(200);      // live: its own loop answers
        assertThat(health.body()).contains("\"live\":true");
        await("pings were attempted", () -> !get(port, "/health").body().contains("\"pingsSent\":0"));
        assertThat(get(port, "/health").body()).contains("\"pongsReceived\":0");
    }

    @Test
    @DisplayName("a non-GET is refused rather than answered")
    void adminRefusesNonGet() {
        Config config = configFor(3);
        startAll(config, Topology.create(config));

        HttpResponse<String> response = send(HttpRequest
                .newBuilder(URI.create("http://127.0.0.1:" + nodes.getFirst().adminPort() + "/health"))
                .POST(HttpRequest.BodyPublishers.noBody())
                .timeout(Duration.ofSeconds(5))
                .build());

        assertThat(response.statusCode()).isEqualTo(405);
    }

    @Test
    @DisplayName("the admin port stops answering once the node stops")
    void adminClosesOnStop() {
        Config config = configFor(3);
        startAll(config, Topology.create(config));
        int port = nodes.getFirst().adminPort();
        assertThat(get(port, "/health").statusCode()).isEqualTo(200);

        nodes.getFirst().stop();

        await("admin port closed", () -> {
            try {
                get(port, "/health");
                return false;
            } catch (RuntimeException expected) {
                return true;
            }
        });
    }

    // ---- harness ----------------------------------------------------------

    private void startAll(Config config, Topology topology) {
        for (Config.NodeConfig nc : config.nodeConfigs()) {
            start(config, topology, nc.nodeId());
        }
    }

    private void start(Config config, Topology topology, NodeId id) {
        start(config, topology, new MemoryStorage(C1.value()), id);
    }

    private void start(Config config, Topology topology, StorageEngine storage, NodeId id) {
        PaxosCore paxos = new PaxosCore(new Payload.MetaHeader(id.value(), topology.clusterOf(id).value(), config.shardMapConfig().epoch()),
                topology, storage, SystemClock.INSTANCE, config.timeoutConfig(), new SplittableRandom(id.value()));
        ReplicaCore core = new ReplicaCore(paxos,
                new TxnCore(paxos, new Resolver(storage, config.systemConfig().penalty()), storage,
                        ShardMap.create(config, topology)));
        Node node = new Node(
                id, config, topology,
                storage,
                new GrpcTransport(id, topology, () -> config.shardMapConfig().epoch()),
                new SystemClock(),
                core,
                PING_INTERVAL_MILLIS);
        nodes.add(node);
        node.start();
    }

    private HttpResponse<String> get(int adminPort, String path) {
        return send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + adminPort + path))
                .GET()
                .timeout(Duration.ofSeconds(5))
                .build());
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

    private static int peerCount(String body) {
        Matcher m = Pattern.compile("\"peer\":\"n\\d+\"").matcher(body);
        int n = 0;
        while (m.find()) n++;
        return n;
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + PATIENCE.toNanos();
        RuntimeException last = null;
        while (System.nanoTime() < deadline) {
            try {
                if (condition.getAsBoolean()) return;
                last = null;
            } catch (RuntimeException e) {
                last = e;       // a node still binding its ports; keep trying
            }
            try {
                TimeUnit.MILLISECONDS.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
        throw new AssertionError("timed out waiting for: " + what, last);
    }

    /**
     * Ports come from the OS, not from a hardcoded range: the shipped 9001/9101 block would
     * make this test fail against a running cluster, and CI runs modules in parallel.
     * All sockets are held open together so the OS cannot hand out the same port twice.
     */
    static Config configFor(int nodeCount) {
        int[] ports = freePorts(nodeCount * 2);
        List<Config.NodeConfig> nodes = new ArrayList<>();
        for (int i = 0; i < nodeCount; i++) {
            nodes.add(new Config.NodeConfig(
                    new NodeId(i + 1), C1, "127.0.0.1", ports[i * 2], ports[i * 2 + 1]));
        }
        return new Config(
                new Config.SystemConfig(1, 1, nodeCount, 100, 10, 10, 1),
                new Config.TimeoutConfig(250, 1000, 150, 5000, 2000, 500, 200),
                new Config.StorageConfig("memory", "./data", "NORMAL", 64, 500),
                new Config.ConsensusConfig(256, 32, 100),
                List.copyOf(nodes),
                new Config.ShardMapConfig(1L, List.of(new Config.RangeConfig(1, 100, C1)), Map.of()));
    }

    private static int[] freePorts(int count) {
        List<ServerSocket> held = new ArrayList<>(count);
        try {
            int[] ports = new int[count];
            for (int i = 0; i < count; i++) {
                ServerSocket socket = new ServerSocket(0);
                socket.setReuseAddress(true);
                held.add(socket);
                ports[i] = socket.getLocalPort();
            }
            return ports;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            for (ServerSocket socket : held) {
                try {
                    socket.close();
                } catch (IOException ignored) {
                    // nothing useful to do; the bind below will fail loudly if it matters
                }
            }
        }
    }
}
