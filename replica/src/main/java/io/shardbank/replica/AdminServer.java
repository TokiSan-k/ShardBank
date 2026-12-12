package io.shardbank.replica;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * The control plane: plain HTTP on the node's {@code admin} port, separate from the gRPC
 * data plane on {@code port}. ARCHITECTURE section 20 gives every node both
 * ({@code port: 9001, admin: 9101}) and {@code NodeAddress} refuses to let them be equal.
 *
 * <p><b>Why a second port and not a gRPC health service.</b> A health check that shares the
 * data-plane port cannot answer when that port is saturated or its executor is wedged -
 * precisely the moment the answer matters. It also has to stay reachable when {@code chaos/}
 * has deliberately killed the node on the data plane ({@code Fail(nodeId)}, section 21), and
 * it has to be curl-able from {@code run-cluster.sh}.
 *
 * <p>Two paths, because they call for different reactions:
 * <ul>
 *   <li>{@code GET /health} - liveness. 503 means restart this process.</li>
 *   <li>{@code GET /ready} - readiness. 503 means stop sending it work.</li>
 * </ul>
 * Both return the same {@link NodeStatus} JSON body, so one curl tells you everything.
 *
 * <p>No auth and no TLS, per ARCHITECTURE section 3. It binds to the host in config, which
 * is loopback in every shipped profile, rather than to all interfaces.
 *
 * <p>The section 21 admin verbs are text {@link #route routes} added by the node: the
 * Print* reports (GET) and Fail/Recover (POST), ROADMAP 1.8. ROADMAP 5.2 adds {@code GET
 * /check} (one JSON line for a script) and, only on a node started with --crashpoints,
 * {@code /crashpoint} (POST arms, DELETE disarms, GET shows). Later: {@code /metrics} for
 * the section 18 Micrometer registry.
 */
public final class AdminServer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(AdminServer.class);

    private final String host;
    private final int port;
    private final Supplier<NodeStatus> status;

    private HttpServer server;
    private ExecutorService workers;

    /** A text endpoint: query parameters in, response body out. */
    @FunctionalInterface
    interface Handler {
        /**
         * @throws IllegalArgumentException for a bad request (400)
         * @throws Unavailable when the node cannot answer right now (503)
         */
        String handle(Map<String, String> query);
    }

    /** The node could not answer in time, or is not in a state to. Reported as 503. */
    static final class Unavailable extends RuntimeException {
        Unavailable(String message) {
            super(message);
        }
    }

    /** path -> method -> handler, in registration order. Fixed once start() has run. */
    private final Map<String, Map<String, Handler>> routes = new LinkedHashMap<>();

    public AdminServer(String host, int port, Supplier<NodeStatus> status) {
        this.host = Objects.requireNonNull(host, "host");
        this.port = port;
        this.status = Objects.requireNonNull(status, "status");
    }

    /** Adds a text endpoint. Before start(): the HTTP contexts are created there. */
    void route(String method, String path, Handler handler) {
        if (server != null) throw new IllegalStateException("route() before start()");
        if (path.equals("/health") || path.equals("/ready")) {
            throw new IllegalArgumentException(path + " is the status endpoint's");
        }
        routes.computeIfAbsent(path, p -> new LinkedHashMap<>()).put(method, Objects.requireNonNull(handler));
    }

    public void start() {
        if (server != null) throw new IllegalStateException("already started");
        try {
            server = HttpServer.create(new InetSocketAddress(host, port), 0);
        } catch (IOException e) {
            throw new UncheckedIOException("cannot bind admin port " + host + ":" + port, e);
        }
        // A small pool, not the default single dispatch thread: one slow status request must
        // not queue behind another, or the health check develops its own head-of-line block.
        workers = Executors.newFixedThreadPool(2, r -> {
            Thread t = new Thread(r, "admin-" + port);
            t.setDaemon(true);
            return t;
        });
        server.setExecutor(workers);
        server.createContext("/health", ex -> respond(ex, NodeStatus::live));
        server.createContext("/ready", ex -> respond(ex, NodeStatus::ready));
        routes.forEach((path, byMethod) -> server.createContext(path, ex -> respondText(ex, byMethod)));
        server.start();
    }

    /** The bound port. Differs from the requested one only when that was 0, as in tests. */
    public int boundPort() {
        return server == null ? port : server.getAddress().getPort();
    }

    private void respond(HttpExchange exchange, java.util.function.Predicate<NodeStatus> ok) {
        try (exchange) {
            if (!"GET".equals(exchange.getRequestMethod())) {
                send(exchange, 405, "{\"error\":\"method not allowed\"}");
                return;
            }
            NodeStatus snapshot;
            try {
                snapshot = status.get();
            } catch (RuntimeException e) {
                // The status supplier itself failed. Say so rather than 200 with a guess.
                log.warn("status unavailable", e);
                send(exchange, 503, "{\"error\":\"status unavailable\"}");
                return;
            }
            send(exchange, ok.test(snapshot) ? 200 : 503, snapshot.toJson());
        } catch (IOException e) {
            log.debug("admin request failed", e);
        }
    }

    private void respondText(HttpExchange exchange, Map<String, Handler> byMethod) {
        try (exchange) {
            Handler handler = byMethod.get(exchange.getRequestMethod());
            if (handler == null) {
                send(exchange, 405, "text/plain; charset=utf-8",
                        "use " + String.join(" or ", byMethod.keySet()) + "\n");
                return;
            }
            int code;
            String body;
            try {
                body = handler.handle(query(exchange.getRequestURI().getRawQuery()));
                code = 200;
            } catch (IllegalArgumentException e) {
                code = 400;
                body = e.getMessage() + "\n";
            } catch (Unavailable e) {
                code = 503;
                body = e.getMessage() + "\n";
            } catch (RuntimeException e) {
                log.warn("admin {} {} failed", exchange.getRequestMethod(), exchange.getRequestURI(), e);
                code = 500;
                body = e + "\n";
            }
            send(exchange, code, "text/plain; charset=utf-8", body);
        } catch (IOException e) {
            log.debug("admin request failed", e);
        }
    }

    private static Map<String, String> query(String raw) {
        Map<String, String> out = new LinkedHashMap<>();
        if (raw == null || raw.isEmpty()) return out;
        for (String pair : raw.split("&")) {
            int eq = pair.indexOf('=');
            String key = eq < 0 ? pair : pair.substring(0, eq);
            String value = eq < 0 ? "" : pair.substring(eq + 1);
            out.put(URLDecoder.decode(key, StandardCharsets.UTF_8), URLDecoder.decode(value, StandardCharsets.UTF_8));
        }
        return out;
    }

    private static void send(HttpExchange exchange, int code, String body) throws IOException {
        send(exchange, code, "application/json", body);
    }

    private static void send(HttpExchange exchange, int code, String contentType, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", contentType);
        exchange.sendResponseHeaders(code, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    @Override public void close() {
        if (server == null) return;
        server.stop(0);
        server = null;
        if (workers != null) {
            workers.shutdownNow();
            try {
                workers.awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            workers = null;
        }
    }
}
