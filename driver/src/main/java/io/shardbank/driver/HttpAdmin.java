package io.shardbank.driver;

import io.shardbank.core.topology.NodeAddress;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.id.NodeId;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Objects;

/** {@link Admin} over HTTP, at each node's {@code admin} port from the config. */
final class HttpAdmin implements Admin {

    private final Topology topology;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();

    HttpAdmin(Topology topology) {
        this.topology = Objects.requireNonNull(topology, "topology");
    }

    @Override public Reply get(NodeId node, String path) {
        return send(node, path, "GET");
    }

    @Override public Reply post(NodeId node, String path) {
        return send(node, path, "POST");
    }

    private Reply send(NodeId node, String path, String method) {
        NodeAddress addr = topology.addressOf(node);
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://" + addr.host() + ":" + addr.admin() + path))
                .method(method, HttpRequest.BodyPublishers.noBody())
                .timeout(Duration.ofSeconds(5))
                .build();
        try {
            HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
            return new Reply(response.statusCode(), response.body());
        } catch (IOException e) {
            // Connection refused (the process is down) or a timeout: either way, no answer.
            return Reply.unreachable(e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Reply.unreachable("interrupted");
        }
    }
}
