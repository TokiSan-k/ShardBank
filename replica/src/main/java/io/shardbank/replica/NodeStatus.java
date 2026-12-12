package io.shardbank.replica;

import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;

import java.util.List;

/**
 * An immutable point-in-time view of the node, built ON the {@link NodeLoop} thread and read
 * anywhere. This record is the boundary that keeps {@code /health} from becoming a second
 * thread inside a structure ARCHITECTURE section 6 requires to be single-threaded.
 *
 * <p>Liveness and readiness are deliberately separate, and mean different things:
 *
 * <ul>
 *   <li>{@link #live()} - the process is up and its event loop is answering. A false here
 *       should get the node restarted, because a wedged loop cannot be recovered from
 *       outside.</li>
 *   <li>{@link #ready()} - it can also do useful work: storage answers and the transport is
 *       serving. A false here should take it out of rotation without restarting it.</li>
 * </ul>
 *
 * <p>At M0 readiness has only those two inputs. {@code role}, {@code ballot} and the gap
 * between {@code lastAppliedSeq} and a commit index join it at M1/M2 - the fields are named
 * now so the scripts and dashboards that poll this do not have to be rewritten then.
 */
public record NodeStatus(NodeId nodeId,
                         ClusterId clusterId,
                         String role,
                         long uptimeMillis,
                         long wallMillis,
                         boolean loopResponsive,
                         boolean serving,
                         boolean storageOpen,
                         boolean failed,
                         long lastAppliedSeq,
                         long shardMapEpoch,
                         int grpcPort,
                         int adminPort,
                         List<PingService.PeerLiveness> peers) {

    public NodeStatus {
        peers = List.copyOf(peers);
    }

    /** Process up and the loop answering. */
    public boolean live() {
        return loopResponsive;
    }

    /** Up, and able to do work. A node told to Fail (ARCHITECTURE 21) is up but not ready. */
    public boolean ready() {
        return loopResponsive && serving && storageOpen && !failed;
    }

    /**
     * The same status, re-stamped as having come from an unresponsive loop. Used when a
     * status request times out and the last published snapshot is all we have: reporting
     * stale numbers is fine, reporting them as current is not.
     */
    public NodeStatus stale(long nowWallMillis) {
        return new NodeStatus(nodeId, clusterId, role, uptimeMillis, nowWallMillis,
                false, serving, storageOpen, failed, lastAppliedSeq, shardMapEpoch,
                grpcPort, adminPort, peers);
    }

    /** Hand-rolled so that {@code /health} costs the node process zero dependencies. */
    public String toJson() {
        StringBuilder sb = new StringBuilder(256);
        sb.append('{');
        str(sb, "node", nodeId.toString()).append(',');
        str(sb, "cluster", clusterId.toString()).append(',');
        str(sb, "role", role).append(',');
        num(sb, "uptimeMillis", uptimeMillis).append(',');
        num(sb, "wallMillis", wallMillis).append(',');
        bool(sb, "live", live()).append(',');
        bool(sb, "ready", ready()).append(',');
        bool(sb, "loopResponsive", loopResponsive).append(',');
        bool(sb, "serving", serving).append(',');
        bool(sb, "storageOpen", storageOpen).append(',');
        bool(sb, "failed", failed).append(',');
        num(sb, "lastAppliedSeq", lastAppliedSeq).append(',');
        num(sb, "shardMapEpoch", shardMapEpoch).append(',');
        num(sb, "grpcPort", grpcPort).append(',');
        num(sb, "adminPort", adminPort).append(',');
        sb.append("\"peers\":[");
        for (int i = 0; i < peers.size(); i++) {
            PingService.PeerLiveness p = peers.get(i);
            if (i > 0) sb.append(',');
            sb.append('{');
            str(sb, "peer", p.peer().toString()).append(',');
            num(sb, "pingsSent", p.pingsSent()).append(',');
            num(sb, "pongsReceived", p.pongsReceived()).append(',');
            num(sb, "unanswered", p.unanswered()).append(',');
            num(sb, "staleOrDuplicatePongs", p.staleOrDuplicatePongs()).append(',');
            num(sb, "lastRttNanos", p.lastRttNanos()).append(',');
            num(sb, "lastPongWallMillis", p.lastPongWallMillis());
            sb.append('}');
        }
        return sb.append("]}").toString();
    }

    private static StringBuilder str(StringBuilder sb, String key, String value) {
        return sb.append('"').append(key).append("\":\"").append(escape(value)).append('"');
    }

    private static StringBuilder num(StringBuilder sb, String key, long value) {
        return sb.append('"').append(key).append("\":").append(value);
    }

    private static StringBuilder bool(StringBuilder sb, String key, boolean value) {
        return sb.append('"').append(key).append("\":").append(value);
    }

    /**
     * Everything emitted here is a node id, a cluster id or a role, so this never fires
     * today. It exists because the first field somebody adds that carries a path or an
     * exception message would otherwise emit malformed JSON.
     */
    private static String escape(String s) {
        StringBuilder out = new StringBuilder(s.length() + 8);
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"'  -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default   -> {
                    if (c < 0x20) out.append(String.format("\\u%04x", (int) c));
                    else out.append(c);
                }
            }
        }
        return out.toString();
    }
}
