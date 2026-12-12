package io.shardbank.driver;

import io.shardbank.client.RequestFailedException;
import io.shardbank.core.op.Balance;
import io.shardbank.core.op.Operation;
import io.shardbank.core.op.OperationText;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.AccountState;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.ConsistencyLevel;

import java.io.PrintStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Carries out one {@link Command} and prints what happened (ROADMAP 1.8). Operations go
 * through the client library; everything else goes to the nodes' admin ports, several
 * nodes at once, and the answers are laid side by side.
 */
final class Driver {

    private static final Pattern ROLE = Pattern.compile("\"role\":\"(\\w+)\"");
    private static final Pattern APPLIED = Pattern.compile("\"lastAppliedSeq\":(-?\\d+)");
    private static final Pattern FAILED = Pattern.compile("\"failed\":(true|false)");

    private final Topology topology;
    private final Bank bank;
    private final Admin admin;
    private final PrintStream out;
    /** What every BAL asks for until the next {@code level} command (ROADMAP 6.4). */
    private ConsistencyLevel readLevel = ConsistencyLevel.LINEARIZABLE;

    Driver(Topology topology, Bank bank, Admin admin, PrintStream out) {
        this.topology = Objects.requireNonNull(topology, "topology");
        this.bank = Objects.requireNonNull(bank, "bank");
        this.admin = Objects.requireNonNull(admin, "admin");
        this.out = Objects.requireNonNull(out, "out");
    }

    /** @return false once the command was quit */
    boolean execute(Command command) {
        switch (command) {
            case Command.Submit s -> submit(s.op());
            case Command.Level l -> {
                if (l.level() != null) readLevel = l.level();
                out.println("  BAL reads at " + readLevel + describe(readLevel));
            }
            case Command.Fail f -> out.println("  F(" + f.node() + ")  " + admin.post(f.node(), "/fail").bodyOr(""));
            case Command.Recover r -> out.println("  R(" + r.node() + ")  " + admin.post(r.node(), "/recover").bodyOr(""));
            case Command.PrintBalance b -> printBalance(b.account());
            case Command.PrintDb d -> printDb(d.cluster());
            case Command.PrintLog l -> printBlock(admin.get(l.node(), "/print/log"), l.node());
            case Command.PrintStatus s -> printStatus(s.seq());
            case Command.PrintNodes n -> printNodes();
            case Command.Help h -> out.print(Command.HELP);
            case Command.Quit q -> {
                return false;
            }
        }
        return true;
    }

    /**
     * The CSV liveNodes column: exactly {@code live} are up, every other node is failed.
     * Empty means every node. Recover and Fail are both idempotent, so this is safe to send
     * whatever state the nodes are in.
     */
    void setLiveNodes(Set<NodeId> live) {
        List<NodeId> all = allNodes();
        for (NodeId node : live) {
            if (!all.contains(node)) throw new IllegalArgumentException(node + " is not in this config's topology");
        }
        Set<NodeId> up = live.isEmpty() ? new TreeSet<>(all) : new TreeSet<>(live);
        List<Admin.Reply> replies = all.parallelStream()
                .map(node -> admin.post(node, up.contains(node) ? "/recover" : "/fail"))
                .toList();
        List<String> failed = new ArrayList<>();
        List<String> unreachable = new ArrayList<>();
        for (int i = 0; i < all.size(); i++) {
            if (!up.contains(all.get(i))) failed.add(all.get(i).toString());
            if (!replies.get(i).ok()) unreachable.add(all.get(i) + " " + replies.get(i).bodyOr(""));
        }
        out.println("  live: " + join(up) + (failed.isEmpty() ? "" : "   failed: " + String.join(" ", failed)));
        unreachable.forEach(u -> out.println("  could not set " + u));
    }

    // ---- operations -------------------------------------------------------------

    /**
     * One line per reply. A write or a LINEARIZABLE read names the leader; a weaker read names
     * the replica that answered it instead, since that is the point of it. Both show what the
     * reply has seen - the seq a write executed at, or how far the answering replica had got -
     * which is what the client's session token is made of (ROADMAP 6.3).
     */
    private void submit(Operation op) {
        String text = OperationText.format(op);
        long started = System.nanoTime();
        try {
            ClientReply reply = bank.submit(op, readLevel);
            long millis = (System.nanoTime() - started) / 1_000_000;
            String detail = reply.balance() != null ? balance(reply.balance())
                    : reply.penaltyApplied() ? "penalty applied" : "";
            String where = op instanceof Balance && readLevel != ConsistencyLevel.LINEARIZABLE
                    ? readLevel + " read by " + bank.lastAnsweredBy().map(NodeId::toString).orElse("?")
                    : "leader " + (reply.leaderHint() != null ? reply.leaderHint() : "unknown");
            out.printf("  %-20s %-27s %-18s %s%s, %d ms%n",
                    text, reply.outcome(), detail, where, seen(reply), millis);
        } catch (RequestFailedException e) {
            out.printf("  %-20s %-27s %s - it may still execute later%n", text, "NO REPLY", e.reason());
        }
    }

    private static String seen(ClientReply reply) {
        if (reply.seen().isEmpty()) return "";
        List<String> parts = new ArrayList<>();
        reply.seen().forEach((cluster, seq) -> parts.add(cluster + "@" + seq));
        return ", seen " + String.join(" ", parts);
    }

    private static String describe(ConsistencyLevel level) {
        return switch (level) {
            case LINEARIZABLE -> ": the leader answers, once it can prove nothing newer exists";
            case SESSION -> ": a replica answers, once it has your writes and everything you have read";
            case EVENTUAL -> ": a replica answers at once, maybe stale";
        };
    }

    private static String balance(AccountState row) {
        return "S=" + row.savings() + " C=" + row.checking() + " (" + (row.savings() + row.checking()) + ")";
    }

    // ---- the Print* commands ------------------------------------------------------

    /** Both balances on every node of the owning cluster: "the read is wrong" vs "the fields are wrong". */
    private void printBalance(int account) {
        ClusterId owner;
        try {
            owner = bank.ownerOf(account);
        } catch (IllegalArgumentException e) {
            out.println("  " + e.getMessage());
            return;
        }
        List<NodeId> nodes = topology.nodesIn(owner);
        List<Admin.Reply> replies = fetch(nodes, "/print/balance?account=" + account);
        List<String> parts = new ArrayList<>();
        for (int i = 0; i < nodes.size(); i++) {
            parts.add(nodes.get(i) + ": " + replies.get(i).bodyOr(""));
        }
        out.println("  account " + account + " (" + owner + ")  " + String.join(",  ", parts));
    }

    private void printDb(ClusterId cluster) {
        List<NodeId> nodes = cluster == null ? allNodes() : topology.nodesIn(cluster);
        List<Admin.Reply> replies = fetch(nodes, "/print/db");
        for (int i = 0; i < nodes.size(); i++) {
            printBlock(replies.get(i), nodes.get(i));
        }
    }

    /** Seq numbers are per cluster: c1's seq 7 and c2's seq 7 are unrelated slots. */
    private void printStatus(long seq) {
        out.println("  seq " + seq + " in each cluster's own log:");
        for (ClusterId cluster : new TreeSet<>(topology.clusters())) {
            List<NodeId> nodes = topology.nodesIn(cluster);
            List<Admin.Reply> replies = fetch(nodes, "/print/status?seq=" + seq);
            List<String> parts = new ArrayList<>();
            for (int i = 0; i < nodes.size(); i++) {
                parts.add(nodes.get(i) + "=" + (replies.get(i).ok() ? replies.get(i).body().strip() : "?"));
            }
            out.println("    " + cluster + ": " + String.join("  ", parts));
        }
    }

    private void printNodes() {
        List<NodeId> nodes = allNodes();
        List<Admin.Reply> replies = fetch(nodes, "/health");
        for (int i = 0; i < nodes.size(); i++) {
            NodeId node = nodes.get(i);
            Admin.Reply r = replies.get(i);
            if (r.status() < 0) {
                out.printf("  %-4s %-3s unreachable%n", node, topology.clusterOf(node));
                continue;
            }
            out.printf("  %-4s %-3s %-9s lastApplied=%-6s %s%n", node, topology.clusterOf(node),
                    field(ROLE, r.body()), field(APPLIED, r.body()),
                    "true".equals(field(FAILED, r.body())) ? "FAILED" : "");
        }
    }

    private void printBlock(Admin.Reply reply, NodeId node) {
        if (!reply.ok()) {
            out.println("  " + node + "  " + reply.bodyOr(""));
            return;
        }
        reply.body().lines().forEach(line -> out.println("  " + line));
    }

    // ---- helpers --------------------------------------------------------------------

    /** One request per node, all at once; the answers in node order. */
    private List<Admin.Reply> fetch(List<NodeId> nodes, String path) {
        return nodes.parallelStream().map(node -> admin.get(node, path)).toList();
    }

    private List<NodeId> allNodes() {
        List<NodeId> all = new ArrayList<>();
        for (ClusterId cluster : new TreeSet<>(topology.clusters())) {
            all.addAll(topology.nodesIn(cluster));
        }
        return all;
    }

    private static String field(Pattern pattern, String json) {
        Matcher m = pattern.matcher(json);
        return m.find() ? m.group(1) : "?";
    }

    private static String join(Set<NodeId> nodes) {
        return String.join(" ", nodes.stream().map(NodeId::toString).toList());
    }
}
