package io.shardbank.replica;

import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.OperationText;
import io.shardbank.core.op.ResolvedTxn;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.AccountState;
import io.shardbank.core.types.log.EntryStatus;
import io.shardbank.core.types.log.LogEntry;
import io.shardbank.core.types.log.Phase;
import io.shardbank.storage.StorageEngine;

import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;

/**
 * The text behind the Print* commands of ARCHITECTURE 21 (ROADMAP 1.8), one node's share
 * of each. The driver asks every node it cares about and lays the answers side by side;
 * a person can also curl one node directly.
 *
 * <p>Plain text, not JSON: every one of these is read by a person, and the driver only
 * prints them. Pure functions over storage, run on the node loop. The exception is
 * {@link #check}, which a script reads.
 */
final class NodeReports {

    private NodeReports() {}

    /**
     * GET /check (ROADMAP 5.2): one JSON line summing up this node's state, for
     * crash-test.ps1 to compare across replicas once the cluster has settled.
     *
     * <ul>
     *   <li>{@code sum} and {@code fees}: this node's share of I1. Summed over one node per
     *       cluster they must stay constant except where the test moved money in or out.
     *   <li>{@code digest}: every account's (id, savings, checking) plus the fee ledger,
     *       hashed. Replicas of one cluster agree on it, or they disagree about money.
     *   <li>{@code inDoubt}: executed 'P's whose outcome has not executed here
     *       ({@link StorageEngine#awaitingOutcome}). Zero everywhere once settled (I5).
     *   <li>{@code locks}: entries in this node's lock table. Only a leader holds any, and
     *       none once settled (I5).
     * </ul>
     */
    static String check(NodeId me, ClusterId cluster, String role, StorageEngine storage, int locks) {
        List<AccountState> accounts = storage.snapshotAccounts().stream()
                .sorted(Comparator.comparingInt(AccountState::accountId))
                .toList();
        long fees = storage.feesCollected();
        long sum = 0;
        MessageDigest sha = sha256();
        ByteBuffer row = ByteBuffer.allocate(Integer.BYTES + 2 * Long.BYTES);
        for (AccountState a : accounts) {
            sum += a.savings() + a.checking();
            row.clear();
            row.putInt(a.accountId()).putLong(a.savings()).putLong(a.checking());
            sha.update(row.array());
        }
        sha.update(ByteBuffer.allocate(Long.BYTES).putLong(fees).array());
        String digest = HexFormat.of().formatHex(sha.digest(), 0, 8);

        return "{\"node\":\"" + me + "\""
                + ",\"cluster\":\"" + cluster + "\""
                + ",\"role\":\"" + role + "\""
                + ",\"lastApplied\":" + storage.lastAppliedSeq()
                + ",\"accounts\":" + accounts.size()
                + ",\"sum\":" + sum
                + ",\"fees\":" + fees
                + ",\"digest\":\"" + digest + "\""
                + ",\"inDoubt\":" + storage.awaitingOutcome().size()
                + ",\"locks\":" + locks
                + "}";
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("every JVM ships SHA-256", e);
        }
    }

    /**
     * PrintDB: the accounts that differ from their seed, both columns and the sum, plus this
     * cluster's fee ledger. Unchanged accounts are left out - with 3000 per cluster they
     * would bury the ones a scenario touched.
     */
    static String db(NodeId me, ClusterId cluster, StorageEngine storage, long initialSavings, long initialChecking) {
        List<AccountState> all = storage.snapshotAccounts();
        List<AccountState> modified = all.stream()
                .filter(a -> a.savings() != initialSavings || a.checking() != initialChecking)
                .toList();
        StringBuilder out = new StringBuilder();
        out.append(me).append("  ").append(cluster)
                .append("  fees=").append(storage.feesCollected())
                .append("  lastApplied=").append(storage.lastAppliedSeq())
                .append("  modified=").append(modified.size()).append('/').append(all.size()).append('\n');
        if (!modified.isEmpty()) {
            out.append(String.format("  %8s %10s %10s %10s%n", "account", "savings", "checking", "total"));
            for (AccountState a : modified) {
                out.append(String.format("  %8d %10d %10d %10d%n",
                        a.accountId(), a.savings(), a.checking(), a.savings() + a.checking()));
            }
        }
        return out.toString();
    }

    /** PrintLog: every row this node holds, in seq order, with what it decided and for whom. */
    static String log(NodeId me, ClusterId cluster, StorageEngine storage) {
        List<LogEntry> entries = storage.logEntriesBetween(1, Long.MAX_VALUE);
        StringBuilder out = new StringBuilder();
        out.append(me).append("  ").append(cluster)
                .append("  rows=").append(entries.size())
                .append("  lastApplied=").append(storage.lastAppliedSeq()).append('\n');
        if (entries.isEmpty()) return out.toString();
        out.append(String.format("  %5s %-2s %-2s %-9s %-16s %-14s %-18s %-22s %s%n",
                "seq", "ph", "st", "ballot", "type", "txn", "client", "operation", "deltas"));
        for (LogEntry e : entries) {
            LogValue v = e.logValue();
            out.append(String.format("  %5d %-2s %-2s %-9s %-16s %-14s %-18s %-22s %s%n",
                    e.seq(),
                    e.phase().code(),
                    letter(e.status()),
                    e.ballot(),
                    v.resolved().type(),
                    v.resolved().txnId(),
                    v.client() == null ? "-" : client(v.client()),
                    v.origin() == null ? "-" : OperationText.format(v.origin()),
                    deltas(v.resolved())));
        }
        return out.toString();
    }

    /**
     * PrintStatus: what this node holds at {@code seq}, as A(ccepted) / C(ommitted) /
     * E(xecuted) / X(nothing). One letter for a single-shard slot; one per row, tagged with
     * its phase, for a cross-shard one - "P:E C:C" is a 'P' executed and its 'C' decided
     * but not yet applied.
     */
    static String status(StorageEngine storage, long seq) {
        List<String> rows = new ArrayList<>();
        for (Phase phase : Phase.values()) {
            Optional<LogEntry> row = storage.logEntry(seq, phase);
            row.ifPresent(r -> rows.add(r.phase() == Phase.SINGLE
                    ? letter(r.status())
                    : r.phase().code() + ":" + letter(r.status())));
        }
        return rows.isEmpty() ? "X" : String.join(" ", rows);
    }

    /** PrintBalance: "S=8 C=12 (20)", or "-" on a node that does not hold the account. */
    static String balance(StorageEngine storage, int account) {
        return storage.account(account)
                .map(a -> "S=" + a.savings() + " C=" + a.checking() + " (" + (a.savings() + a.checking()) + ")")
                .orElse("-");
    }

    private static String letter(EntryStatus status) {
        return switch (status) {
            case ACCEPTED  -> "A";
            case COMMITTED -> "C";
            case EXECUTED  -> "E";
        };
    }

    private static String client(ClientRef client) {
        return client.clientId() + ":" + client.timestamp();
    }

    /** "42:C+5", "42:S-3,C+5", AMALGAMATE's "42:S=0,C=0", and " fee+1" for an overdraft. */
    private static String deltas(ResolvedTxn resolved) {
        if (resolved.deltas().isEmpty() && resolved.feeDelta() == 0) return "-";
        List<String> parts = new ArrayList<>();
        for (AccountDelta d : resolved.deltas()) {
            parts.add(d.accountId() + ":" + delta(d));
        }
        String text = String.join(" ", parts);
        return resolved.feeDelta() == 0 ? text : text + " fee+" + resolved.feeDelta();
    }

    private static String delta(AccountDelta d) {
        if (d.absolute()) return "S=" + d.dSavings() + ",C=" + d.dChecking();
        List<String> parts = new ArrayList<>(2);
        if (d.dSavings() != 0) parts.add("S" + signed(d.dSavings()));
        if (d.dChecking() != 0) parts.add("C" + signed(d.dChecking()));
        return parts.isEmpty() ? "+0" : String.join(",", parts);
    }

    private static String signed(long v) {
        return v >= 0 ? "+" + v : Long.toString(v);
    }
}
