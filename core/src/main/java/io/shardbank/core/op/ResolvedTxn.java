package io.shardbank.core.op;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;

/**
 * What the cluster actually decided to do, after every state-dependent value
 * has been read and frozen into a constant. Stored in paxos_log.resolved.
 *
 * This is what a backup applies. A backup never re-runs business logic
 * (architecture 7.4). From milestone 1 onward this is what consensus carries,
 * even though milestone 1 has nothing to resolve against, because introducing
 * it later would mean rewriting the execution engine, the log schema and every
 * test that asserts on log contents (roadmap R6).
 *
 * Deltas are sorted by account id and duplicates are rejected. The sort is not
 * cosmetic: the encoded bytes must be identical on every node, and invariant
 * I10 compares rolling digests across replicas at quiet points.
 *
 * Unlike Operation, this type does throw on bad input. A client can send a
 * malformed operation and deserves a clean INVALID_ARGUMENT reply; a malformed
 * ResolvedTxn can only be our own bug.
 */
public record ResolvedTxn(TxnId txnId, TxnType type, List<AccountDelta> deltas, long feeDelta) {

    public ResolvedTxn {
        Objects.requireNonNull(txnId, "txnId");
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(deltas, "deltas");
        if (feeDelta < 0) {
            throw new IllegalArgumentException(
                    "feeDelta must not be negative, fees only ever increase (invariant I11): " + feeDelta);
        }
        List<AccountDelta> sorted = new ArrayList<>(deltas);
        sorted.sort(Comparator.comparingInt(AccountDelta::accountId));
        for (int i = 1; i < sorted.size(); i++) {
            if (sorted.get(i).accountId() == sorted.get(i - 1).accountId()) {
                throw new IllegalArgumentException(
                        "two deltas for account " + sorted.get(i).accountId());
            }
        }
        deltas = List.copyOf(sorted);
    }

    /** The gap filler from milestone 2, task 2.3. Changes nothing, logs normally. */
    public static ResolvedTxn noop(TxnId txnId) {
        return new ResolvedTxn(txnId, TxnType.NOOP, List.of(), 0L);
    }

    public boolean isNoop() { return type == TxnType.NOOP; }

    /**
     * What a reply's penaltyApplied means, defined once: the live reply at
     * execution and the cached one in client_sessions both read it here.
     * feeDelta is only ever non-zero for an overdrafting WRITE_CHECK.
     */
    public boolean chargedFee() { return feeDelta > 0; }

    /** Ascending, matches the delta order. Used to fill paxos_log_keys. */
    public List<Integer> accounts() {
        return deltas.stream().map(AccountDelta::accountId).toList();
    }
}