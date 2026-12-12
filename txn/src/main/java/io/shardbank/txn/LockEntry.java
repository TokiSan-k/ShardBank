package io.shardbank.txn;

import io.shardbank.core.op.LockMode;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;

import java.util.Objects;

/**
 * Who holds one account's lock (ARCHITECTURE 7.3, the in-memory lock table).
 *
 * The type is there for PrintLocks (ROADMAP 3.6): with five operations, "account 47 is
 * locked" says nothing about why, and a DEPOSIT holding it for a few hundred microseconds
 * is a different problem from an AMALGAMATE holding it across a 2PC round trip (10.4).
 */
public record LockEntry(TxnId txnId, TxnType type, LockMode mode) {
    public LockEntry {
        Objects.requireNonNull(txnId, "txnId");
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(mode, "mode");
    }
}
