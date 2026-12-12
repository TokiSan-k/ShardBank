package io.shardbank.core.op;

/**
 * The value stored in paxos_log.txn_type (architecture 7.3). Ten values, not
 * six: the log also holds gap-filling no-ops from milestone 2 and the three
 * migration entry types from milestone 8, and the column is a text field that
 * must round trip.
 */
public enum TxnType {
    BALANCE          (1, true,  true),
    DEPOSIT_CHECKING (1, true,  false),
    WRITE_CHECK      (1, true,  false),
    TRANSACT_SAVINGS (1, true,  false),
    SEND_PAYMENT     (2, true,  false),
    AMALGAMATE       (2, true,  false),
    NOOP             (0, false, false),
    MIGRATE_IN       (1, false, false),
    MIGRATE_OUT      (1, false, false),
    FREEZE           (1, false, false);

    private final int arity;
    private final boolean clientOperation;
    private final boolean readOnly;

    TxnType(int arity, boolean clientOperation, boolean readOnly) {
        this.arity = arity;
        this.clientOperation = clientOperation;
        this.readOnly = readOnly;
    }

    public int arity()               { return arity; }
    public boolean clientOperation() { return clientOperation; }
    public boolean readOnly()        { return readOnly; }

    /**
     * True only for SEND_PAYMENT and AMALGAMATE. Invariant I9 asserts that no
     * log entry with phase 'P', 'C' or 'A' has a type for which this is false.
     */
    public boolean canRunTwoPhaseCommit() {
        return clientOperation && arity == 2;
    }
}