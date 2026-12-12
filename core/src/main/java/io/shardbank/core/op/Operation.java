package io.shardbank.core.op;

import java.util.List;

/**
 * What the client asked for, before any state has been read.
 * Stored in the paxos_log op_payload column (architecture 7.3).
 *
 * Sealed so that adding a seventh operation produces a compile error at every
 * place that is allowed to know what an operation means: resolution, lock
 * planning, routing, the payload codec, metrics, the workload generator,
 * the comma-separated-value harness, the affinity graph builder.
 * Nothing in consensus, view change or the two-phase-commit participant may
 * ever appear on that list.
 */
public sealed interface Operation
        permits Balance, DepositChecking, WriteCheck,
        TransactSavings, SendPayment, Amalgamate {

    /** The label stored in paxos_log.txn_type and used on every metric. */
    TxnType type();

    /** 1 or 2. Arity 1 can never become a cross-cluster transaction. */
    int arity();

    /**
     * Every account this operation touches, ascending, no duplicates.
     * Input to the router (architecture 13) and to the affinity hypergraph
     * builder (14.2). Note this is NOT the lock plan: BALANCE touches one
     * account and locks nothing.
     */
    List<Integer> accounts();

    /**
     * The account whose state decides the outcome. N1 for the two-account
     * operations, the only account for the rest. Its owning cluster is always
     * the coordinator (architecture 11.0), so this must survive the ascending
     * sort that accounts() applies.
     */
    int decidingAccount();

    /**
     * Accounts to lock and in what mode, ascending account id (7.5).
     * Empty for BALANCE, which takes no lock at any consistency level (12.3).
     * Also what fills the paxos_log_keys side table.
     */
    List<AccountRef> lockPlan();

    boolean readOnly();

    // ---- helpers for the two-account records -------------------------------

    static List<Integer> ascending(int a, int b) {
        if (a == b) return List.of(a);
        return a < b ? List.of(a, b) : List.of(b, a);
    }

    static List<AccountRef> exclusiveOn(int a, int b) {
        if (a == b) return List.of(new AccountRef(a, LockMode.EXCLUSIVE));
        int low = Math.min(a, b);
        int high = Math.max(a, b);
        return List.of(new AccountRef(low, LockMode.EXCLUSIVE),
                new AccountRef(high, LockMode.EXCLUSIVE));
    }
}