package io.shardbank.core.op;

import java.util.List;

/**
 * TRANSACT_SAVINGS(N, V): S(N) += V, where V may be NEGATIVE (architecture 7.2), and
 * ABORTED_INSUFFICIENT_FUNDS if that would leave S(N) below zero (Resolver). V must not
 * be zero. The record exists from day one so every exhaustive switch is already complete.
 * A leader refuses it with INVALID_ARGUMENT unless system.enableTransactSavings is true
 * (TxnCore.isValid, ROADMAP 7.2).
 */
public record TransactSavings(int n, long v) implements Operation {
    @Override public TxnType type()             { return TxnType.TRANSACT_SAVINGS; }
    @Override public int arity()                { return 1; }
    @Override public List<Integer> accounts()   { return List.of(n); }
    @Override public int decidingAccount()      { return n; }
    @Override public List<AccountRef> lockPlan(){ return List.of(new AccountRef(n, LockMode.EXCLUSIVE)); }
    @Override public boolean readOnly()         { return false; }
}