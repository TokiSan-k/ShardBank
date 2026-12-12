package io.shardbank.core.op;

import java.util.List;

/** DEPOSIT_CHECKING(N, V): C(N) += V. Cannot fail on funds. */
public record DepositChecking(int n, long v) implements Operation {
    @Override public TxnType type()             { return TxnType.DEPOSIT_CHECKING; }
    @Override public int arity()                { return 1; }
    @Override public List<Integer> accounts()   { return List.of(n); }
    @Override public int decidingAccount()      { return n; }
    @Override public List<AccountRef> lockPlan(){ return List.of(new AccountRef(n, LockMode.EXCLUSIVE)); }
    @Override public boolean readOnly()         { return false; }
}