package io.shardbank.core.op;

import java.util.List;

/** BALANCE(N): return S(N) + C(N). Never aborts, never locks, never logged. */
public record Balance(int n) implements Operation {
    @Override public TxnType type()             { return TxnType.BALANCE; }
    @Override public int arity()                { return 1; }
    @Override public List<Integer> accounts()   { return List.of(n); }
    @Override public int decidingAccount()      { return n; }
    @Override public List<AccountRef> lockPlan(){ return List.of(); }
    @Override public boolean readOnly()         { return true; }
}