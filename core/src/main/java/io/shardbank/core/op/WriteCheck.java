package io.shardbank.core.op;

import java.util.List;

/**
 * WRITE_CHECK(N, V): charges a penalty instead of aborting when S+C is below V.
 * The penalty value is configuration, not part of the request, so it does not
 * live on this record. The boundary rule (S + C == V does NOT take the penalty)
 * belongs to the resolution table at milestone 1, task 1.4.
 */
public record WriteCheck(int n, long v) implements Operation {
    @Override public TxnType type()             { return TxnType.WRITE_CHECK; }
    @Override public int arity()                { return 1; }
    @Override public List<Integer> accounts()   { return List.of(n); }
    @Override public int decidingAccount()      { return n; }
    @Override public List<AccountRef> lockPlan(){ return List.of(new AccountRef(n, LockMode.EXCLUSIVE)); }
    @Override public boolean readOnly()         { return false; }
}