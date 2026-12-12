package io.shardbank.core.op;

import java.util.List;

/**
 * AMALGAMATE(N1, N2): moves M = S(N1) + C(N1) into C(N2) and zeroes N1.
 * M is not an argument. It is read from state under the exclusive lock on N1
 * and frozen into constants before replication (architecture 11.5). That is
 * the whole reason ResolvedTxn exists.
 */
public record Amalgamate(int n1, int n2) implements Operation {
    @Override public TxnType type()             { return TxnType.AMALGAMATE; }
    @Override public int arity()                { return 2; }
    @Override public List<Integer> accounts()   { return Operation.ascending(n1, n2); }
    @Override public int decidingAccount()      { return n1; }
    @Override public List<AccountRef> lockPlan(){ return Operation.exclusiveOn(n1, n2); }
    @Override public boolean readOnly()         { return false; }
}