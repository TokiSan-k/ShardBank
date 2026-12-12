package io.shardbank.core.op;

import java.util.List;

/**
 * SEND_PAYMENT(N1, N2, V): aborts when C(N1) is below V. The abort condition
 * depends only on N1, which is why N1's owner coordinates (architecture 11.4).
 */
public record SendPayment(int n1, int n2, long v) implements Operation {
    @Override public TxnType type()             { return TxnType.SEND_PAYMENT; }
    @Override public int arity()                { return 2; }
    @Override public List<Integer> accounts()   { return Operation.ascending(n1, n2); }
    @Override public int decidingAccount()      { return n1; }
    @Override public List<AccountRef> lockPlan(){ return Operation.exclusiveOn(n1, n2); }
    @Override public boolean readOnly()         { return false; }
}