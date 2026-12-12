package io.shardbank.txn;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.Amalgamate;
import io.shardbank.core.op.Operation;
import io.shardbank.core.op.ResolvedTxn;
import io.shardbank.core.op.SendPayment;
import io.shardbank.core.op.TransactSavings;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.storage.memory.MemoryStorage;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * ROADMAP 3.5: the two arity-2 rows of ARCHITECTURE 10.2, checked on the ResolvedTxn itself -
 * the constants a backup will apply without re-reading anything. Every account starts from
 * the same seeded balances, so each test states the (S, C) it resolves against.
 */
class ResolverTest {

    private static final TxnId TXN = TxnId.mint(new Ballot(1, new NodeId(1)), 0);
    private static final long PENALTY = 1;

    @Test
    @DisplayName("SEND_PAYMENT debits C(N1) and credits C(N2) by V, as adds")
    void sendPaymentMovesV() {
        ResolvedTxn txn = resolved(10, 10, new SendPayment(5, 7, 4));

        assertThat(txn.type()).isEqualTo(TxnType.SEND_PAYMENT);
        assertThat(txn.deltas()).containsExactly(AccountDelta.add(5, 0, -4), AccountDelta.add(7, 0, 4));
        assertThat(txn.feeDelta()).isZero();
    }

    @Test
    @DisplayName("SEND_PAYMENT aborts on C(N1) < V even when savings would cover it")
    void sendPaymentChecksCheckingOnly() {
        // S + C = 20 would pass WRITE_CHECK's test; SEND_PAYMENT only looks at C = 10.
        assertThat(resolve(10, 10, new SendPayment(5, 7, 15)))
                .isEqualTo(new Resolver.Resolution.Aborted(Outcome.ABORTED_INSUFFICIENT_FUNDS));
    }

    @Test
    @DisplayName("SEND_PAYMENT of exactly C(N1) commits: the test is strict")
    void sendPaymentOfTheWholeBalance() {
        assertThat(resolved(10, 10, new SendPayment(5, 7, 10)).deltas())
                .containsExactly(AccountDelta.add(5, 0, -10), AccountDelta.add(7, 0, 10));
    }

    @Test
    @DisplayName("AMALGAMATE freezes M = S(N1) + C(N1): N1 is SET to (0, 0), N2 gains M")
    void amalgamateFreezesM() {
        // N1 > N2 on purpose: deltas are stored ascending, so position says nothing about role.
        ResolvedTxn txn = resolved(10, 15, new Amalgamate(50, 7));

        assertThat(txn.type()).isEqualTo(TxnType.AMALGAMATE);
        assertThat(txn.deltas()).containsExactly(AccountDelta.add(7, 0, 25), AccountDelta.set(50, 0, 0));
        assertThat(txn.feeDelta()).isZero();
    }

    @Test
    @DisplayName("AMALGAMATE's N1 delta lands on zero whatever a replica holds, so a replay cannot go negative")
    void amalgamateZeroIsReplaySafe() {
        AccountDelta n1 = resolved(10, 15, new Amalgamate(50, 7)).deltas().get(1);

        // A replica that has somehow diverged to C = 3: "subtract 15" would leave -12.
        assertThat(n1.applyToSavings(10)).isZero();
        assertThat(n1.applyToChecking(3)).isZero();
    }

    @Test
    @DisplayName("AMALGAMATE of an empty account commits and moves zero")
    void amalgamateOfEmptyAccount() {
        assertThat(resolved(0, 0, new Amalgamate(5, 7)).deltas())
                .containsExactly(AccountDelta.set(5, 0, 0), AccountDelta.add(7, 0, 0));
    }

    @Test
    @DisplayName("AMALGAMATE of an overdrawn account moves the debt: 10.2 as written, and money is conserved")
    void amalgamateOfOverdrawnAccount() {
        // C = -5 is reachable: an overdrafting WRITE_CHECK. M = 0 + (-5).
        assertThat(resolved(0, -5, new Amalgamate(5, 7)).deltas())
                .containsExactly(AccountDelta.set(5, 0, 0), AccountDelta.add(7, 0, -5));
    }

    // ---- TRANSACT_SAVINGS (ROADMAP 7.2) -----------------------------------------

    @Test
    @DisplayName("TRANSACT_SAVINGS adds V to S(N) as an add, with no fee and checking untouched")
    void transactSavingsAddsV() {
        ResolvedTxn txn = resolved(10, 10, new TransactSavings(5, 7));

        assertThat(txn.type()).isEqualTo(TxnType.TRANSACT_SAVINGS);
        assertThat(txn.deltas()).containsExactly(AccountDelta.add(5, 7, 0));
        assertThat(txn.feeDelta()).isZero();
    }

    @Test
    @DisplayName("a negative V withdraws from savings, down to exactly zero: the test is strict")
    void transactSavingsWithdrawsToZero() {
        assertThat(resolved(10, 10, new TransactSavings(5, -4)).deltas()).containsExactly(AccountDelta.add(5, -4, 0));
        assertThat(resolved(10, 10, new TransactSavings(5, -10)).deltas()).containsExactly(AccountDelta.add(5, -10, 0));
    }

    @Test
    @DisplayName("TRANSACT_SAVINGS aborts on S(N) + V < 0 even when checking would cover it: I6(a), savings never negative")
    void transactSavingsChecksSavingsOnly() {
        // S + C = 110 would cover 11 many times over; savings alone does not.
        assertThat(resolve(10, 100, new TransactSavings(5, -11)))
                .isEqualTo(new Resolver.Resolution.Aborted(Outcome.ABORTED_INSUFFICIENT_FUNDS));
    }

    // ---- harness ----------------------------------------------------------------

    /** Every account 1..100 at (savings, checking), resolved against a fresh store. */
    private static Resolver.Resolution resolve(long savings, long checking, Operation op) {
        MemoryStorage storage = new MemoryStorage(1);
        storage.seedIfEmpty(1, 100, savings, checking);
        return new Resolver(storage, PENALTY).resolve(op, TXN);
    }

    private static ResolvedTxn resolved(long savings, long checking, Operation op) {
        Resolver.Resolution resolution = resolve(savings, checking, op);
        assertThat(resolution).isInstanceOf(Resolver.Resolution.Resolved.class);
        return ((Resolver.Resolution.Resolved) resolution).txn();
    }
}
