package io.shardbank.txn;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.AccountRef;
import io.shardbank.core.op.Amalgamate;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.LockMode;
import io.shardbank.core.op.Operation;
import io.shardbank.core.op.SendPayment;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.types.id.NodeId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * ROADMAP 3.3 on the lock manager alone. Arity-2 plans are tested here rather than
 * through TxnCore, because Resolver cannot resolve SEND_PAYMENT or AMALGAMATE until 3.5.
 */
class LockManagerTest {

    private static final Ballot BALLOT = new Ballot(1, new NodeId(1));

    private final LockManager locks = new LockManager();
    private long counter;

    /** Takes op's own lock plan under a fresh TxnId; the id if it got every lock, null if not. */
    private TxnId acquire(Operation op) {
        TxnId txnId = TxnId.mint(BALLOT, counter++);
        return locks.tryAcquire(op.lockPlan(), txnId, op.type()) ? txnId : null;
    }

    @Test
    @DisplayName("all or nothing: a plan with one held account takes none of the others")
    void allOrNothing() {
        assertThat(acquire(new DepositChecking(9, 1))).isNotNull();

        assertThat(acquire(new SendPayment(5, 9, 1))).as("9 is held").isNull();

        assertThat(acquire(new DepositChecking(5, 1))).as("the refused plan must not have kept 5").isNotNull();
    }

    @Test
    @DisplayName("an arity-2 operation holds both accounts: either one blocks an arity-1 write")
    void arityTwoHoldsBothAccounts() {
        assertThat(acquire(new SendPayment(9, 5, 1))).isNotNull();

        assertThat(acquire(new DepositChecking(5, 1))).isNull();
        assertThat(acquire(new DepositChecking(9, 1))).isNull();
        assertThat(acquire(new DepositChecking(7, 1))).as("an account in neither plan").isNotNull();
    }

    @Test
    @DisplayName("two arity-2 operations sharing one account: the second aborts, it never waits")
    void noWaitBetweenArityTwoOperations() {
        assertThat(acquire(new Amalgamate(5, 9))).isNotNull();

        // The shape that deadlocks a waiting lock manager: 9 then 5 against 5 then 9.
        assertThat(acquire(new Amalgamate(9, 5))).isNull();
    }

    @Test
    @DisplayName("release frees only what that txn holds, and repeating it is harmless")
    void releaseOnlyOwnLocks() {
        TxnId deposit = acquire(new DepositChecking(5, 1));
        TxnId stranger = TxnId.mint(BALLOT, 999);

        locks.release(stranger, List.of(5));
        assertThat(acquire(new DepositChecking(5, 1))).as("a stranger's release freed nothing").isNull();

        locks.release(deposit, List.of(5));
        locks.release(deposit, List.of(5));
        assertThat(locks.isEmpty()).isTrue();
    }

    @Test
    @DisplayName("the table records which operation holds each lock, for PrintLocks")
    void recordsTheHolder() {
        TxnId txnId = acquire(new Amalgamate(9, 5));

        assertThat(locks.snapshot()).containsExactly(
                Map.entry(5, new LockEntry(txnId, TxnType.AMALGAMATE, LockMode.EXCLUSIVE)),
                Map.entry(9, new LockEntry(txnId, TxnType.AMALGAMATE, LockMode.EXCLUSIVE)));
    }

    @Test
    @DisplayName("a plan that is not strictly ascending is refused: order is a rule, not a habit")
    void planMustBeAscending() {
        List<AccountRef> descending = List.of(
                new AccountRef(9, LockMode.EXCLUSIVE), new AccountRef(5, LockMode.EXCLUSIVE));
        List<AccountRef> twice = List.of(
                new AccountRef(5, LockMode.EXCLUSIVE), new AccountRef(5, LockMode.EXCLUSIVE));

        assertThatThrownBy(() -> locks.tryAcquire(descending, TxnId.mint(BALLOT, 0), TxnType.SEND_PAYMENT))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> locks.tryAcquire(twice, TxnId.mint(BALLOT, 1), TxnType.SEND_PAYMENT))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(locks.isEmpty()).isTrue();
    }

    @Test
    @DisplayName("every operation's own lock plan is ascending, whichever way round N1 and N2 are")
    void operationPlansAreAscending() {
        assertThat(new SendPayment(9, 5, 1).lockPlan()).extracting(AccountRef::accountId).containsExactly(5, 9);
        assertThat(new Amalgamate(9, 5).lockPlan()).extracting(AccountRef::accountId).containsExactly(5, 9);
    }
}
