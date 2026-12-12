package io.shardbank.txn;

import io.shardbank.core.config.Config;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.Operation;
import io.shardbank.core.op.TransactSavings;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.Event;
import io.shardbank.core.types.log.AccountState;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.core.types.message.Payload;
import io.shardbank.storage.memory.MemoryStorage;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.shardbank.txn.TwoPcFixtures.C1;
import static io.shardbank.txn.TwoPcFixtures.N1;
import static io.shardbank.txn.TwoPcFixtures.N2;
import static io.shardbank.txn.TwoPcFixtures.Node;
import static io.shardbank.txn.TwoPcFixtures.broadcasts;
import static io.shardbank.txn.TwoPcFixtures.only;
import static io.shardbank.txn.TwoPcFixtures.replies;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * ROADMAP 7.2: TRANSACT_SAVINGS through a real leader and a real quorum - admission, the
 * no-wait lock, a funds abort that leaves nothing behind, and execution on a replica that
 * would refuse the operation itself. ResolverTest pins the arithmetic, TxnCoreRoutingTest
 * the shipped default (refused), ShardingDifferentialTest the whole path on one cluster and
 * on three.
 */
class TxnCoreTransactSavingsTest {

    /** c1's, seeded at (savings 10, checking 10). */
    private static final int N = 47;

    private final Node n1 = new Node(N1).lead();
    private int nextClientId = 1;

    @Test
    @DisplayName("an admitted TRANSACT_SAVINGS proposes S += V and, once executed, changes savings alone")
    void commitsIntoSavings() {
        Payload.Accept row = only(broadcasts(send(new TransactSavings(N, 5)), Payload.Accept.class));
        assertThat(row.value().resolved().deltas()).containsExactly(AccountDelta.add(N, 5, 0));

        assertThat(only(replies(n1.quorum(N2, row))).outcome()).isEqualTo(Outcome.COMMITTED);
        assertThat(n1.storage.account(N)).hasValue(new AccountState(N, 15, 10));
    }

    @Test
    @DisplayName("a withdrawal past zero is ABORTED_INSUFFICIENT_FUNDS: nothing proposed, no lock left behind")
    void overdrawIsRefused() {
        List<Action> actions = send(new TransactSavings(N, -11));

        assertThat(only(replies(actions)).outcome()).isEqualTo(Outcome.ABORTED_INSUFFICIENT_FUNDS);
        assertThat(broadcasts(actions, Payload.Accept.class)).isEmpty();
        assertThat(n1.txn.heldLocks()).isEmpty();
        assertThat(n1.storage.account(N)).hasValue(new AccountState(N, 10, 10));
    }

    @Test
    @DisplayName("V = 0 is INVALID_ARGUMENT: it would hold a lock and a Paxos round to change nothing")
    void zeroIsInvalid() {
        assertThat(only(replies(send(new TransactSavings(N, 0)))).outcome()).isEqualTo(Outcome.INVALID_ARGUMENT);
    }

    @Test
    @DisplayName("it holds N's lock until it executes, like any write: a deposit on N meanwhile is ABORTED_CONTENDED")
    void holdsTheLockUntilExecuted() {
        Payload.Accept row = only(broadcasts(send(new TransactSavings(N, -3)), Payload.Accept.class));
        assertThat(only(replies(send(new DepositChecking(N, 1)))).outcome()).isEqualTo(Outcome.ABORTED_CONTENDED);

        n1.quorum(N2, row);
        assertThat(broadcasts(send(new DepositChecking(N, 1)), Payload.Accept.class)).as("released").hasSize(1);
    }

    @Test
    @DisplayName("only admission reads the switch: a replica configured without TRANSACT_SAVINGS still executes one from the log")
    void replicasExecuteWhateverTheirConfig() {
        Node n2 = new Node(N2, new MemoryStorage(C1.value()), Config.PrepareOrder.PARALLEL, false);
        n2.core.start();

        Payload.Accept row = only(broadcasts(send(new TransactSavings(N, 5)), Payload.Accept.class));
        n2.deliver(N1, row);
        Payload.Commit commit = only(broadcasts(n1.quorum(N2, row), Payload.Commit.class));
        n2.deliver(N1, commit);

        assertThat(n2.storage.account(N)).as("refusing to execute would fork the replicas")
                .hasValue(new AccountState(N, 15, 10));
    }

    private List<Action> send(Operation op) {
        return n1.core.step(new Event.ClientRequest(new ClientRef(nextClientId++, 1), op));
    }
}
