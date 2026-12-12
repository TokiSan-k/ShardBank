package io.shardbank.consensus;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.ResolvedTxn;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.time.ManualClock;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.EntryStatus;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.Payload;
import io.shardbank.storage.memory.MemoryStorage;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.shardbank.consensus.Fixtures.N1;
import static io.shardbank.consensus.Fixtures.N2;
import static io.shardbank.consensus.Fixtures.N3;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * ROADMAP 4.2: a cross-shard transaction is one seq and two rows - its 'P', then its 'C' or
 * 'A' beside it (ARCHITECTURE 7.3). Only the log side; how the rows execute is
 * PaxosCoreExecutionOrderTest's.
 */
class PaxosCoreOutcomeRowTest {

    private final MemoryStorage storage = new MemoryStorage(Fixtures.C1.value());
    private final ManualClock clock = new ManualClock();
    private final PaxosCore n1 = new PaxosCore(Fixtures.header(N1), Fixtures.fiveNodes(), storage,
            clock, Fixtures.TIMEOUTS, Fixtures.NO_JITTER);
    private final Ballot ballot = lead();

    @Test
    @DisplayName("a 'C' goes at its 'P''s seq and takes no seq of its own")
    void outcomeSharesThePrepareSeq() {
        TxnId txn = n1.mintTxnId();
        Payload.Accept p = accept(n1.propose(Phase.PREPARE, prepare(txn)));
        choose(p);

        Payload.Accept c = accept(n1.proposeOutcome(p.seq(), Phase.COMMIT, outcome(txn)));

        assertThat(c.seq()).isEqualTo(p.seq());
        assertThat(c.phase()).isEqualTo(Phase.COMMIT);
        assertThat(storage.logEntry(p.seq(), Phase.PREPARE)).as("the 'P' row is still there").isPresent();
        assertThat(storage.logEntry(p.seq(), Phase.COMMIT)).isPresent();
        assertThat(accept(n1.propose(Phase.SINGLE, Fixtures.deposit(ballot, 9, 5, 1))).seq())
                .as("the next transaction gets the next seq, as if the 'C' were not there")
                .isEqualTo(p.seq() + 1);
    }

    @Test
    @DisplayName("propose() refuses 'C' and 'A': without a seq to share, they would get one of their own")
    void proposeRefusesOutcomes() {
        TxnId txn = n1.mintTxnId();

        assertThatThrownBy(() -> n1.propose(Phase.COMMIT, outcome(txn))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> n1.propose(Phase.ABORT, outcome(txn))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("proposeOutcome refuses a seq with no 'P', another txn's 'P', and a phase that is not an outcome")
    void outcomeNeedsItsOwnPrepare() {
        TxnId txn = n1.mintTxnId();
        TxnId other = n1.mintTxnId();
        long single = accept(n1.propose(Phase.SINGLE, Fixtures.deposit(ballot, 7, 5, 1))).seq();
        long seq = accept(n1.propose(Phase.PREPARE, prepare(txn))).seq();

        assertThatThrownBy(() -> n1.proposeOutcome(single, Phase.COMMIT, outcome(txn)))
                .as("an 'N' row is not a 'P'").isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> n1.proposeOutcome(seq + 1, Phase.COMMIT, outcome(txn)))
                .as("nothing at all there").isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> n1.proposeOutcome(seq, Phase.COMMIT, outcome(other)))
                .as("someone else's 'P'").isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> n1.proposeOutcome(seq, Phase.PREPARE, prepare(txn)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(storage.logEntry(seq, Phase.COMMIT)).as("nothing was written").isEmpty();
    }

    @Test
    @DisplayName("one transaction, one decision: an 'A' beside its 'C' is refused, a repeat of the 'C' is not")
    void oneDecisionPerTransaction() {
        TxnId txn = n1.mintTxnId();
        Payload.Accept p = accept(n1.propose(Phase.PREPARE, prepare(txn)));
        long seq = p.seq();
        choose(p);
        n1.proposeOutcome(seq, Phase.COMMIT, outcome(txn));

        assertThatThrownBy(() -> n1.proposeOutcome(seq, Phase.ABORT, outcome(txn)))
                .isInstanceOf(IllegalStateException.class);
        assertThat(storage.logEntry(seq, Phase.ABORT)).isEmpty();

        assertThat(accept(n1.proposeOutcome(seq, Phase.COMMIT, outcome(txn))).seq())
                .as("a retry of the same decision").isEqualTo(seq);
    }

    @Test
    @DisplayName("proposeOutcome waits for a chosen 'P': one only accepted could still lose its seq to another "
            + "transaction's, and the outcome would be left beside that (bench run 4)")
    void outcomeNeedsAChosenPrepare() {
        TxnId txn = n1.mintTxnId();
        Payload.Accept p = accept(n1.propose(Phase.PREPARE, prepare(txn)));

        assertThatThrownBy(() -> n1.proposeOutcome(p.seq(), Phase.ABORT, outcome(txn)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("not chosen");
        assertThat(storage.logEntry(p.seq(), Phase.ABORT)).as("nothing was written").isEmpty();

        choose(p);
        assertThat(accept(n1.proposeOutcome(p.seq(), Phase.ABORT, outcome(txn))).phase())
                .as("once a quorum has it, nobody can take its seq").isEqualTo(Phase.ABORT);
    }

    // ---- harness ----------------------------------------------------------------

    /** n2's and n3's ACCEPTED: with n1's own, 3 of 5, so {@code row} is chosen (and, a 'P', executes). */
    private void choose(Payload.Accept row) {
        for (NodeId peer : List.of(N2, N3)) {
            n1.onMessageRecieved(peer, new Payload.Accepted(Fixtures.header(peer), row.ballot(), row.seq(), row.phase()));
        }
        assertThat(storage.logEntry(row.seq(), row.phase()).orElseThrow().status())
                .isNotEqualTo(EntryStatus.ACCEPTED);
    }

    /** n1 campaigns and wins with n2's and n3's promises: 3 of 5. */
    private Ballot lead() {
        Ballot b = Fixtures.only(Fixtures.broadcasts(Fixtures.campaign(n1, clock), Payload.Prepare.class)).ballot();
        n1.onMessageRecieved(N2, new Payload.Promise(Fixtures.header(N2), b, List.of()));
        n1.onMessageRecieved(N3, new Payload.Promise(Fixtures.header(N3), b, List.of()));
        assertThat(n1.isLeader()).isTrue();
        return b;
    }

    /** A coordinator's 'P': N1's half only. */
    private static LogValue prepare(TxnId txn) {
        return LogValue.internal(new ResolvedTxn(txn, TxnType.SEND_PAYMENT, List.of(AccountDelta.add(5, 0, -3)), 0));
    }

    /** A 'C' or 'A' row: no deltas of its own - a 'C' applies its 'P''s (7.3c, BY ROW). */
    private static LogValue outcome(TxnId txn) {
        return LogValue.internal(new ResolvedTxn(txn, TxnType.SEND_PAYMENT, List.of(), 0));
    }

    private static Payload.Accept accept(List<Action> actions) {
        return Fixtures.only(Fixtures.broadcasts(actions, Payload.Accept.class));
    }
}
