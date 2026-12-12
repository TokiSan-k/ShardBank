package io.shardbank.storage.memory;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.ResolvedTxn;
import io.shardbank.core.op.SendPayment;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.EntryStatus;
import io.shardbank.core.types.log.Phase;
import io.shardbank.storage.exception.StorageException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Executing a cross-shard transaction's rows (ROADMAP 4.4): the 'P' holds the deltas, the
 * 'C' at the same seq applies them, and an 'A' leaves them unapplied.
 */
class MemoryStorageOutcomeTest {

    private static final Ballot B1 = new Ballot(1, new NodeId(1));
    private static final TxnId TXN = TxnId.mint(B1, 0);
    private static final ClientRef CLIENT = new ClientRef(7, 1);

    private MemoryStorage storage;

    @BeforeEach
    void seed() {
        storage = new MemoryStorage(1);
        storage.seedIfEmpty(1, 10, 10, 10);
    }

    @Test
    @DisplayName("'P' changes no balance but moves the cursor; its 'C' then applies the 'P''s deltas")
    void commitAppliesThePreparedDeltas() {
        commit(1, Phase.PREPARE, prepare(TXN, CLIENT));
        storage.execute(1, Phase.PREPARE);

        assertThat(storage.account(3).orElseThrow().checking()).as("held, not applied").isEqualTo(10);
        assertThat(storage.lastAppliedSeq()).isEqualTo(1);

        commit(1, Phase.COMMIT, outcome(TXN, CLIENT));
        assertThat(storage.execute(1, Phase.COMMIT)).isTrue();

        assertThat(storage.account(3).orElseThrow().checking()).isEqualTo(4);
        assertThat(storage.lastAppliedSeq()).as("'C' shares the 'P''s seq").isEqualTo(1);
        assertThat(storage.logEntry(1, Phase.COMMIT).orElseThrow().status()).isEqualTo(EntryStatus.EXECUTED);
        assertThat(storage.execute(1, Phase.COMMIT)).as("idempotent").isFalse();
        assertThat(storage.account(3).orElseThrow().checking()).isEqualTo(4);
    }

    @Test
    @DisplayName("'A' leaves the 'P''s deltas unapplied")
    void abortAppliesNothing() {
        commit(1, Phase.PREPARE, prepare(TXN, CLIENT));
        storage.execute(1, Phase.PREPARE);
        commit(1, Phase.ABORT, outcome(TXN, CLIENT));

        assertThat(storage.execute(1, Phase.ABORT)).isTrue();

        assertThat(storage.account(3).orElseThrow().checking()).isEqualTo(10);
        assertThat(storage.logEntry(1, Phase.ABORT).orElseThrow().status()).isEqualTo(EntryStatus.EXECUTED);
    }

    @Test
    @DisplayName("only the 'C' writes the client's session: not the 'P', and not an 'A'")
    void sessionWrittenOnlyAtCommit() {
        commit(1, Phase.PREPARE, prepare(TXN, CLIENT));
        storage.execute(1, Phase.PREPARE);
        assertThat(storage.clientSession(CLIENT.clientId())).as("not decided yet").isEmpty();

        commit(1, Phase.COMMIT, outcome(TXN, CLIENT));
        storage.execute(1, Phase.COMMIT);
        assertThat(storage.clientSession(CLIENT.clientId()).orElseThrow().lastTs()).isEqualTo(CLIENT.timestamp());

        TxnId aborted = TxnId.mint(B1, 1);
        ClientRef retry = new ClientRef(8, 1);
        commit(2, Phase.PREPARE, prepare(aborted, retry));
        storage.execute(2, Phase.PREPARE);
        commit(2, Phase.ABORT, outcome(aborted, retry));
        storage.execute(2, Phase.ABORT);
        assertThat(storage.clientSession(retry.clientId())).as("free to retry with the same timestamp").isEmpty();
    }

    @Test
    @DisplayName("a 'C' after later entries have run applies to the balances they left")
    void commitAfterLaterEntries() {
        commit(1, Phase.PREPARE, prepare(TXN, CLIENT));
        commit(2, Phase.SINGLE, LogValue.internal(new ResolvedTxn(TxnId.mint(B1, 1), TxnType.DEPOSIT_CHECKING,
                List.of(AccountDelta.add(5, 0, 1)), 0)));
        storage.execute(1, Phase.PREPARE);
        storage.execute(2, Phase.SINGLE);

        commit(1, Phase.COMMIT, outcome(TXN, CLIENT));
        storage.execute(1, Phase.COMMIT);

        assertThat(storage.account(3).orElseThrow().checking()).isEqualTo(4);
        assertThat(storage.account(5).orElseThrow().checking()).isEqualTo(11);
        assertThat(storage.lastAppliedSeq()).isEqualTo(2);
    }

    @Test
    @DisplayName("an outcome whose 'P' has not executed, or is another transaction's, throws and changes nothing")
    void outcomeNeedsItsOwnExecutedPrepare() {
        commit(1, Phase.PREPARE, prepare(TXN, CLIENT));
        commit(1, Phase.COMMIT, outcome(TXN, CLIENT));

        assertThatThrownBy(() -> storage.execute(1, Phase.COMMIT)).isInstanceOf(StorageException.class);
        assertThat(storage.logEntry(1, Phase.COMMIT).orElseThrow().status()).isEqualTo(EntryStatus.COMMITTED);

        storage.execute(1, Phase.PREPARE);
        commit(2, Phase.PREPARE, prepare(TxnId.mint(B1, 1), null));
        storage.execute(2, Phase.PREPARE);
        commit(2, Phase.ABORT, outcome(TXN, null));

        assertThatThrownBy(() -> storage.execute(2, Phase.ABORT)).isInstanceOf(StorageException.class);
        assertThat(storage.account(3).orElseThrow().checking()).isEqualTo(10);
    }

    @Test
    @DisplayName("executedOutcome finds how a transaction ended, and nothing while it is undecided or unknown")
    void executedOutcomeByTxn() {
        TxnId aborted = TxnId.mint(B1, 1);
        commit(1, Phase.PREPARE, prepare(TXN, null));
        storage.execute(1, Phase.PREPARE);
        commit(2, Phase.PREPARE, prepare(aborted, null));
        storage.execute(2, Phase.PREPARE);
        commit(1, Phase.COMMIT, outcome(TXN, null));
        assertThat(storage.executedOutcome(TXN)).as("committed, not executed yet").isEmpty();

        storage.execute(1, Phase.COMMIT);
        commit(2, Phase.ABORT, outcome(aborted, null));
        storage.execute(2, Phase.ABORT);

        assertThat(storage.executedOutcome(TXN)).contains(Phase.COMMIT);
        assertThat(storage.executedOutcome(aborted)).contains(Phase.ABORT);
        assertThat(storage.executedOutcome(TxnId.mint(B1, 9))).isEmpty();
    }

    // ---- harness ----------------------------------------------------------------

    private void commit(long seq, Phase phase, LogValue value) {
        storage.accept(seq, phase, B1, value);
        storage.markCommitted(seq, phase, B1);
    }

    /** The coordinator's half of SEND_PAYMENT(3 -> 50, 6): only N1's delta is this cluster's. */
    private static LogValue prepare(TxnId txn, ClientRef client) {
        ResolvedTxn half = new ResolvedTxn(txn, TxnType.SEND_PAYMENT, List.of(AccountDelta.add(3, 0, -6)), 0);
        return client == null ? LogValue.internal(half) : LogValue.clientTxn(half, new SendPayment(3, 50, 6), client);
    }

    /** What TwoPcCoordinator proposes as the outcome: no deltas, the client kept. */
    private static LogValue outcome(TxnId txn, ClientRef client) {
        return new LogValue(new ResolvedTxn(txn, TxnType.SEND_PAYMENT, List.of(), 0), null, client);
    }
}
