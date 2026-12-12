package io.shardbank.storage.memory;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.ResolvedTxn;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.EntryStatus;
import io.shardbank.core.types.log.LogEntry;
import io.shardbank.core.types.log.Phase;
import io.shardbank.storage.exception.StorageException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.groups.Tuple.tuple;

/**
 * The two log methods M2 added to the SPI: logEntriesBetween (what a PROMISE and a
 * CATCHUP_RESP are built from, ARCHITECTURE 9.3 / 9.5) and learnChosen (what a
 * CATCHUP_RESP is installed with). The contracts are the SPI's, so when the M0
 * conformance test lands these belong in it and run against JpaStorage too.
 */
class MemoryStorageLogTest {

    private static final Ballot B1 = new Ballot(1, new NodeId(1));
    private static final Ballot B2 = new Ballot(2, new NodeId(2));
    private static final Ballot B5 = new Ballot(5, new NodeId(5));

    private static LogValue noop(Ballot ballot, long counter) {
        return LogValue.internal(ResolvedTxn.noop(TxnId.mint(ballot, counter)));
    }

    private static LogValue deposit(Ballot ballot, long counter, int account, long amount) {
        return LogValue.internal(new ResolvedTxn(TxnId.mint(ballot, counter), TxnType.DEPOSIT_CHECKING,
                List.of(AccountDelta.add(account, 0, amount)), 0));
    }

    @Test
    @DisplayName("logEntriesBetween returns the inclusive range, by seq then N, P, C, A, whatever the status")
    void orderedRange() {
        MemoryStorage storage = new MemoryStorage(1);
        storage.accept(3, Phase.COMMIT, B1, noop(B1, 0));
        storage.accept(3, Phase.PREPARE, B1, noop(B1, 1));
        storage.accept(1, Phase.SINGLE, B1, noop(B1, 2));
        storage.accept(2, Phase.SINGLE, B1, noop(B1, 3));
        storage.accept(4, Phase.SINGLE, B1, noop(B1, 4));
        storage.markCommitted(2, Phase.SINGLE, B1);

        List<LogEntry> range = storage.logEntriesBetween(2, 3);

        assertThat(range).extracting(LogEntry::seq, LogEntry::phase).containsExactly(
                tuple(2L, Phase.SINGLE), tuple(3L, Phase.PREPARE), tuple(3L, Phase.COMMIT));
        assertThat(range.getFirst().status()).isEqualTo(EntryStatus.COMMITTED);
        assertThat(storage.logEntriesBetween(1, Long.MAX_VALUE)).hasSize(5);
        assertThat(storage.logEntriesBetween(5, Long.MAX_VALUE)).isEmpty();
        assertThat(storage.logEntriesBetween(3, 2)).isEmpty();
    }

    @Test
    @DisplayName("learnChosen stores an absent slot as COMMITTED without touching the promise")
    void learnIntoEmptySlot() {
        MemoryStorage storage = new MemoryStorage(1);
        storage.promise(B5);

        storage.learnChosen(1, Phase.SINGLE, B1, noop(B1, 0));

        LogEntry learned = storage.logEntry(1, Phase.SINGLE).orElseThrow();
        assertThat(learned.status()).isEqualTo(EntryStatus.COMMITTED);
        assertThat(learned.ballot()).as("below the promise, and still allowed").isEqualTo(B1);
        assertThat(storage.promisedBallot()).isEqualTo(B5);
    }

    @Test
    @DisplayName("learnChosen overwrites an ACCEPTED value that lost, and it then executes")
    void learnOverAcceptedLoser() {
        MemoryStorage storage = new MemoryStorage(1);
        storage.seedIfEmpty(1, 10, 10, 10);
        storage.accept(1, Phase.SINGLE, B1, deposit(B1, 0, 3, 99));

        storage.learnChosen(1, Phase.SINGLE, B2, deposit(B2, 0, 4, 5));
        storage.execute(1, Phase.SINGLE);

        assertThat(storage.account(3).orElseThrow().checking()).as("the loser never applies").isEqualTo(10);
        assertThat(storage.account(4).orElseThrow().checking()).isEqualTo(15);
    }

    @Test
    @DisplayName("learnChosen confirms a slot already committed with the same value, and refuses a different one")
    void learnOverCommitted() {
        MemoryStorage storage = new MemoryStorage(1);
        LogValue chosen = noop(B1, 0);
        storage.accept(1, Phase.SINGLE, B1, chosen);
        storage.markCommitted(1, Phase.SINGLE, B1);

        storage.learnChosen(1, Phase.SINGLE, B2, chosen);
        assertThat(storage.logEntry(1, Phase.SINGLE).orElseThrow().ballot()).isEqualTo(B1);

        assertThatThrownBy(() -> storage.learnChosen(1, Phase.SINGLE, B2, noop(B2, 7)))
                .isInstanceOf(StorageException.class);
    }
}
