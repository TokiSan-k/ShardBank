package io.shardbank.storage;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.ResolvedTxn;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.LogEntry;
import io.shardbank.core.types.log.Phase;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * ROADMAP 5.1's statement counts on the restart path's two queries. Both regressions pass
 * every other test, because every other test writes a short log - and show up only on the
 * node that crashed during a long benchmark, at the worst possible time (7.3b).
 *
 * <p>awaitingOutcome is ONE SELECT however many 'P's are in doubt: the key rows come
 * fetch-joined. Walking each 'P''s lazy key list instead adds a SELECT per 'P'.
 *
 * <p>logEntriesBetween reads one page per transaction, and JpaStorage clears the persistence
 * context at the end of every transaction it runs - so one page is all it ever holds.
 */
class RecoveryQueryTest {

    private static final Ballot B1 = new Ballot(1, new NodeId(1));
    private static final int PAGE_ROWS = 4;

    @TempDir
    Path dir;

    private final SqlRecorder recorder = new SqlRecorder();
    private StorageEngine storage;

    @BeforeEach
    void open() {
        storage = StorageFactory.openSqlite(ExecuteAtomicityTest.config(dir), new NodeId(1), new ClusterId(1),
                h -> { h.setInterceptor(recorder); h.setStatementInspector(recorder); }, PAGE_ROWS);
        storage.seedIfEmpty(1, 20, 10, 10);
    }

    @AfterEach
    void close() {
        storage.close();
    }

    @ParameterizedTest(name = "{0} in doubt")
    @ValueSource(ints = {1, 8})
    @DisplayName("the in-doubt scan is one SELECT, however many 'P's are in doubt")
    void inDoubtScanIsOneSelect(int inDoubt) {
        long seq = 0;
        for (int account = 1; account <= inDoubt; account++) {
            commitAndExecute(++seq, Phase.PREPARE, prepareOn(account));
        }
        long settled = ++seq;
        commitAndExecute(settled, Phase.PREPARE, prepareOn(15));
        commitAndExecute(settled, Phase.COMMIT, outcomeFor(15));
        commitAndExecute(++seq, Phase.SINGLE, LogValue.internal(ResolvedTxn.noop(TxnId.mint(B1, seq))));

        recorder.clear();
        var awaiting = storage.awaitingOutcome();

        assertThat(awaiting).hasSize(inDoubt);
        assertThat(awaiting.values()).as("every key row came with its 'P'").allSatisfy(keys -> assertThat(keys).hasSize(1));
        assertThat(selects()).as("%s", recorder.events()).hasSize(1);
    }

    @Test
    @DisplayName("logEntriesBetween reads a page per transaction, and a page can end in the middle of a seq's 'P', 'C' and 'A'")
    void rangeReadIsPaged() {
        // In SQL's key order - phase by its letter - a page boundary falls between 4A and 4C:
        //   1N 2N 3N 4A | 4C 4P 5N 6N | 7N
        for (long seq = 1; seq <= 3; seq++) {
            storage.accept(seq, Phase.SINGLE, B1, noop(seq));
        }
        storage.accept(4, Phase.PREPARE, B1, prepareOn(4));
        storage.accept(4, Phase.COMMIT, B1, outcomeFor(4));
        storage.accept(4, Phase.ABORT, B1, outcomeFor(4));
        for (long seq = 5; seq <= 7; seq++) {
            storage.accept(seq, Phase.SINGLE, B1, noop(seq));
        }

        recorder.clear();
        List<LogEntry> all = storage.logEntriesBetween(1, Long.MAX_VALUE);

        assertThat(all).extracting(e -> e.seq() + "" + e.phase().code())
                .containsExactly("1N", "2N", "3N", "4P", "4C", "4A", "5N", "6N", "7N");
        assertThat(transactions()).as("9 rows, 4 a page: %s", recorder.events()).isEqualTo(3);
        assertThat(selects()).hasSize(3);

        recorder.clear();
        assertThat(storage.logEntriesBetween(2, 6)).extracting(e -> e.seq() + "" + e.phase().code())
                .containsExactly("2N", "3N", "4P", "4C", "4A", "5N", "6N");
        assertThat(transactions()).as("7 rows: a full page, then a short one").isEqualTo(2);

        recorder.clear();
        assertThat(storage.logEntriesBetween(1, 2)).hasSize(2);
        assertThat(transactions()).as("a short first page is the last").isEqualTo(1);
    }

    // ---- harness ----------------------------------------------------------------

    private void commitAndExecute(long seq, Phase phase, LogValue value) {
        storage.accept(seq, phase, B1, value);
        storage.markCommitted(seq, phase, B1);
        storage.execute(seq, phase);
    }

    /** A 'P' holding -1 of checking on {@code account}, its txn numbered by the account. */
    private static LogValue prepareOn(int account) {
        return LogValue.internal(new ResolvedTxn(TxnId.mint(B1, account), TxnType.SEND_PAYMENT,
                List.of(AccountDelta.add(account, 0, -1)), 0));
    }

    /** The outcome row of prepareOn(account)'s transaction: no deltas, as TwoPcCoordinator writes it. */
    private static LogValue outcomeFor(int account) {
        return LogValue.internal(new ResolvedTxn(TxnId.mint(B1, account), TxnType.SEND_PAYMENT, List.of(), 0));
    }

    private static LogValue noop(long seq) {
        return LogValue.internal(ResolvedTxn.noop(TxnId.mint(B1, 100 + seq)));
    }

    private List<String> selects() {
        return recorder.events().stream().filter(e -> e.startsWith("SQL select")).toList();
    }

    private long transactions() {
        return recorder.events().stream().filter("BEGIN"::equals).count();
    }
}
