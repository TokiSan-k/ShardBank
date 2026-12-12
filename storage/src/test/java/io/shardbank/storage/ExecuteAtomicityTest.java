package io.shardbank.storage;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.config.Config;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.Amalgamate;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.ResolvedTxn;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.op.WriteCheck;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.AccountState;
import io.shardbank.core.types.log.EntryStatus;
import io.shardbank.core.types.log.Phase;
import io.shardbank.storage.exception.StorageException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * ROADMAP 5.4, the atomicity audit: an overdrafting WRITE_CHECK's balance write and its
 * fee_ledger write, and both columns of an AMALGAMATE'd account, land in ONE SQLite
 * transaction - with the cursor, the row's status and the client's session beside them.
 *
 * <p>The statement sequence was read by hand once, from {@link SqlRecorder}, and these tests
 * pin it. One execute is: BEGIN, a SELECT per row it reads, then - only at commit, which is
 * FlushModeType.COMMIT doing its job on the writer - every INSERT and UPDATE, then COMMIT.
 * Nothing is written between two reads, and nothing outside that one transaction.
 *
 * <p>The failure test makes the last of those writes fail after the others have reached
 * SQLite, and checks that none of them survive (ARCHITECTURE 11.6's WRITE_CHECK row). Killing
 * the process at that point instead is KillMidExecuteTest.
 */
class ExecuteAtomicityTest {

    private static final Ballot B1 = new Ballot(1, new NodeId(1));
    private static final long S = 10;
    private static final long C = 10;
    private static final ClientRef ALICE = new ClientRef(7, 1);

    @TempDir
    Path dir;

    private final SqlRecorder recorder = new SqlRecorder();
    private StorageEngine storage;

    @BeforeEach
    void open() {
        storage = StorageFactory.openSqlite(config(dir), new NodeId(1), new ClusterId(1),
                h -> { h.setInterceptor(recorder); h.setStatementInspector(recorder); });
        storage.seedIfEmpty(1, 10, S, C);
    }

    @AfterEach
    void close() {
        storage.close();
    }

    @Test
    @DisplayName("an overdrafting WRITE_CHECK: balance, fee, cursor, status and session are written in one transaction, all at its commit")
    void overdraftIsOneTransaction() {
        commit(1, overdraft(4, 25));

        List<String> events = recordExecute(1);

        assertOneTransactionWritingAtCommit(events);
        assertThat(recorder.writes()).as("in Hibernate's flush order: inserts, then updates by entity name")
                .satisfiesExactly(
                        sql -> assertThat(sql).startsWith("SQL insert into client_sessions "),
                        sql -> assertThat(sql).startsWith("SQL update account set checking=?,savings=? "),
                        sql -> assertThat(sql).startsWith("SQL update fee_ledger set fees_collected=? "),
                        sql -> assertThat(sql).startsWith("SQL update node_state set last_applied_seq=?"),
                        sql -> assertThat(sql).startsWith("SQL update paxos_log set "));
        assertThat(events).filteredOn(e -> e.startsWith("SQL select")).as("one read per row it touches").hasSize(5);
        assertThat(dirty(events)).containsExactlyInAnyOrder(
                "PaxosLogEntity status",
                "AccountEntity#4 checking",
                "FeeLedgerEntity#1 feesCollected",
                "NodeStateEntity#1 lastAppliedSeq");
        assertThat(storage.account(4)).contains(new AccountState(4, S, C - 26));
        assertThat(storage.feesCollected()).isEqualTo(1);
    }

    @Test
    @DisplayName("a co-located AMALGAMATE: N1's savings and checking change in ONE row update, in the same transaction as N2's")
    void amalgamateWritesBothColumnsTogether() {
        commit(1, LogValue.clientTxn(new ResolvedTxn(TxnId.mint(B1, 0), TxnType.AMALGAMATE,
                List.of(AccountDelta.set(5, 0, 0), AccountDelta.add(6, 0, S + C)), 0), new Amalgamate(5, 6), ALICE));

        List<String> events = recordExecute(1);

        assertOneTransactionWritingAtCommit(events);
        assertThat(dirty(events)).contains("AccountEntity#5 checking,savings", "AccountEntity#6 checking");
        assertThat(recorder.writes()).filteredOn(sql -> sql.startsWith("SQL update account"))
                .as("one statement, batched over both rows, and it sets both columns")
                .containsExactly("SQL update account set checking=?,savings=? where account_id=?");
        assertThat(storage.account(5)).contains(new AccountState(5, 0, 0));
        assertThat(storage.account(6)).contains(new AccountState(6, S, C + S + C));
    }

    @Test
    @DisplayName("11.6's WRITE_CHECK row: the balance and fee UPDATEs reach SQLite, a later write fails, and after a restart neither is there")
    void failureAfterTheBalanceWriteKeepsNothing() throws SQLException {
        commit(1, overdraft(4, 25));
        // paxos_log is the last table written (overdraftIsOneTransaction), so everything
        // before it - balance, fee, cursor, session - has been executed when this fires.
        sql("CREATE TRIGGER fail_status BEFORE UPDATE ON paxos_log BEGIN SELECT RAISE(ABORT, 'injected'); END");

        recorder.clear();
        assertThatThrownBy(() -> storage.execute(1, Phase.SINGLE)).isInstanceOf(StorageException.class);

        assertThat(recorder.writes()).as("all five sent; the last one is what failed").hasSize(5);
        assertThat(recorder.events()).doesNotContain("BEFORE COMMIT", "END COMMITTED");
        assertThat(recorder.events().getLast()).as("rolled back (Hibernate says MARKED_ROLLBACK)").startsWith("END ");
        sql("DROP TRIGGER fail_status");
        storage.close();
        storage = StorageFactory.open(config(dir), new NodeId(1), new ClusterId(1));

        assertThat(storage.account(4)).as("balance").contains(new AccountState(4, S, C));
        assertThat(storage.feesCollected()).as("fee").isZero();
        assertThat(storage.lastAppliedSeq()).as("cursor, read back from node_state").isZero();
        assertThat(storage.clientSession(ALICE.clientId())).as("session").isEmpty();
        assertThat(storage.logEntry(1, Phase.SINGLE).orElseThrow().status()).isEqualTo(EntryStatus.COMMITTED);

        assertThat(storage.execute(1, Phase.SINGLE)).as("and it runs once, cleanly, when tried again").isTrue();
        assertThat(storage.account(4)).contains(new AccountState(4, S, C - 26));
        assertThat(storage.feesCollected()).isEqualTo(1);
    }

    // ---- harness ----------------------------------------------------------------

    static Config.StorageConfig config(Path dir) {
        return new Config.StorageConfig("sqlite", dir.toString(), "NORMAL", 64, 500);
    }

    /** WRITE_CHECK(account, v) with v > S + C, as Resolver resolves it: -(v + penalty), fee 1. */
    static LogValue overdraft(int account, long v) {
        return LogValue.clientTxn(new ResolvedTxn(TxnId.mint(B1, 0), TxnType.WRITE_CHECK,
                List.of(AccountDelta.add(account, 0, -(v + 1))), 1), new WriteCheck(account, v), ALICE);
    }

    static void commit(StorageEngine storage, long seq, LogValue value) {
        storage.accept(seq, Phase.SINGLE, B1, value);
        storage.markCommitted(seq, Phase.SINGLE, B1);
    }

    private void commit(long seq, LogValue value) {
        commit(storage, seq, value);
    }

    private List<String> recordExecute(long seq) {
        recorder.clear();
        assertThat(storage.execute(seq, Phase.SINGLE)).isTrue();
        return recorder.events();
    }

    /**
     * One BEGIN and one COMMIT, and every write after the last read and before the commit:
     * the SQL leaves at commit, all of it.
     */
    private static void assertOneTransactionWritingAtCommit(List<String> events) {
        assertThat(events).filteredOn("BEGIN"::equals).hasSize(1);
        assertThat(events).endsWith("BEFORE COMMIT", "END COMMITTED");
        int lastRead = -1;
        int firstWrite = Integer.MAX_VALUE;
        for (int i = 0; i < events.size(); i++) {
            String e = events.get(i);
            if (e.startsWith("SQL select")) lastRead = i;
            if (e.startsWith("SQL insert") || e.startsWith("SQL update") || e.startsWith("SQL delete")) {
                firstWrite = Math.min(firstWrite, i);
            }
        }
        assertThat(firstWrite).as("no write before the last read: %s", events).isGreaterThan(lastRead);
    }

    /** "Entity#id properties" for each DIRTY event; PaxosLogEntity's composite id left out. */
    private static List<String> dirty(List<String> events) {
        return events.stream()
                .filter(e -> e.startsWith("DIRTY "))
                .map(e -> e.substring("DIRTY ".length()))
                .map(e -> e.startsWith("PaxosLogEntity#") ? "PaxosLogEntity " + e.substring(e.lastIndexOf(' ') + 1) : e)
                .toList();
    }

    /** DDL on a connection of its own, beside the store's. */
    private void sql(String statement) throws SQLException {
        try (Connection connection = DriverManager.getConnection("jdbc:sqlite:" + dir.resolve("n1.db"));
             Statement s = connection.createStatement()) {
            s.execute(statement);
        }
    }
}
