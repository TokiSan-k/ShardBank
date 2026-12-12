package io.shardbank.storage;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.config.Config;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.Amalgamate;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.Operation;
import io.shardbank.core.op.ResolvedTxn;
import io.shardbank.core.op.SendPayment;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.op.WriteCheck;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.AccountState;
import io.shardbank.core.types.log.ClientSession;
import io.shardbank.core.types.log.EntryStatus;
import io.shardbank.core.types.log.LogEntry;
import io.shardbank.core.types.log.Phase;
import io.shardbank.storage.exception.StorageException;
import io.shardbank.storage.memory.MemoryStorage;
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
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

/**
 * ROADMAP 0.5's conformance test: the StorageEngine contract (its javadoc, and ARCHITECTURE
 * 7.3c) walked through on JpaStorage over a real SQLite file and on the reference
 * MemoryStorage at once. Every call goes to both through {@link TwinStorage}, so a scenario
 * fails at the first step where SQLite answers differently - not three assertions later. The
 * assertions here check the reference itself against the contract.
 *
 * <p>Most scenarios end with a {@link TwinStorage#reopen() reopen}: the JpaStorage is closed
 * and opened again from its file, and must still agree with the reference - what M5 calls
 * coming back from disk alone.
 */
class StorageConformanceTest {

    private static final ClusterId CLUSTER = new ClusterId(1);
    private static final Ballot B1 = new Ballot(1, new NodeId(1));
    private static final Ballot B2 = new Ballot(2, new NodeId(2));
    private static final Ballot B3 = new Ballot(3, new NodeId(1));
    private static final long S = 10;
    private static final long C = 10;
    private static final long PENALTY = 1;
    private static final ClientRef ALICE = new ClientRef(7, 1);
    private static final ClientRef BOB = new ClientRef(8, 1);
    private static final List<Integer> CLIENTS = List.of(ALICE.clientId(), BOB.clientId());

    @TempDir
    Path dir;

    private TwinStorage storage;
    private long nextTxn;

    /**
     * Two rows per page, so every whole-log comparison crosses page boundaries - between
     * seqs, and between the 'P', 'C' and 'A' of one seq (ROADMAP 5.1's paging).
     */
    private static final int PAGE_ROWS = 2;

    @BeforeEach
    void open() {
        Config.StorageConfig sqlite = new Config.StorageConfig("sqlite", dir.toString(), "NORMAL", 64, 500);
        storage = new TwinStorage(new MemoryStorage(CLUSTER.value()),
                () -> StorageFactory.openSqlite(sqlite, new NodeId(1), CLUSTER, hibernate -> { }, PAGE_ROWS));
        storage.seedIfEmpty(1, 10, S, C);
    }

    @AfterEach
    void close() {
        storage.close();
    }

    @Test
    @DisplayName("a fresh store: promised NONE, nothing applied, no fees, no log, exactly the seeded accounts - and seeding is once only")
    void freshStore() {
        assertThat(storage.promisedBallot()).isEqualTo(Ballot.NONE);
        assertThat(storage.lastAppliedSeq()).isZero();
        assertThat(storage.feesCollected()).isZero();
        assertThat(storage.logEntriesBetween(1, Long.MAX_VALUE)).isEmpty();
        assertThat(storage.snapshotAccounts()).hasSize(10).allMatch(a -> a.savings() == S && a.checking() == C);
        assertThat(storage.account(11)).isEmpty();
        assertThat(storage.clientSession(ALICE.clientId())).isEmpty();

        storage.seedIfEmpty(1, 20, 99, 99);

        assertThat(storage.snapshotAccounts()).as("a store with accounts is left alone").hasSize(10);
        storage.reopen();
        storage.assertSameState("after a restart", CLIENTS);
    }

    @Test
    @DisplayName("promise raises the ballot, repeats harmlessly, refuses to go down - and survives a restart")
    void promise() {
        storage.promise(B2);
        storage.promise(B2);

        assertThatThrownBy(() -> storage.promise(B1)).isInstanceOf(IllegalArgumentException.class);
        assertThat(storage.promisedBallot()).isEqualTo(B2);
        storage.reopen();
        assertThat(storage.promisedBallot()).isEqualTo(B2);
    }

    @Test
    @DisplayName("accept stores ACCEPTED and promises its ballot in the same step; below the promise it is refused and stores nothing")
    void accept() {
        LogValue deposit = deposit(3, 5, ALICE);
        storage.accept(1, Phase.SINGLE, B2, deposit);

        assertThat(storage.logEntry(1, Phase.SINGLE))
                .contains(new LogEntry(1, Phase.SINGLE, B2, deposit, EntryStatus.ACCEPTED));
        assertThat(storage.promisedBallot()).isEqualTo(B2);
        assertThatThrownBy(() -> storage.accept(2, Phase.SINGLE, B1, deposit(4, 1, BOB)))
                .isInstanceOf(StorageException.class);
        assertThat(storage.logEntry(2, Phase.SINGLE)).isEmpty();
        storage.reopen();
        storage.assertSameState("after a restart", CLIENTS);
    }

    @Test
    @DisplayName("re-accept overwrites ballot and value until COMMITTED; after that only the same value is taken, and a different one throws")
    void reacceptUntilCommitted() {
        LogValue first = deposit(3, 5, ALICE);
        LogValue second = deposit(4, 6, BOB);
        storage.accept(1, Phase.SINGLE, B1, first);
        storage.accept(1, Phase.SINGLE, B2, second);

        assertThat(storage.logEntry(1, Phase.SINGLE))
                .contains(new LogEntry(1, Phase.SINGLE, B2, second, EntryStatus.ACCEPTED));
        assertThat(storage.markCommitted(1, Phase.SINGLE, B2)).isTrue();

        storage.accept(1, Phase.SINGLE, B3, second);
        assertThat(storage.logEntry(1, Phase.SINGLE).orElseThrow().status()).isEqualTo(EntryStatus.COMMITTED);
        assertThat(storage.promisedBallot()).isEqualTo(B3);
        assertThatThrownBy(() -> storage.accept(1, Phase.SINGLE, B3, first)).isInstanceOf(StorageException.class);
        assertThat(storage.logEntry(1, Phase.SINGLE).orElseThrow().logValue()).isEqualTo(second);
        storage.reopen();
        storage.assertSameState("after a restart", CLIENTS);
    }

    @Test
    @DisplayName("markCommitted: false for no row or another ballot's, true and COMMITTED for the same ballot, true again after")
    void markCommitted() {
        assertThat(storage.markCommitted(1, Phase.SINGLE, B1)).isFalse();
        storage.accept(1, Phase.SINGLE, B1, deposit(3, 5, ALICE));

        assertThat(storage.markCommitted(1, Phase.SINGLE, B2)).as("accepted under B1, not B2").isFalse();
        assertThat(storage.logEntry(1, Phase.SINGLE).orElseThrow().status()).isEqualTo(EntryStatus.ACCEPTED);
        assertThat(storage.markCommitted(1, Phase.SINGLE, B1)).isTrue();
        assertThat(storage.markCommitted(1, Phase.SINGLE, B1)).isTrue();
        assertThat(storage.logEntry(1, Phase.SINGLE).orElseThrow().status()).isEqualTo(EntryStatus.COMMITTED);
        storage.reopen();
        storage.assertSameState("after a restart", CLIENTS);
    }

    @Test
    @DisplayName("learnChosen stores COMMITTED, overwrites an ACCEPTED loser, never moves the promise, and refuses a second chosen value")
    void learnChosen() {
        LogValue chosen = deposit(3, 5, ALICE);
        storage.learnChosen(1, Phase.SINGLE, B2, chosen);
        storage.accept(2, Phase.SINGLE, B1, deposit(4, 1, BOB));
        storage.learnChosen(2, Phase.SINGLE, B2, chosen(2));

        assertThat(storage.logEntry(1, Phase.SINGLE))
                .contains(new LogEntry(1, Phase.SINGLE, B2, chosen, EntryStatus.COMMITTED));
        assertThat(storage.logEntry(2, Phase.SINGLE).orElseThrow().logValue()).as("the loser is gone").isEqualTo(chosen(2));
        assertThat(storage.promisedBallot()).as("told a result, not voting").isEqualTo(B1);
        storage.learnChosen(1, Phase.SINGLE, B3, chosen);
        assertThatThrownBy(() -> storage.learnChosen(1, Phase.SINGLE, B3, deposit(9, 9, BOB)))
                .isInstanceOf(StorageException.class);
        storage.reopen();
        storage.assertSameState("after a restart", CLIENTS);
    }

    @Test
    @DisplayName("logEntriesBetween: inclusive bounds, every status, by seq and then N, P, C, A - whatever order the rows were written in")
    void logOrder() {
        TxnId txn = txn();
        storage.accept(3, Phase.SINGLE, B1, deposit(5, 1, BOB));
        storage.accept(2, Phase.ABORT, B1, outcome(txn, null));
        storage.accept(2, Phase.PREPARE, B1, prepare(txn, null));
        storage.accept(1, Phase.SINGLE, B1, deposit(3, 5, ALICE));
        storage.accept(2, Phase.COMMIT, B1, outcome(txn, null));
        storage.markCommitted(2, Phase.PREPARE, B1);

        assertThat(storage.logEntriesBetween(1, 3)).extracting(e -> e.seq() + "" + e.phase().code())
                .containsExactly("1N", "2P", "2C", "2A", "3N");
        assertThat(storage.logEntriesBetween(2, 2)).hasSize(3);
        assertThat(storage.logEntriesBetween(3, 1)).isEmpty();
        storage.reopen();
        storage.assertSameState("after a restart", CLIENTS);
    }

    @Test
    @DisplayName("execute 'N': deposit, overdrawing check (penalty to fees, flagged in the session), same-cluster AMALGAMATE - each once, in seq order")
    void executeSingle() {
        commit(1, Phase.SINGLE, deposit(3, 5, ALICE));
        commit(2, Phase.SINGLE, overdraft(4, 25, BOB));
        commit(3, Phase.SINGLE, amalgamate(5, 6, new ClientRef(9, 1)));

        assertThat(storage.execute(1, Phase.SINGLE)).isTrue();
        assertThat(storage.execute(1, Phase.SINGLE)).as("idempotent").isFalse();
        storage.execute(2, Phase.SINGLE);
        storage.execute(3, Phase.SINGLE);

        assertThat(storage.account(3)).contains(new AccountState(3, S, C + 5));
        assertThat(storage.account(4)).contains(new AccountState(4, S, C - 25 - PENALTY));
        assertThat(storage.account(5)).contains(new AccountState(5, 0, 0));
        assertThat(storage.account(6)).contains(new AccountState(6, S, C + S + C));
        assertThat(storage.feesCollected()).isEqualTo(PENALTY);
        assertThat(storage.lastAppliedSeq()).isEqualTo(3);
        assertThat(storage.clientSession(ALICE.clientId())).contains(new ClientSession(ALICE.clientId(), 1, false));
        assertThat(storage.clientSession(BOB.clientId())).contains(new ClientSession(BOB.clientId(), 1, true));
        assertThat(storage.logEntry(3, Phase.SINGLE).orElseThrow().status()).isEqualTo(EntryStatus.EXECUTED);
        storage.reopen();
        storage.assertSameState("after a restart", List.of(7, 8, 9));
    }

    @Test
    @DisplayName("execute refuses a missing row, an uncommitted row and a gap in seq order - and changes nothing when it does")
    void executeRefusals() {
        assertThatThrownBy(() -> storage.execute(1, Phase.SINGLE)).isInstanceOf(StorageException.class);
        storage.accept(1, Phase.SINGLE, B1, deposit(3, 5, ALICE));
        assertThatThrownBy(() -> storage.execute(1, Phase.SINGLE)).isInstanceOf(StorageException.class);
        commit(2, Phase.SINGLE, deposit(4, 5, BOB));
        assertThatThrownBy(() -> storage.execute(2, Phase.SINGLE)).as("seq 1 first").isInstanceOf(StorageException.class);

        assertThat(storage.lastAppliedSeq()).isZero();
        assertThat(storage.account(4)).contains(new AccountState(4, S, C));
        storage.reopen();
        storage.assertSameState("after a restart", CLIENTS);
    }

    @Test
    @DisplayName("5.4: execute is all or nothing - a delta for an account this store lacks leaves the delta before it unapplied, the row COMMITTED and the cursor put")
    void executeIsAllOrNothing() {
        ResolvedTxn broken = new ResolvedTxn(txn(), TxnType.SEND_PAYMENT,
                List.of(AccountDelta.add(3, 0, -5), AccountDelta.add(99, 0, 5)), 0);
        commit(1, Phase.SINGLE, LogValue.clientTxn(broken, new SendPayment(3, 99, 5), ALICE));

        assertThatThrownBy(() -> storage.execute(1, Phase.SINGLE)).isInstanceOf(StorageException.class);

        assertThat(storage.account(3)).as("the first delta was not kept").contains(new AccountState(3, S, C));
        assertThat(storage.logEntry(1, Phase.SINGLE).orElseThrow().status()).isEqualTo(EntryStatus.COMMITTED);
        assertThat(storage.lastAppliedSeq()).isZero();
        assertThat(storage.clientSession(ALICE.clientId())).isEmpty();
        storage.reopen();
        storage.assertSameState("after a restart", CLIENTS);
    }

    @Test
    @DisplayName("cross-shard rows: the 'P' holds and moves the cursor, its 'C' applies and writes the session, an 'A' applies nothing")
    void prepareCommitAbort() {
        TxnId committed = txn();
        TxnId aborted = txn();
        commit(1, Phase.PREPARE, prepare(committed, ALICE));
        commit(2, Phase.PREPARE, prepare(aborted, BOB));
        storage.execute(1, Phase.PREPARE);
        storage.execute(2, Phase.PREPARE);
        assertThat(storage.account(3)).as("held, not applied").contains(new AccountState(3, S, C));
        assertThat(storage.clientSession(ALICE.clientId())).as("undecided").isEmpty();

        commit(1, Phase.COMMIT, outcome(committed, ALICE));
        assertThat(storage.executedOutcome(committed)).as("committed, not yet executed").isEmpty();
        storage.execute(1, Phase.COMMIT);
        commit(2, Phase.ABORT, outcome(aborted, BOB));
        storage.execute(2, Phase.ABORT);

        assertThat(storage.account(3)).contains(new AccountState(3, S, C - 6));
        assertThat(storage.lastAppliedSeq()).as("outcomes share their 'P''s seq").isEqualTo(2);
        assertThat(storage.clientSession(ALICE.clientId())).isPresent();
        assertThat(storage.clientSession(BOB.clientId())).as("free to retry the same timestamp").isEmpty();
        assertThat(storage.executedOutcome(committed)).contains(Phase.COMMIT);
        assertThat(storage.executedOutcome(aborted)).contains(Phase.ABORT);
        assertThat(storage.executedOutcome(txn())).isEmpty();
        storage.reopen();
        storage.assertSameState("after a restart", CLIENTS);
    }

    @Test
    @DisplayName("5.1: awaitingOutcome keeps an executed 'P' until its 'C' or 'A' has EXECUTED - an ACCEPTED or COMMITTED outcome is not enough")
    void awaitingOutcome() {
        TxnId open = txn();
        TxnId voted = txn();
        TxnId decided = txn();
        TxnId committed = txn();
        TxnId aborted = txn();
        commit(1, Phase.PREPARE, prepare(open, null));
        commit(2, Phase.SINGLE, deposit(5, 1, ALICE));
        // No SmallBank 'P' holds two of one cluster's accounts, but the contract does not
        // depend on that, and this pins "ascending" on both engines.
        commit(3, Phase.PREPARE, prepareOn(voted, 6, 4));
        commit(4, Phase.PREPARE, prepareOn(decided, 2));
        commit(5, Phase.PREPARE, prepareOn(committed, 7));
        commit(6, Phase.PREPARE, prepareOn(aborted, 8));
        commit(7, Phase.PREPARE, prepareOn(txn(), 9));
        for (long seq = 1; seq <= 6; seq++) {
            storage.execute(seq, seq == 2 ? Phase.SINGLE : Phase.PREPARE);
        }
        storage.accept(3, Phase.COMMIT, B1, outcome(voted, null));
        commit(4, Phase.COMMIT, outcome(decided, null));
        commit(5, Phase.COMMIT, outcome(committed, null));
        storage.execute(5, Phase.COMMIT);
        commit(6, Phase.ABORT, outcome(aborted, null));
        storage.execute(6, Phase.ABORT);

        assertThat(storage.awaitingOutcome())
                .as("1: no outcome row; 3: its 'C' only ACCEPTED; 4: its 'C' COMMITTED, not applied."
                        + " Not 2 ('N'), 5 and 6 (outcome executed), or 7 ('P' not executed yet)")
                .containsExactly(entry(1L, List.of(3)), entry(3L, List.of(4, 6)), entry(4L, List.of(2)));
        storage.reopen();
        storage.assertSameState("after a restart", CLIENTS);

        storage.execute(4, Phase.COMMIT);
        assertThat(storage.awaitingOutcome()).containsOnlyKeys(1L, 3L);
        storage.execute(7, Phase.PREPARE);
        assertThat(storage.awaitingOutcome()).containsOnlyKeys(1L, 3L, 7L);
        storage.reopen();
        storage.assertSameState("after a second restart", CLIENTS);
    }

    @Test
    @DisplayName("an outcome whose 'P' has not executed, or is another transaction's, throws and changes nothing")
    void outcomeNeedsItsOwnExecutedPrepare() {
        TxnId txn = txn();
        commit(1, Phase.PREPARE, prepare(txn, null));
        commit(1, Phase.COMMIT, outcome(txn, null));
        assertThatThrownBy(() -> storage.execute(1, Phase.COMMIT)).isInstanceOf(StorageException.class);

        storage.execute(1, Phase.PREPARE);
        commit(2, Phase.PREPARE, prepare(txn(), null));
        storage.execute(2, Phase.PREPARE);
        commit(2, Phase.ABORT, outcome(txn, null));
        assertThatThrownBy(() -> storage.execute(2, Phase.ABORT)).isInstanceOf(StorageException.class);

        assertThat(storage.logEntry(1, Phase.COMMIT).orElseThrow().status()).isEqualTo(EntryStatus.COMMITTED);
        assertThat(storage.account(3)).contains(new AccountState(3, S, C));
        storage.reopen();
        storage.assertSameState("after a restart", CLIENTS);
    }

    @Test
    @DisplayName("an older request executing after a newer one (a client gave up on it and moved on) still applies, but the session stays with the newer")
    void sessionNeverGoesBack() {
        ClientRef newer = new ClientRef(ALICE.clientId(), 5);
        ClientRef older = new ClientRef(ALICE.clientId(), 3);
        commit(1, Phase.SINGLE, deposit(3, 5, newer));
        commit(2, Phase.SINGLE, overdraft(4, 25, older));
        storage.execute(1, Phase.SINGLE);

        assertThat(storage.execute(2, Phase.SINGLE)).as("not refused: it was decided").isTrue();

        assertThat(storage.account(4)).contains(new AccountState(4, S, C - 25 - PENALTY));
        assertThat(storage.clientSession(ALICE.clientId()))
                .as("lowered, a retry of the newer request would run again")
                .contains(new ClientSession(ALICE.clientId(), 5, false));
        assertThat(storage.lastAppliedSeq()).isEqualTo(2);
        storage.reopen();
        storage.assertSameState("after a restart", CLIENTS);
    }

    @Test
    @DisplayName("SQLite only: a file whose node_state row is gone refuses to open - a node that lost its promise must not come back as a fresh one")
    void missingNodeStateRefusesToOpen() throws SQLException {
        try (Connection connection = DriverManager.getConnection("jdbc:sqlite:" + dir.resolve("n1.db"));
             Statement s = connection.createStatement()) {
            s.execute("DELETE FROM node_state");
        }

        assertThatThrownBy(() -> StorageFactory.open(
                new Config.StorageConfig("sqlite", dir.toString(), "NORMAL", 64, 500), new NodeId(1), CLUSTER))
                .isInstanceOf(StorageException.class)
                .hasMessageContaining("node_state");
    }

    // ---- values -------------------------------------------------------------------

    private void commit(long seq, Phase phase, LogValue value) {
        storage.accept(seq, phase, B1, value);
        storage.markCommitted(seq, phase, B1);
    }

    private TxnId txn() {
        return TxnId.mint(B1, nextTxn++);
    }

    private LogValue deposit(int account, long v, ClientRef client) {
        return client(new ResolvedTxn(txn(), TxnType.DEPOSIT_CHECKING, List.of(AccountDelta.add(account, 0, v)), 0),
                new DepositChecking(account, v), client);
    }

    /** A distinct value for slot {@code seq}, for the tests that only need one. */
    private static LogValue chosen(long seq) {
        return LogValue.internal(ResolvedTxn.noop(TxnId.mint(B2, seq)));
    }

    /** WRITE_CHECK(account, v) with v > S + C: the check clears, and the penalty goes to fees. */
    private LogValue overdraft(int account, long v, ClientRef client) {
        return client(new ResolvedTxn(txn(), TxnType.WRITE_CHECK,
                List.of(AccountDelta.add(account, 0, -(v + PENALTY))), PENALTY), new WriteCheck(account, v), client);
    }

    private LogValue amalgamate(int n1, int n2, ClientRef client) {
        return client(new ResolvedTxn(txn(), TxnType.AMALGAMATE,
                List.of(AccountDelta.set(n1, 0, 0), AccountDelta.add(n2, 0, S + C)), 0), new Amalgamate(n1, n2), client);
    }

    /** The coordinator's half of SEND_PAYMENT(3 -> 50, 6): only N1's delta is this cluster's. */
    private static LogValue prepare(TxnId txn, ClientRef client) {
        ResolvedTxn half = new ResolvedTxn(txn, TxnType.SEND_PAYMENT, List.of(AccountDelta.add(3, 0, -6)), 0);
        return client == null ? LogValue.internal(half) : LogValue.clientTxn(half, new SendPayment(3, 50, 6), client);
    }

    /** A 'P' holding -1 of checking on each of {@code accounts}, in no particular order. */
    private static LogValue prepareOn(TxnId txn, int... accounts) {
        List<AccountDelta> deltas = Arrays.stream(accounts).mapToObj(a -> AccountDelta.add(a, 0, -1)).toList();
        return LogValue.internal(new ResolvedTxn(txn, TxnType.SEND_PAYMENT, deltas, 0));
    }

    /** What TwoPcCoordinator proposes as the outcome: no deltas, the client kept. */
    private static LogValue outcome(TxnId txn, ClientRef client) {
        return new LogValue(new ResolvedTxn(txn, TxnType.SEND_PAYMENT, List.of(), 0), null, client);
    }

    private static LogValue client(ResolvedTxn resolved, Operation op, ClientRef client) {
        return LogValue.clientTxn(resolved, op, client);
    }
}
