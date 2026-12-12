package io.shardbank.consensus;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.ResolvedTxn;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.time.ManualClock;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.log.AcceptLogEntry;
import io.shardbank.core.types.log.EntryStatus;
import io.shardbank.core.types.log.LogEntry;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.Payload;
import io.shardbank.storage.memory.MemoryStorage;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.shardbank.consensus.Fixtures.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.groups.Tuple.tuple;

/**
 * ROADMAP 4.8 on the consensus side: what a new leader proposes again for a seq that holds
 * a cross-shard transaction (9.4, IN-DOUBT CROSS-SHARD ENTRIES), and what it hands the layer
 * above to take up.
 */
class PaxosCoreInDoubtTest {

    private static final Ballot B1 = ballot(1, N4);
    private static final Ballot B2 = ballot(2, N5);
    private static final Ballot B3 = ballot(3, N4);
    private static final TxnId TXN = TxnId.mint(B1, 0);

    private final MemoryStorage storage = seeded();
    private final ManualClock clock = new ManualClock();
    private final PaxosCore n1 = new PaxosCore(header(N1), fiveNodes(), storage, clock, TIMEOUTS, NO_JITTER);

    @Test
    @DisplayName("a stale 'C' loses to the 'A' accepted under a higher ballot: the NEW_VIEW proposes only the 'A'")
    void staleOutcomeLosesToTheNewerOne() {
        List<Action> elected = electWith(
                List.of(new AcceptLogEntry(1, Phase.PREPARE, B1, prepare()), new AcceptLogEntry(1, Phase.COMMIT, B1, outcome())),
                List.of(new AcceptLogEntry(1, Phase.PREPARE, B2, prepare()), new AcceptLogEntry(1, Phase.ABORT, B2, outcome())));

        assertThat(newView(elected).entries()).extracting(AcceptLogEntry::seq, AcceptLogEntry::phase)
                .containsExactly(tuple(1L, Phase.PREPARE), tuple(1L, Phase.ABORT));
    }

    @Test
    @DisplayName("an 'N' accepted under a higher ballot beats a stale 'P', and the 'P''s outcome goes with it")
    void staleEntryLosesAndTakesItsOutcome() {
        List<Action> elected = electWith(
                List.of(new AcceptLogEntry(1, Phase.PREPARE, B1, prepare()), new AcceptLogEntry(1, Phase.COMMIT, B1, outcome())),
                List.of(new AcceptLogEntry(1, Phase.SINGLE, B2, deposit(B2, 0, 7, 1))));

        assertThat(newView(elected).entries()).extracting(AcceptLogEntry::seq, AcceptLogEntry::phase)
                .containsExactly(tuple(1L, Phase.SINGLE));
    }

    /**
     * Bench run 4, c2 seq 2188 (ROADMAP 7.4). TXN's 'P' was accepted by n2 alone and lost its
     * seq to OTHER's, accepted by n3 under a higher ballot - but n3 had also accepted TXN's
     * 'A', proposed by a leader recovering TXN before its 'P' was chosen. The old merge kept
     * that 'A' because SOME 'P' survived at the seq; every replica then committed OTHER's 'P'
     * beside TXN's 'A', and none could execute past it.
     */
    @Test
    @DisplayName("an outcome whose 'P' lost the seq to another transaction's decides nothing: the NEW_VIEW drops it")
    void outcomeBesideAnotherTransactionsPrepareIsDropped() {
        TxnId other = TxnId.mint(B2, 0);
        List<Action> elected = electWith(
                List.of(new AcceptLogEntry(1, Phase.PREPARE, B1, prepare())),
                List.of(new AcceptLogEntry(1, Phase.PREPARE, B2, prepare(other)),
                        new AcceptLogEntry(1, Phase.ABORT, B3, outcome())));

        assertThat(newView(elected).entries())
                .extracting(AcceptLogEntry::seq, AcceptLogEntry::phase, e -> e.value().resolved().txnId())
                .containsExactly(tuple(1L, Phase.PREPARE, other));
    }

    @Test
    @DisplayName("the layer above gets every row still to run: an executed 'P' awaiting its outcome, and all above the cursor")
    void pendingHandedToTheListener() {
        storage.accept(1, Phase.PREPARE, B1, prepare());
        storage.markCommitted(1, Phase.PREPARE, B1);
        storage.execute(1, Phase.PREPARE);
        storage.accept(2, Phase.SINGLE, B1, deposit(B1, 1, 7, 1));
        storage.markCommitted(2, Phase.SINGLE, B1);
        storage.execute(2, Phase.SINGLE);
        PaxosCore restarted = new PaxosCore(header(N1), fiveNodes(), storage, clock, TIMEOUTS, NO_JITTER);
        Recording listener = new Recording();
        restarted.setExecutionListener(listener);

        electWith(restarted, List.of(new AcceptLogEntry(3, Phase.SINGLE, B1, deposit(B1, 2, 8, 1))), List.of());

        assertThat(listener.pending).extracting(LogEntry::seq, LogEntry::phase, LogEntry::status).containsExactly(
                tuple(1L, Phase.PREPARE, EntryStatus.EXECUTED),
                tuple(3L, Phase.SINGLE, EntryStatus.ACCEPTED));
    }

    // ---- harness ----------------------------------------------------------------

    private static final class Recording implements ExecutionListener {
        List<LogEntry> pending;
        @Override public List<Action> onExecuted(long seq, Phase phase, LogValue value) { return List.of(); }
        @Override public void onSteppedDown() {}
        @Override public List<Action> onBecameLeader(List<LogEntry> rows) {
            pending = rows;
            return List.of();
        }
    }

    private static MemoryStorage seeded() {
        MemoryStorage storage = new MemoryStorage(C1.value());
        storage.seedIfEmpty(1, 100, 10, 10);
        return storage;
    }

    private List<Action> electWith(List<AcceptLogEntry> n2Log, List<AcceptLogEntry> n3Log) {
        return electWith(n1, n2Log, n3Log);
    }

    /** {@code core} campaigns and wins with n2's and n3's promises, reporting these logs. */
    private List<Action> electWith(PaxosCore core, List<AcceptLogEntry> n2Log, List<AcceptLogEntry> n3Log) {
        Ballot b = only(broadcasts(campaign(core, clock), Payload.Prepare.class)).ballot();
        core.onMessageRecieved(N2, new Payload.Promise(header(N2), b, n2Log));
        List<Action> elected = core.onMessageRecieved(N3, new Payload.Promise(header(N3), b, n3Log));
        assertThat(core.isLeader()).isTrue();
        return elected;
    }

    private static Payload.NewView newView(List<Action> actions) {
        return only(broadcasts(actions, Payload.NewView.class));
    }

    private static LogValue prepare() {
        return prepare(TXN);
    }

    private static LogValue prepare(TxnId txn) {
        return LogValue.internal(new ResolvedTxn(txn, TxnType.SEND_PAYMENT, List.of(AccountDelta.add(5, 0, -3)), 0));
    }

    private static LogValue outcome() {
        return LogValue.internal(new ResolvedTxn(TXN, TxnType.SEND_PAYMENT, List.of(), 0));
    }
}
