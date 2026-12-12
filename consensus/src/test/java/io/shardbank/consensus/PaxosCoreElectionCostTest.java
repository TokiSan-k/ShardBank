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
 * ROADMAP 2.8: an election costs the candidate's unfinished tail, not the whole log. The
 * candidate asks from its first unfinished seq, voters answer from there, and the NEW_VIEW
 * proposes only that tail again - except that a 'P' still awaiting its outcome holds the
 * start down, because its 'C' or 'A' goes at the 'P''s seq, behind the cursor.
 */
class PaxosCoreElectionCostTest {

    /** The old leader's ballot: everything already in the logs was proposed under it. */
    private static final Ballot OLD = ballot(1, N5);
    private static final TxnId TXN = TxnId.mint(OLD, 900);

    private final ManualClock clock = new ManualClock();

    @Test
    @DisplayName("a candidate that has executed seqs 1..5 asks from 6, and its NEW_VIEW holds only the tail")
    void candidateAsksFromItsCursor() {
        MemoryStorage storage = seeded();
        executeDeposits(storage, 1, 5);
        PaxosCore n1 = core(N1, storage);

        Payload.Prepare prepare = only(broadcasts(campaign(n1, clock), Payload.Prepare.class));
        assertThat(prepare.fromSeq()).isEqualTo(6);

        // n2 holds the old leader's last row, 7, alone: 6 is a hole nobody can fill.
        n1.onMessageRecieved(N2, new Payload.Promise(header(N2), prepare.ballot(),
                List.of(new AcceptLogEntry(7, Phase.SINGLE, OLD, deposit(OLD, 7, 7, 1)))));
        List<Action> elected = n1.onMessageRecieved(N3, new Payload.Promise(header(N3), prepare.ballot(), List.of()));

        assertThat(only(broadcasts(elected, Payload.NewView.class)).entries())
                .as("no row of 1..5 again, and gap filling starts at 6, not at 1")
                .extracting(AcceptLogEntry::seq, e -> e.value().resolved().type())
                .containsExactly(tuple(6L, TxnType.NOOP), tuple(7L, TxnType.DEPOSIT_CHECKING));
    }

    @Test
    @DisplayName("a voter answers with what it accepted from the PREPARE's fromSeq up, and nothing below")
    void voterAnswersFromFromSeq() {
        MemoryStorage storage = seeded();
        executeDeposits(storage, 1, 5);
        PaxosCore n2 = core(N2, storage);
        clock.advanceMillis(TIMEOUTS.leaseDurationMs() + 1);

        List<Action> promised = n2.onMessageRecieved(N1,
                new Payload.Prepare(header(N1), ballot(2, N1), 4));

        Payload.Promise promise = (Payload.Promise) only(sends(promised, Payload.Promise.class)).msg();
        assertThat(promise.acceptLog()).extracting(AcceptLogEntry::seq).containsExactly(4L, 5L);
    }

    @Test
    @DisplayName("an executed 'P' still awaiting its outcome holds fromSeq at its own seq, behind the cursor")
    void awaitingPrepareHoldsFromSeqDown() {
        MemoryStorage storage = seeded();
        executePrepare(storage);
        executeDeposits(storage, 2, 5);
        PaxosCore n1 = core(N1, storage);

        Payload.Prepare prepare = only(broadcasts(campaign(n1, clock), Payload.Prepare.class));

        assertThat(storage.lastAppliedSeq()).isEqualTo(5);
        assertThat(prepare.fromSeq()).isEqualTo(1);
    }

    /**
     * The trap fromSeq = lastApplied + 1 would fall into. The old leader had TXN's 'C' at seq 1
     * chosen - accepted by n2, n3 and n5 - and died before anyone heard COMMIT. n1 never saw the
     * 'C'; it executed the 'P' and four rows after it. Asked from 6, n2 and n3 would leave the
     * 'C' out, the merge would not carry it, nothing would hand TXN's 'P' to the layer above,
     * and that layer, coordinating TXN, would tell the participant ABORTED beside a chosen 'C'.
     */
    @Test
    @DisplayName("a 'C' chosen behind the candidate's cursor reaches the new leader and executes")
    void chosenOutcomeBehindTheCursorIsRecovered() {
        MemoryStorage s1 = seeded();
        executePrepare(s1);
        executeDeposits(s1, 2, 5);
        PaxosCore n1 = core(N1, s1);
        Recording listener = new Recording();
        n1.setExecutionListener(listener);
        PaxosCore n2 = core(N2, voterHoldingTheCommit());
        PaxosCore n3 = core(N3, voterHoldingTheCommit());

        Payload.Prepare prepare = only(broadcasts(campaign(n1, clock), Payload.Prepare.class));
        n1.onMessageRecieved(N2, promiseFrom(n2, prepare));
        List<Action> elected = n1.onMessageRecieved(N3, promiseFrom(n3, prepare));

        Payload.NewView view = only(broadcasts(elected, Payload.NewView.class));
        assertThat(view.entries()).extracting(AcceptLogEntry::seq, AcceptLogEntry::phase).containsExactly(
                tuple(1L, Phase.PREPARE), tuple(1L, Phase.COMMIT), tuple(2L, Phase.SINGLE),
                tuple(3L, Phase.SINGLE), tuple(4L, Phase.SINGLE), tuple(5L, Phase.SINGLE));
        // From seq 1, so rows n1 has executed are proposed again: they keep their value and
        // EXECUTED status, and are not applied twice.
        assertThat(s1.logEntry(3, Phase.SINGLE).orElseThrow().logValue()).isEqualTo(deposit(OLD, 3, 3, 1));
        assertThat(s1.logEntry(3, Phase.SINGLE).orElseThrow().status()).isEqualTo(EntryStatus.EXECUTED);
        assertThat(s1.account(3).orElseThrow().checking()).isEqualTo(11);
        assertThat(listener.pending).as("TXN is handed to the layer above, 'C' included")
                .extracting(LogEntry::seq, LogEntry::phase)
                .containsExactly(tuple(1L, Phase.PREPARE), tuple(1L, Phase.COMMIT));

        for (NodeId voter : List.of(N2, N3)) {
            n1.onMessageRecieved(voter, new Payload.Accepted(header(voter), view.ballot(), 1, Phase.COMMIT));
        }

        assertThat(s1.logEntry(1, Phase.COMMIT).orElseThrow().status()).isEqualTo(EntryStatus.EXECUTED);
        assertThat(s1.awaitingOutcome()).isEmpty();
    }

    /**
     * A voter running code from before 2.8 ignores the field and sends its whole log. Its
     * stale row at seq 1 - accepted by it alone, under a ballot below the one that chose the
     * value n1 executed there - meets no rival, since n1's own promise starts at 6.
     */
    @Test
    @DisplayName("a row below fromSeq from a voter that sends its whole log takes no part in the merge")
    void rowBelowFromSeqIsIgnored() {
        MemoryStorage storage = seeded();
        executeDeposits(storage, 1, 5);
        PaxosCore n1 = core(N1, storage);
        Ballot older = ballot(1, N4);

        Payload.Prepare prepare = only(broadcasts(campaign(n1, clock), Payload.Prepare.class));
        n1.onMessageRecieved(N2, new Payload.Promise(header(N2), prepare.ballot(),
                List.of(new AcceptLogEntry(1, Phase.SINGLE, older, deposit(older, 0, 9, 99)))));
        List<Action> elected = n1.onMessageRecieved(N3, new Payload.Promise(header(N3), prepare.ballot(), List.of()));

        assertThat(n1.isLeader()).isTrue();
        assertThat(only(broadcasts(elected, Payload.NewView.class)).entries()).isEmpty();
        assertThat(storage.logEntry(1, Phase.SINGLE).orElseThrow().logValue()).isEqualTo(deposit(OLD, 1, 1, 1));
    }

    // ---- harness ----------------------------------------------------------------

    private PaxosCore core(NodeId id, MemoryStorage storage) {
        return new PaxosCore(header(id), fiveNodes(), storage, clock, TIMEOUTS, NO_JITTER);
    }

    private static MemoryStorage seeded() {
        MemoryStorage storage = new MemoryStorage(C1.value());
        storage.seedIfEmpty(1, 100, 10, 10);
        return storage;
    }

    /** Seqs from..to: a deposit of 1 into account seq, chosen under OLD and executed. */
    private static void executeDeposits(MemoryStorage storage, long from, long to) {
        for (long seq = from; seq <= to; seq++) {
            storage.accept(seq, Phase.SINGLE, OLD, deposit(OLD, seq, (int) seq, 1));
            storage.markCommitted(seq, Phase.SINGLE, OLD);
            storage.execute(seq, Phase.SINGLE);
        }
    }

    /** TXN's 'P' at seq 1, chosen under OLD and executed: it now awaits its outcome. */
    private static void executePrepare(MemoryStorage storage) {
        storage.accept(1, Phase.PREPARE, OLD, prepare());
        storage.markCommitted(1, Phase.PREPARE, OLD);
        storage.execute(1, Phase.PREPARE);
    }

    /** A voter that executed the 'P' and accepted TXN's 'C', which nobody has committed yet. */
    private static MemoryStorage voterHoldingTheCommit() {
        MemoryStorage storage = seeded();
        executePrepare(storage);
        storage.accept(1, Phase.COMMIT, OLD, commit());
        return storage;
    }

    /**
     * {@code voter}'s real answer to {@code prepare}. Built before the candidate campaigned,
     * so the promise every node makes at construction (6.1) has run out by now.
     */
    private static Payload.Promise promiseFrom(PaxosCore voter, Payload.Prepare prepare) {
        List<Action> answer = voter.onMessageRecieved(N1, prepare);
        return (Payload.Promise) only(sends(answer, Payload.Promise.class)).msg();
    }

    private static LogValue prepare() {
        return LogValue.internal(new ResolvedTxn(TXN, TxnType.SEND_PAYMENT, List.of(AccountDelta.add(50, 0, -3)), 0));
    }

    private static LogValue commit() {
        return LogValue.internal(new ResolvedTxn(TXN, TxnType.SEND_PAYMENT, List.of(), 0));
    }

    private static final class Recording implements ExecutionListener {
        List<LogEntry> pending;
        @Override public List<Action> onExecuted(long seq, Phase phase, LogValue value) { return List.of(); }
        @Override public void onSteppedDown() {}
        @Override public List<Action> onBecameLeader(List<LogEntry> rows) {
            pending = rows;
            return List.of();
        }
    }
}
