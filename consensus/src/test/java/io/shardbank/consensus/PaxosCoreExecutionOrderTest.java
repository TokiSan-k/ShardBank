package io.shardbank.consensus;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.ResolvedTxn;
import io.shardbank.core.op.SendPayment;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.time.ManualClock;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.log.AcceptLogEntry;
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
 * ROADMAP 4.4: how a log holding 'N', 'P', 'C' and 'A' rows executes. Mostly from a backup's
 * side, fed ACCEPTs and COMMITs from leader n1 in whatever order a lossy network delivers
 * them. Every account starts at checking = 10, and the 'P' always holds -6 for account 3.
 */
class PaxosCoreExecutionOrderTest {

    private static final Ballot B = ballot(1, N1);
    private static final TxnId TXN = TxnId.mint(B, 0);

    private final MemoryStorage storage = seeded();
    private final ManualClock clock = new ManualClock();
    private final PaxosCore n2 = new PaxosCore(header(N2), fiveNodes(), storage, clock, TIMEOUTS, NO_JITTER);

    @Test
    @DisplayName("the cursor runs whichever of 'N' or 'P' the next seq holds")
    void mixedLog() {
        accept(1, Phase.PREPARE, prepare(TXN));
        accept(2, Phase.SINGLE, deposit(B, 1, 5, 1));
        commit(2, Phase.SINGLE);
        assertThat(storage.lastAppliedSeq()).as("seq 2 waits for seq 1").isZero();

        commit(1, Phase.PREPARE);

        assertThat(storage.lastAppliedSeq()).isEqualTo(2);
        assertThat(checking(3)).as("a 'P' only holds its deltas").isEqualTo(10);
        assertThat(checking(5)).as("an unrelated entry does not wait for the outcome").isEqualTo(11);
    }

    @Test
    @DisplayName("a 'C' runs once committed, although the cursor has passed its seq")
    void commitBehindTheCursor() {
        accept(1, Phase.PREPARE, prepare(TXN));
        commit(1, Phase.PREPARE);
        accept(2, Phase.SINGLE, deposit(B, 1, 5, 1));
        commit(2, Phase.SINGLE);

        accept(1, Phase.COMMIT, outcome(TXN));
        commit(1, Phase.COMMIT);

        assertThat(checking(3)).isEqualTo(4);
        assertThat(storage.lastAppliedSeq()).isEqualTo(2);
    }

    @Test
    @DisplayName("an entry on a 'P''s account waits for the 'C', so the backup applies them in the leader's order")
    void conflictingEntryWaitsForTheCommit() {
        accept(1, Phase.PREPARE, prepare(TXN));
        commit(1, Phase.PREPARE);
        accept(2, Phase.SINGLE, deposit(B, 1, 3, 1));
        commit(2, Phase.SINGLE);

        assertThat(storage.lastAppliedSeq()).as("blocked behind the outcome").isEqualTo(1);
        assertThat(checking(3)).isEqualTo(10);

        accept(1, Phase.COMMIT, outcome(TXN));
        commit(1, Phase.COMMIT);

        assertThat(storage.lastAppliedSeq()).isEqualTo(2);
        assertThat(checking(3)).isEqualTo(5);
    }

    @Test
    @DisplayName("AMALGAMATE's set(N1, 0, 0) and a later deposit end where the leader's did: set first, then +1")
    void absoluteDeltaKeepsTheLeadersOrder() {
        LogValue amalgamate = LogValue.internal(new ResolvedTxn(TXN, TxnType.AMALGAMATE,
                List.of(AccountDelta.set(3, 0, 0)), 0));
        accept(1, Phase.PREPARE, amalgamate);
        commit(1, Phase.PREPARE);
        accept(2, Phase.SINGLE, deposit(B, 1, 3, 1));
        commit(2, Phase.SINGLE);

        accept(1, Phase.COMMIT, LogValue.internal(new ResolvedTxn(TXN, TxnType.AMALGAMATE, List.of(), 0)));
        commit(1, Phase.COMMIT);

        assertThat(checking(3)).as("deposit first, then the set, would leave 0").isEqualTo(1);
    }

    @Test
    @DisplayName("an 'A' unblocks the waiting entry too, and the 'P''s deltas are never applied")
    void conflictingEntryWaitsForTheAbort() {
        accept(1, Phase.PREPARE, prepare(TXN));
        commit(1, Phase.PREPARE);
        accept(2, Phase.SINGLE, deposit(B, 1, 3, 1));
        commit(2, Phase.SINGLE);

        accept(1, Phase.ABORT, outcome(TXN));
        commit(1, Phase.ABORT);

        assertThat(storage.lastAppliedSeq()).isEqualTo(2);
        assertThat(checking(3)).isEqualTo(11);
    }

    @Test
    @DisplayName("a backup that is behind replays 'P', its outcome, then the next seq")
    void laggingBackupReplaysInOrder() {
        accept(1, Phase.PREPARE, prepare(TXN));
        accept(1, Phase.COMMIT, outcome(TXN));
        accept(2, Phase.SINGLE, deposit(B, 1, 3, 1));
        commit(2, Phase.SINGLE);
        commit(1, Phase.COMMIT);
        assertThat(storage.lastAppliedSeq()).as("nothing yet: seq 1's 'P' is not committed").isZero();

        commit(1, Phase.PREPARE);

        assertThat(storage.lastAppliedSeq()).isEqualTo(2);
        assertThat(checking(3)).isEqualTo(5);
    }

    @Test
    @DisplayName("a COMMIT for a 'C' it never accepted asks for that seq alone, and the answer runs it")
    void missedCommitIsCaughtUp() {
        accept(1, Phase.PREPARE, prepare(TXN));
        commit(1, Phase.PREPARE);
        accept(2, Phase.SINGLE, deposit(B, 1, 5, 1));
        commit(2, Phase.SINGLE);

        List<Action> asked = commit(1, Phase.COMMIT);

        Payload.CatchUpReq req = (Payload.CatchUpReq) only(sends(asked, Payload.CatchUpReq.class)).msg();
        assertThat(req.fromSeq()).isEqualTo(1);
        assertThat(req.toSeq()).isEqualTo(1);

        n2.onMessageRecieved(N1, new Payload.CatchUpResp(header(N1), List.of(
                new AcceptLogEntry(1, Phase.PREPARE, B, prepare(TXN)),
                new AcceptLogEntry(1, Phase.COMMIT, B, outcome(TXN)))));

        assertThat(checking(3)).isEqualTo(4);
    }

    @Test
    @DisplayName("while a 'P' awaits its outcome, every heartbeat asks for its seq; once it has run, none does")
    void heartbeatAsksForAwaitedOutcomes() {
        accept(1, Phase.PREPARE, prepare(TXN));
        commit(1, Phase.PREPARE);

        List<Action> first = heartbeat(1);
        assertThat(sends(first, Payload.CatchUpReq.class)).extracting(s -> (Payload.CatchUpReq) s.msg())
                .extracting(Payload.CatchUpReq::fromSeq, Payload.CatchUpReq::toSeq)
                .containsExactly(tuple(1L, 1L));

        accept(1, Phase.COMMIT, outcome(TXN));
        commit(1, Phase.COMMIT);

        assertThat(sends(heartbeat(1), Payload.CatchUpReq.class)).isEmpty();
    }

    @Test
    @DisplayName("a restarted node still waits for an outcome its 'P' executed before the restart")
    void restartKeepsWaiting() {
        accept(1, Phase.PREPARE, prepare(TXN));
        commit(1, Phase.PREPARE);
        PaxosCore restarted = new PaxosCore(header(N2), fiveNodes(), storage, clock, TIMEOUTS, NO_JITTER);

        deliver(restarted, new Payload.Accept(header(N1), B, 2, Phase.SINGLE, deposit(B, 1, 3, 1)));
        deliver(restarted, new Payload.Commit(header(N1), B, 2, Phase.SINGLE));
        assertThat(storage.lastAppliedSeq()).isEqualTo(1);

        deliver(restarted, new Payload.Accept(header(N1), B, 1, Phase.COMMIT, outcome(TXN)));
        deliver(restarted, new Payload.Commit(header(N1), B, 1, Phase.COMMIT));

        assertThat(storage.lastAppliedSeq()).isEqualTo(2);
        assertThat(checking(3)).isEqualTo(5);
    }

    @Test
    @DisplayName("the leader answers a client for an 'N' row, never for the 'P' that carries one")
    void leaderRepliesOnlyForSingleRows() {
        MemoryStorage leaderStorage = seeded();
        PaxosCore n1 = new PaxosCore(header(N1), fiveNodes(), leaderStorage, clock, TIMEOUTS, NO_JITTER);
        Ballot b = lead(n1);
        ClientRef client = new ClientRef(9, 1);
        ResolvedTxn half = new ResolvedTxn(n1.mintTxnId(), TxnType.SEND_PAYMENT, List.of(AccountDelta.add(3, 0, -6)), 0);

        long p = only(broadcasts(n1.propose(Phase.PREPARE, LogValue.clientTxn(half, new SendPayment(3, 50, 6), client)),
                Payload.Accept.class)).seq();
        assertThat(replies(quorum(n1, b, p, Phase.PREPARE))).isEmpty();

        long n = only(broadcasts(n1.propose(Phase.SINGLE, deposit(b, 5, 5, 1)), Payload.Accept.class)).seq();
        assertThat(replies(quorum(n1, b, n, Phase.SINGLE))).hasSize(1);
    }

    // ---- harness ----------------------------------------------------------------

    private static MemoryStorage seeded() {
        MemoryStorage storage = new MemoryStorage(C1.value());
        storage.seedIfEmpty(1, 100, 10, 10);
        return storage;
    }

    /** The coordinator's half of a SEND_PAYMENT out of account 3. */
    private static LogValue prepare(TxnId txn) {
        return LogValue.internal(new ResolvedTxn(txn, TxnType.SEND_PAYMENT, List.of(AccountDelta.add(3, 0, -6)), 0));
    }

    private static LogValue outcome(TxnId txn) {
        return LogValue.internal(new ResolvedTxn(txn, TxnType.SEND_PAYMENT, List.of(), 0));
    }

    private void accept(long seq, Phase phase, LogValue value) {
        deliver(n2, new Payload.Accept(header(N1), B, seq, phase, value));
    }

    private List<Action> commit(long seq, Phase phase) {
        return deliver(n2, new Payload.Commit(header(N1), B, seq, phase));
    }

    private List<Action> heartbeat(long commitIndex) {
        return deliver(n2, new Payload.Heartbeat(header(N1), B, commitIndex, 0L));
    }

    private static List<Action> deliver(PaxosCore node, Payload msg) {
        return node.onMessageRecieved(N1, msg);
    }

    private long checking(int account) {
        return storage.account(account).orElseThrow().checking();
    }

    /** n1 campaigns and wins with n2's and n3's promises: 3 of 5. */
    private Ballot lead(PaxosCore n1) {
        Ballot b = only(broadcasts(campaign(n1, clock), Payload.Prepare.class)).ballot();
        n1.onMessageRecieved(N2, new Payload.Promise(header(N2), b, List.of()));
        n1.onMessageRecieved(N3, new Payload.Promise(header(N3), b, List.of()));
        return b;
    }

    /** n2's and n3's ACCEPTED for the slot: with n1's own, a quorum of 3. */
    private static List<Action> quorum(PaxosCore n1, Ballot b, long seq, Phase phase) {
        n1.onMessageRecieved(N2, new Payload.Accepted(header(N2), b, seq, phase));
        return n1.onMessageRecieved(N3, new Payload.Accepted(header(N3), b, seq, phase));
    }

    private static List<Action> replies(List<Action> actions) {
        return actions.stream().filter(a -> a instanceof Action.ReplyToClient).toList();
    }
}
