package io.shardbank.consensus;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.ResolvedTxn;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.time.ManualClock;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.TimerId;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.core.types.message.Payload;
import io.shardbank.storage.memory.MemoryStorage;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.function.Supplier;

import static io.shardbank.consensus.Fixtures.*;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * ROADMAP 6.3 inside PaxosCore: when may ANY node - a backup included - answer a SESSION read
 * from its own state? Once it has executed as far as the client's token: the cursor at or past
 * it, and no 'P' at or below it on the account still waiting for the 'C' that applies its
 * deltas (apply-at-commit, ARCHITECTURE 11.2). Mostly from backup n2's side, fed ACCEPTs and
 * COMMITs from leader n1. Every account starts at checking = 10; the 'P' holds -6 for account 3.
 */
class PaxosCoreSessionReadTest {

    private static final Ballot B = ballot(1, N1);
    private static final TxnId TXN = TxnId.mint(B, 0);

    private final MemoryStorage storage = seeded();
    private final ManualClock clock = new ManualClock();
    private final PaxosCore n2 = new PaxosCore(header(N2), fiveNodes(), storage, clock, TIMEOUTS, NO_JITTER);
    private int nextClient = 1;

    @Test
    @DisplayName("a replica that has executed as far as the token answers at once - and token 0, a client that has seen nothing, is answered anywhere")
    void caughtUpAnswersAtOnce() {
        assertThat(checkings(n2.sessionRead(3, 0, read(storage, 3)))).as("nothing executed, nothing needed").containsExactly(10L);

        accept(1, Phase.SINGLE, deposit(B, 1, 3, 5));
        commit(1, Phase.SINGLE);

        assertThat(checkings(n2.sessionRead(3, 1, read(storage, 3)))).containsExactly(15L);
        assertThat(n2.waitingSessionReadCount()).isZero();
    }

    @Test
    @DisplayName("a replica behind the token answers nothing yet, and answers once execution reaches it - with the state as it is then")
    void behindWaitsForTheCursor() {
        assertThat(n2.sessionRead(3, 2, read(storage, 3))).isEmpty();
        assertThat(n2.waitingSessionReadCount()).isEqualTo(1);

        accept(1, Phase.SINGLE, deposit(B, 1, 3, 5));
        assertThat(checkings(commit(1, Phase.SINGLE))).as("seq 1 is not 2").isEmpty();
        accept(2, Phase.SINGLE, deposit(B, 2, 3, 1));

        assertThat(checkings(commit(2, Phase.SINGLE))).as("both deposits").containsExactly(16L);
        assertThat(n2.waitingSessionReadCount()).isZero();
    }

    @Test
    @DisplayName("apply-at-commit: past a 'P' on the account, the cursor alone is not enough - the read waits for the 'C' that applies it")
    void outcomeBehindTheCursor() {
        accept(1, Phase.PREPARE, prepare(TXN));
        commit(1, Phase.PREPARE);
        accept(2, Phase.SINGLE, deposit(B, 1, 5, 1));
        commit(2, Phase.SINGLE);
        assertThat(storage.lastAppliedSeq()).isEqualTo(2);

        assertThat(n2.hasExecutedThrough(5, 2)).as("account 5 has nothing open").isTrue();
        assertThat(n2.hasExecutedThrough(3, 2)).as("account 3's 'C'(1) has not run, though the cursor is past 1").isFalse();
        assertThat(n2.sessionRead(3, 2, read(storage, 3))).isEmpty();

        accept(1, Phase.COMMIT, outcome(TXN));
        assertThat(checkings(commit(1, Phase.COMMIT))).as("the payment the 'C' applied").containsExactly(4L);
    }

    @Test
    @DisplayName("a 'P' above the token is not waited for: no reply a client with that token has had could show its outcome")
    void laterPrepareIsNotWaitedFor() {
        accept(1, Phase.SINGLE, deposit(B, 1, 3, 5));
        commit(1, Phase.SINGLE);
        accept(2, Phase.PREPARE, prepare(TxnId.mint(B, 2)));
        commit(2, Phase.PREPARE);

        assertThat(checkings(n2.sessionRead(3, 1, read(storage, 3)))).containsExactly(15L);
        assertThat(n2.hasExecutedThrough(3, 2)).as("with a token at the 'P', it would wait").isFalse();
    }

    @Test
    @DisplayName("a waiting read is dropped after clientRequestMs - when another arrives, or on the suspicion timer every node runs")
    void waitersExpire() {
        Action.SetTimer suspicion = timer(n2.start(), TimerId.Kind.SUSPICION);
        n2.sessionRead(3, 5, read(storage, 3));

        clock.advanceMillis(TIMEOUTS.clientRequestMs() + 1);
        n2.sessionRead(3, 5, read(storage, 3));
        assertThat(n2.waitingSessionReadCount()).as("the first has gone, the second waits").isEqualTo(1);

        clock.advanceMillis(TIMEOUTS.clientRequestMs() + 1);
        n2.onTimer(suspicion.timer());
        assertThat(n2.waitingSessionReadCount()).isZero();
    }

    @Test
    @DisplayName("unlike a parked LINEARIZABLE read, a waiting SESSION read survives a step-down: any replica may answer it")
    void survivesSteppingDown() {
        PaxosCore n1 = new PaxosCore(header(N1), fiveNodes(), seeded(), clock, TIMEOUTS, NO_JITTER);
        Ballot b = lead(n1);
        assertThat(n1.linearizableRead(() -> List.of())).as("just elected: no lease yet").isEmpty();
        assertThat(n1.sessionRead(3, 1, () -> List.of())).as("nothing executed yet").isEmpty();

        n1.onMessageRecieved(N2, new Payload.Prepare(header(N2), Ballot.next(b, N2), Payload.Prepare.WHOLE_LOG));

        assertThat(n1.isLeader()).isFalse();
        assertThat(n1.parkedReadCount()).isZero();
        assertThat(n1.waitingSessionReadCount()).isEqualTo(1);
    }

    @Test
    @DisplayName("the leader's reply to an 'N' row names the seq it executed at, for the client's session token")
    void writeReplyNamesItsSeq() {
        PaxosCore n1 = new PaxosCore(header(N1), fiveNodes(), seeded(), clock, TIMEOUTS, NO_JITTER);
        Ballot b = lead(n1);
        long seq = only(broadcasts(n1.propose(Phase.SINGLE, deposit(b, 0, 5, 1)), Payload.Accept.class)).seq();

        n1.onMessageRecieved(N2, new Payload.Accepted(header(N2), b, seq, Phase.SINGLE));
        List<Action> executed = n1.onMessageRecieved(N3, new Payload.Accepted(header(N3), b, seq, Phase.SINGLE));

        ClientReply reply = only(executed.stream().filter(a -> a instanceof Action.ReplyToClient)
                .map(a -> ((Action.ReplyToClient) a).reply()).toList());
        assertThat(reply.seen()).containsExactly(java.util.Map.entry(C1, seq));
    }

    // ---- harness ----------------------------------------------------------------

    private static MemoryStorage seeded() {
        MemoryStorage storage = new MemoryStorage(C1.value());
        storage.seedIfEmpty(1, 100, 10, 10);
        return storage;
    }

    /** What TxnCore hands in: reads the row when it RUNS, and replies with it. */
    private Supplier<List<Action>> read(MemoryStorage from, int account) {
        ClientRef client = new ClientRef(nextClient++, 1);
        return () -> List.of(new Action.ReplyToClient(new ClientReply(client, Outcome.COMMITTED, null, null, false,
                from.account(account).orElseThrow())));
    }

    /** The checking balance of every read that ran among {@code actions}. */
    private static List<Long> checkings(List<Action> actions) {
        return actions.stream()
                .filter(a -> a instanceof Action.ReplyToClient r && r.reply().balance() != null)
                .map(a -> ((Action.ReplyToClient) a).reply().balance().checking())
                .toList();
    }

    /** The coordinator's half of a SEND_PAYMENT out of account 3. */
    private static LogValue prepare(TxnId txn) {
        return LogValue.internal(new ResolvedTxn(txn, TxnType.SEND_PAYMENT, List.of(AccountDelta.add(3, 0, -6)), 0));
    }

    private static LogValue outcome(TxnId txn) {
        return LogValue.internal(new ResolvedTxn(txn, TxnType.SEND_PAYMENT, List.of(), 0));
    }

    private void accept(long seq, Phase phase, LogValue value) {
        n2.onMessageRecieved(N1, new Payload.Accept(header(N1), B, seq, phase, value));
    }

    private List<Action> commit(long seq, Phase phase) {
        return n2.onMessageRecieved(N1, new Payload.Commit(header(N1), B, seq, phase));
    }

    /** n1 campaigns and wins with n2's and n3's promises: 3 of 5. */
    private Ballot lead(PaxosCore n1) {
        Ballot b = only(broadcasts(campaign(n1, clock), Payload.Prepare.class)).ballot();
        n1.onMessageRecieved(N2, new Payload.Promise(header(N2), b, List.of()));
        n1.onMessageRecieved(N3, new Payload.Promise(header(N3), b, List.of()));
        return b;
    }
}
