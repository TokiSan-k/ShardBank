package io.shardbank.consensus;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.config.Config;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.ResolvedTxn;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.time.ManualClock;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.TimerId;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.Payload;
import io.shardbank.storage.StorageEngine;
import io.shardbank.storage.StorageFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;

import static io.shardbank.consensus.Fixtures.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.groups.Tuple.tuple;

/**
 * ROADMAP 5.1, the restart path (ARCHITECTURE 15.4) on a real SQLite file: a backup's log is
 * written as a crash would leave it, the store is opened again from the file alone, and a new
 * PaxosCore is built over it. The file is what matters here - every write is its own commit,
 * so closing the store leaves exactly what a kill -9 would. A real kill mid-transaction is
 * storage's KillMidExecuteTest.
 *
 * <p>Every account starts at checking = 10, and every 'P' holds -6 for its account.
 */
class PaxosCoreRestartTest {

    private static final Ballot B = ballot(1, N1);
    private static final TxnId T1 = TxnId.mint(B, 0);
    private static final TxnId T2 = TxnId.mint(B, 1);
    private static final TxnId T3 = TxnId.mint(B, 2);

    @TempDir
    Path dir;

    private final ManualClock clock = new ManualClock();
    private StorageEngine storage;

    @AfterEach
    void close() {
        storage.close();
    }

    @Test
    @DisplayName("a restart runs what was committed but not executed, keeps waiting on in-doubt 'P's, and asks for their outcomes")
    void restartReplaysAndKeepsWaiting() {
        storage = open();
        commitAndExecute(1, Phase.PREPARE, prepare(T1, 3));
        storage.accept(1, Phase.COMMIT, B, outcome(T1));               // its outcome: a vote, not yet a decision
        commitAndExecute(2, Phase.SINGLE, deposit(B, 10, 5, 1));
        commitAndExecute(3, Phase.PREPARE, prepare(T2, 7));
        commit(3, Phase.COMMIT, outcome(T2));                           // decided, then the crash
        commit(4, Phase.PREPARE, prepare(T3, 9));
        commit(5, Phase.SINGLE, deposit(B, 11, 3, 1));                  // T1's account
        storage.close();

        storage = open();
        PaxosCore n2 = new PaxosCore(header(N2), fiveNodes(), storage, clock, TIMEOUTS, NO_JITTER);
        List<Action> started = n2.start();

        assertThat(started.getFirst()).as("the timer still comes first")
                .isEqualTo(timer(started, TimerId.Kind.SUSPICION));
        assertThat(storage.lastAppliedSeq()).as("3C and 4P ran; 5N waits for T1's outcome").isEqualTo(4);
        assertThat(checking(7)).as("T2's 'C' applied its 'P''s -6").isEqualTo(4);
        assertThat(checking(9)).as("T3's 'P' only holds").isEqualTo(10);
        assertThat(checking(3)).isEqualTo(10);

        assertThat(sends(deliver(n2, new Payload.Heartbeat(header(N1), B, 5, 0L)), Payload.CatchUpReq.class))
                .extracting(s -> (Payload.CatchUpReq) s.msg())
                .extracting(Payload.CatchUpReq::fromSeq, Payload.CatchUpReq::toSeq)
                .as("the outcomes still in doubt: T1's from before the crash, T3's from the replay - not T2's")
                .containsExactly(tuple(1L, 1L), tuple(4L, 4L));

        deliver(n2, new Payload.Commit(header(N1), B, 1, Phase.COMMIT));

        assertThat(storage.lastAppliedSeq()).isEqualTo(5);
        assertThat(checking(3)).as("T1's -6, then seq 5's +1 - in that order").isEqualTo(5);
    }

    @Test
    @DisplayName("a restart over a fully executed log runs nothing and only arms the timer")
    void settledLogOnlyArmsTheTimer() {
        storage = open();
        commitAndExecute(1, Phase.SINGLE, deposit(B, 10, 5, 1));
        storage.close();

        storage = open();
        PaxosCore n2 = new PaxosCore(header(N2), fiveNodes(), storage, clock, TIMEOUTS, NO_JITTER);

        assertThat(n2.start()).singleElement().isInstanceOf(Action.SetTimer.class);
        assertThat(storage.lastAppliedSeq()).isEqualTo(1);
        assertThat(checking(5)).isEqualTo(11);
    }

    // ---- harness ----------------------------------------------------------------

    private StorageEngine open() {
        StorageEngine store = StorageFactory.open(new Config.StorageConfig("sqlite", dir.toString(), "NORMAL", 64, 500),
                N2, C1);
        store.seedIfEmpty(1, 20, 10, 10);
        return store;
    }

    private void commit(long seq, Phase phase, LogValue value) {
        storage.accept(seq, phase, B, value);
        storage.markCommitted(seq, phase, B);
    }

    private void commitAndExecute(long seq, Phase phase, LogValue value) {
        commit(seq, phase, value);
        storage.execute(seq, phase);
    }

    private static LogValue prepare(TxnId txn, int account) {
        return LogValue.internal(new ResolvedTxn(txn, TxnType.SEND_PAYMENT, List.of(AccountDelta.add(account, 0, -6)), 0));
    }

    private static LogValue outcome(TxnId txn) {
        return LogValue.internal(new ResolvedTxn(txn, TxnType.SEND_PAYMENT, List.of(), 0));
    }

    private static List<Action> deliver(PaxosCore node, Payload msg) {
        return node.onMessageRecieved(N1, msg);
    }

    private long checking(int account) {
        return storage.account(account).orElseThrow().checking();
    }
}
