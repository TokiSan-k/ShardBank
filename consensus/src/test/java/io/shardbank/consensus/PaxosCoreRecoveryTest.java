package io.shardbank.consensus;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.time.ManualClock;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.TimerId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.AcceptLogEntry;
import io.shardbank.core.types.log.EntryStatus;
import io.shardbank.core.types.log.LogEntry;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.Payload;
import io.shardbank.storage.StorageEngine;
import io.shardbank.storage.memory.MemoryStorage;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static io.shardbank.consensus.Fixtures.*;
import static org.assertj.core.api.Assertions.assertThat;

/** ROADMAP 2.4 and 2.5 against the core alone: feed events, assert actions and storage. */
class PaxosCoreRecoveryTest {

    private final Topology topology = fiveNodes();
    private final ManualClock clock = new ManualClock();

    private PaxosCore core(NodeId id, StorageEngine storage) {
        return new PaxosCore(header(id), topology, storage, clock, TIMEOUTS, NO_JITTER);
    }

    private static MemoryStorage seeded() {
        MemoryStorage storage = new MemoryStorage(1);
        storage.seedIfEmpty(1, 100, 10, 10);
        return storage;
    }

    private static final class RecordingListener implements ExecutionListener {
        final List<LogValue> executed = new ArrayList<>();
        List<LogValue> recovered;
        @Override public List<Action> onExecuted(long seq, Phase phase, LogValue value) {
            executed.add(value);
            return List.of();
        }
        @Override public void onSteppedDown() {}
        @Override public List<Action> onBecameLeader(List<LogEntry> pending) {
            recovered = pending.stream().map(LogEntry::logValue).toList();
            return List.of();
        }
    }

    /** Makes {@code core} leader with n2's and n3's promises, n2 reporting {@code n2Log}. */
    private List<Action> electWith(PaxosCore core, List<AcceptLogEntry> n2Log) {
        Ballot b = only(broadcasts(campaign(core, clock), Payload.Prepare.class)).ballot();
        core.onMessageRecieved(N2, new Payload.Promise(header(N2), b, n2Log));
        return core.onMessageRecieved(N3, new Payload.Promise(header(N3), b, List.of()));
    }

    private static Payload.Accepted accepted(NodeId from, Ballot b, long seq) {
        return new Payload.Accepted(header(from), b, seq, Phase.SINGLE);
    }

    // =========================================================================
    @Nested
    @DisplayName("2.4 follower: NEW_VIEW")
    class FollowerSide {

        @Test
        @DisplayName("every entry is re-accepted under the view's ballot and acknowledged")
        void reacceptsAndAcks() {
            MemoryStorage storage = seeded();
            Ballot old = ballot(1, N5);
            storage.accept(1, Phase.SINGLE, old, deposit(old, 0, 1, 10));
            PaxosCore n2 = core(N2, storage);
            Ballot b = ballot(3, N1);
            LogValue winner = deposit(ballot(2, N4), 0, 2, 20);

            List<Action> actions = n2.onMessageRecieved(N1, new Payload.NewView(header(N1), b, List.of(
                    new AcceptLogEntry(1, Phase.SINGLE, b, winner),
                    new AcceptLogEntry(2, Phase.SINGLE, b, deposit(old, 1, 3, 30)))));

            assertThat(sends(actions, Payload.Accepted.class)).extracting(Action.Send::to).containsOnly(N1);
            assertThat(sends(actions, Payload.Accepted.class)).extracting(s -> (Payload.Accepted) s.msg())
                    .containsExactly(accepted(N2, b, 1), accepted(N2, b, 2));
            assertThat(storage.logEntry(1, Phase.SINGLE).orElseThrow().logValue())
                    .as("the older ballot's value is replaced").isEqualTo(winner);
            assertThat(storage.logEntry(1, Phase.SINGLE).orElseThrow().ballot()).isEqualTo(b);
            assertThat(storage.promisedBallot()).isEqualTo(b);
        }

        @Test
        @DisplayName("an entry already executed here is acknowledged but not applied again")
        void executedEntryIsAckedOnly() {
            MemoryStorage storage = seeded();
            Ballot old = ballot(1, N5);
            LogValue done = deposit(old, 0, 7, 5);
            storage.accept(1, Phase.SINGLE, old, done);
            storage.markCommitted(1, Phase.SINGLE, old);
            storage.execute(1, Phase.SINGLE);
            PaxosCore n2 = core(N2, storage);
            Ballot b = ballot(3, N1);

            List<Action> actions = n2.onMessageRecieved(N1, new Payload.NewView(header(N1), b,
                    List.of(new AcceptLogEntry(1, Phase.SINGLE, b, done))));
            n2.onMessageRecieved(N1, new Payload.Commit(header(N1), b, 1, Phase.SINGLE));

            assertThat(sends(actions, Payload.Accepted.class)).hasSize(1);
            assertThat(storage.logEntry(1, Phase.SINGLE).orElseThrow().status()).isEqualTo(EntryStatus.EXECUTED);
            assertThat(storage.account(7).orElseThrow().checking()).isEqualTo(15);
        }

        @Test
        @DisplayName("a NEW_VIEW below this node's promise is ignored entirely")
        void staleViewIgnored() {
            MemoryStorage storage = seeded();
            storage.promise(ballot(9, N4));
            PaxosCore n2 = core(N2, storage);
            Ballot b = ballot(3, N1);

            List<Action> actions = n2.onMessageRecieved(N1, new Payload.NewView(header(N1), b,
                    List.of(new AcceptLogEntry(1, Phase.SINGLE, b, deposit(b, 0, 1, 1)))));

            assertThat(actions).isEmpty();
            assertThat(storage.logEntry(1, Phase.SINGLE)).isEmpty();
        }
    }

    // =========================================================================
    @Nested
    @DisplayName("2.4 leader: commit and execute the view")
    class LeaderSide {

        private final Ballot old = ballot(1, N5);
        private final LogValue v1 = deposit(old, 0, 1, 10);
        private final LogValue v2 = deposit(old, 1, 2, 20);

        @Test
        @DisplayName("the layer above is handed exactly the view entries not executed here")
        void listenerGetsUnexecuted() {
            MemoryStorage storage = seeded();
            storage.accept(1, Phase.SINGLE, old, v1);
            storage.markCommitted(1, Phase.SINGLE, old);
            storage.execute(1, Phase.SINGLE);
            PaxosCore n1 = core(N1, storage);
            RecordingListener listener = new RecordingListener();
            n1.setExecutionListener(listener);

            electWith(n1, List.of(new AcceptLogEntry(1, Phase.SINGLE, old, v1),
                    new AcceptLogEntry(2, Phase.SINGLE, old, v2)));

            assertThat(listener.recovered).containsExactly(v2);
        }

        @Test
        @DisplayName("each slot commits at a quorum, and execution waits for the slots before it")
        void commitsAtQuorumExecutesInOrder() {
            MemoryStorage storage = seeded();
            PaxosCore n1 = core(N1, storage);
            RecordingListener listener = new RecordingListener();
            n1.setExecutionListener(listener);
            electWith(n1, List.of(new AcceptLogEntry(1, Phase.SINGLE, old, v1),
                    new AcceptLogEntry(2, Phase.SINGLE, old, v2)));
            Ballot b = n1.currentBallot();

            n1.onMessageRecieved(N2, accepted(N2, b, 2));
            List<Action> second = n1.onMessageRecieved(N3, accepted(N3, b, 2));
            assertThat(only(broadcasts(second, Payload.Commit.class)).seq()).isEqualTo(2L);
            assertThat(listener.executed).as("seq 1 is not decided yet").isEmpty();

            n1.onMessageRecieved(N4, accepted(N4, b, 1));
            List<Action> first = n1.onMessageRecieved(N5, accepted(N5, b, 1));
            assertThat(only(broadcasts(first, Payload.Commit.class)).seq()).isEqualTo(1L);
            assertThat(listener.executed).containsExactly(v1, v2);
            assertThat(storage.lastAppliedSeq()).isEqualTo(2L);

            assertThat(n1.onMessageRecieved(N2, accepted(N2, b, 1)))
                    .as("a late ack never produces a second COMMIT").isEmpty();
        }

        @Test
        @DisplayName("each heartbeat carries the commit index and re-sends undecided slots to the silent peers only")
        void heartbeatResends() {
            PaxosCore n1 = core(N1, seeded());
            Action.SetTimer beat = timer(electWith(n1, List.of()), TimerId.Kind.HEARTBEAT);
            Ballot b = n1.currentBallot();
            LogValue value = deposit(b, 99, 4, 4);
            n1.propose(Phase.SINGLE, value);
            n1.onMessageRecieved(N2, accepted(N2, b, 1));

            List<Action> fired = n1.onTimer(beat.timer());

            assertThat(only(broadcasts(fired, Payload.Heartbeat.class)).commitIndex()).isZero();
            Action.Broadcast resend = (Action.Broadcast) fired.stream()
                    .filter(a -> a instanceof Action.Broadcast c && c.msg() instanceof Payload.Accept)
                    .findFirst().orElseThrow();
            assertThat(resend.to()).containsExactly(N3, N4, N5);
            assertThat(((Payload.Accept) resend.msg()).value()).isEqualTo(value);

            n1.onMessageRecieved(N3, accepted(N3, b, 1));
            List<Action> next = n1.onTimer(timer(fired, TimerId.Kind.HEARTBEAT).timer());
            assertThat(broadcasts(next, Payload.Accept.class)).as("decided: nothing left to resend").isEmpty();
            assertThat(only(broadcasts(next, Payload.Heartbeat.class)).commitIndex()).isEqualTo(1L);
        }
    }

    // =========================================================================
    @Nested
    @DisplayName("2.5 catch-up")
    class CatchUp {

        private final Ballot b = ballot(2, N1);

        /** n1's heartbeat under b. sentAt is only echoed back, so any value will do. */
        private Payload.Heartbeat heartbeat(long commitIndex) {
            return new Payload.Heartbeat(header(N1), b, commitIndex, 0L);
        }

        @Test
        @DisplayName("a COMMIT this node cannot apply asks its sender for the hole - once, not per COMMIT")
        void failedCommitAsksOnce() {
            PaxosCore n2 = core(N2, seeded());

            List<Action> first = n2.onMessageRecieved(N1, new Payload.Commit(header(N1), b, 3, Phase.SINGLE));
            List<Action> second = n2.onMessageRecieved(N1, new Payload.Commit(header(N1), b, 2, Phase.SINGLE));

            Action.Send ask = only(sends(first, Payload.CatchUpReq.class));
            assertThat(ask.to()).isEqualTo(N1);
            assertThat(ask.msg()).isEqualTo(new Payload.CatchUpReq(header(N2), 1, 3));
            assertThat(second).as("already asked for everything up to 3").isEmpty();
        }

        @Test
        @DisplayName("a heartbeat asks only when this node is behind AND has not moved since the last one")
        void heartbeatAsksWhenStalled() {
            MemoryStorage storage = seeded();
            PaxosCore n2 = core(N2, storage);

            List<Action> stalled = n2.onMessageRecieved(N1, heartbeat(5));
            assertThat(only(sends(stalled, Payload.CatchUpReq.class)).msg())
                    .isEqualTo(new Payload.CatchUpReq(header(N2), 1, 5));

            // Executes seq 1 before the next heartbeat: moving, so no request.
            storage.accept(1, Phase.SINGLE, b, deposit(b, 0, 1, 1));
            n2.onMessageRecieved(N1, new Payload.Commit(header(N1), b, 1, Phase.SINGLE));
            assertThat(ignoringAcks(n2.onMessageRecieved(N1, heartbeat(5)))).isEmpty();

            // Nothing new since: stalled again, and it asks from where it now is.
            assertThat(only(sends(n2.onMessageRecieved(N1, heartbeat(5)),
                    Payload.CatchUpReq.class)).msg()).isEqualTo(new Payload.CatchUpReq(header(N2), 2, 5));

            // Up to date: nothing to ask for.
            assertThat(ignoringAcks(core(N3, seeded()).onMessageRecieved(N1, heartbeat(0)))).isEmpty();
        }

        @Test
        @DisplayName("the answer holds decided slots only, capped at one chunk")
        void answerIsDecidedOnly() {
            MemoryStorage storage = seeded();
            storage.accept(1, Phase.SINGLE, b, deposit(b, 0, 1, 1));
            storage.accept(2, Phase.SINGLE, b, deposit(b, 1, 2, 2));
            storage.accept(3, Phase.SINGLE, b, deposit(b, 2, 3, 3));
            storage.markCommitted(1, Phase.SINGLE, b);
            storage.execute(1, Phase.SINGLE);
            storage.markCommitted(2, Phase.SINGLE, b);
            PaxosCore n1 = core(N1, storage);

            List<Action> actions = n1.onMessageRecieved(N4, new Payload.CatchUpReq(header(N4), 1, 10_000));

            Payload.CatchUpResp resp = (Payload.CatchUpResp) only(sends(actions, Payload.CatchUpResp.class)).msg();
            assertThat(resp.entries()).extracting(AcceptLogEntry::seq).containsExactly(1L, 2L);
        }

        @Test
        @DisplayName("an answer is installed as decided, overrides a losing vote, executes, and moves no promise")
        void answerIsInstalled() {
            MemoryStorage storage = seeded();
            Ballot loser = ballot(1, N5);
            storage.accept(1, Phase.SINGLE, loser, deposit(loser, 0, 9, 999));
            storage.promise(ballot(7, N3));
            PaxosCore n2 = core(N2, storage);
            LogValue c1 = deposit(b, 0, 1, 10);
            LogValue c2 = deposit(b, 1, 2, 20);

            n2.onMessageRecieved(N1, new Payload.CatchUpResp(header(N1), List.of(
                    new AcceptLogEntry(1, Phase.SINGLE, b, c1),
                    new AcceptLogEntry(2, Phase.SINGLE, b, c2))));

            assertThat(storage.lastAppliedSeq()).isEqualTo(2L);
            assertThat(storage.account(9).orElseThrow().checking()).as("the losing vote never applied").isEqualTo(10);
            assertThat(storage.account(1).orElseThrow().checking()).isEqualTo(20);
            assertThat(storage.promisedBallot()).isEqualTo(ballot(7, N3));
        }

        @Test
        @DisplayName("progress with more still missing asks for the next chunk straight away")
        void nextChunk() {
            PaxosCore n2 = core(N2, seeded());
            n2.onMessageRecieved(N1, heartbeat(600));

            List<Action> actions = n2.onMessageRecieved(N1, new Payload.CatchUpResp(header(N1),
                    List.of(new AcceptLogEntry(1, Phase.SINGLE, b, deposit(b, 0, 1, 1)))));

            assertThat(only(sends(actions, Payload.CatchUpReq.class)).msg())
                    .isEqualTo(new Payload.CatchUpReq(header(N2), 2, 1 + PaxosCore.MAX_CATCHUP_ENTRIES));
        }
    }
}
