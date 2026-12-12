package io.shardbank.txn;

import io.shardbank.consensus.PaxosCore;
import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.config.Config;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.ResolvedTxn;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.time.ManualClock;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.AcceptLogEntry;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.core.types.message.Payload;
import io.shardbank.shard.ShardMap;
import io.shardbank.storage.memory.MemoryStorage;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * ROADMAP 2.4, the TxnCore half: a new leader treats the old leader's unexecuted entries
 * as its own proposals in flight - their accounts locked, their clients' retries
 * recognised as duplicates - until they execute.
 */
class TxnCoreRecoveryTest {

    private static final ClusterId C1 = new ClusterId(1);
    private static final NodeId N1 = new NodeId(1);
    private static final NodeId N2 = new NodeId(2);
    private static final NodeId N3 = new NodeId(3);
    private static final Config.TimeoutConfig TIMEOUTS = new Config.TimeoutConfig(250, 1000, 150, 5000, 2000, 500, 200);
    private static final Ballot OLD = new Ballot(1, new NodeId(5));

    private final MemoryStorage storage = new MemoryStorage(1);
    private final ManualClock clock = new ManualClock();
    private final PaxosCore paxos;
    private final TxnCore txn;

    TxnCoreRecoveryTest() {
        storage.seedIfEmpty(1, 100, 10, 10);
        Topology topology = topology();
        paxos = new PaxosCore(header(N1), topology, storage, clock, TIMEOUTS, () -> 0L);
        txn = new TxnCore(paxos, new Resolver(storage, 1), storage,
                ShardMap.create(new Config.ShardMapConfig(1L, List.of(new Config.RangeConfig(1, 100, C1)), Map.of()),
                        100, topology));
    }

    private static Topology topology() {
        List<Config.NodeConfig> nodes = new ArrayList<>();
        for (int i = 1; i <= 5; i++) {
            nodes.add(new Config.NodeConfig(new NodeId(i), C1, "127.0.0.1", 9000 + i, 9100 + i));
        }
        return Topology.create(new Config(
                new Config.SystemConfig(2, 1, 5, 100, 10, 10, 1), TIMEOUTS,
                new Config.StorageConfig("memory", "./data", "NORMAL", 64, 500),
                new Config.ConsensusConfig(256, 32, 100), nodes,
                new Config.ShardMapConfig(1L, List.of(new Config.RangeConfig(1, 100, C1)), Map.of())));
    }

    private static Payload.MetaHeader header(NodeId node) {
        return new Payload.MetaHeader(node.value(), C1.value(), 1L);
    }

    private static LogValue recovered(long counter, int account, ClientRef client) {
        ResolvedTxn resolved = new ResolvedTxn(TxnId.mint(OLD, counter), TxnType.DEPOSIT_CHECKING,
                List.of(AccountDelta.add(account, 0, 10)), 0);
        return LogValue.clientTxn(resolved, new DepositChecking(account, 10), client);
    }

    /** n1 wins with n2 reporting the old leader's unexecuted {@code entries} at seq 1, 2, ... */
    private Ballot electWith(LogValue... entries) {
        List<AcceptLogEntry> n2Log = new ArrayList<>();
        for (int i = 0; i < entries.length; i++) {
            n2Log.add(new AcceptLogEntry(i + 1, Phase.SINGLE, OLD, entries[i]));
        }
        List<Action> started = paxos.start();
        Action.SetTimer suspicion = started.stream().map(a -> (Action.SetTimer) a).findFirst().orElseThrow();
        // The period runs out on the clock, as in a real run - and so does start()'s promise (6.1).
        clock.advanceMillis(suspicion.delayMillis());
        List<Action> campaign = paxos.onTimer(suspicion.timer());
        Ballot b = campaign.stream()
                .filter(a -> a instanceof Action.Broadcast c && c.msg() instanceof Payload.Prepare)
                .map(a -> ((Payload.Prepare) ((Action.Broadcast) a).msg()).ballot())
                .findFirst().orElseThrow();
        paxos.onMessageRecieved(N2, new Payload.Promise(header(N2), b, n2Log));
        paxos.onMessageRecieved(N3, new Payload.Promise(header(N3), b, List.of()));
        assertThat(paxos.isLeader()).isTrue();
        return b;
    }

    /** n2 and n3 ACCEPTED seq under b: with n1 that is a quorum, so it commits. */
    private List<Action> decide(Ballot b, long seq) {
        paxos.onMessageRecieved(N2, new Payload.Accepted(header(N2), b, seq, Phase.SINGLE));
        return paxos.onMessageRecieved(N3, new Payload.Accepted(header(N3), b, seq, Phase.SINGLE));
    }

    private static boolean proposes(List<Action> actions) {
        return actions.stream().anyMatch(a -> a instanceof Action.Broadcast c && c.msg() instanceof Payload.Accept);
    }

    private static Outcome outcome(List<Action> actions) {
        return actions.stream().filter(a -> a instanceof Action.ReplyToClient)
                .map(a -> ((Action.ReplyToClient) a).reply().outcome()).findFirst().orElseThrow();
    }

    @Test
    @DisplayName("a retry of a recovered request is a duplicate, not a second proposal")
    void retryIsNotProposedAgain() {
        ClientRef client = new ClientRef(7, 3);
        electWith(recovered(0, 5, client));

        List<Action> retry = txn.onClientRequest(client, new DepositChecking(5, 10));

        assertThat(retry).as("in flight: its real reply comes when it executes").isEmpty();
    }

    @Test
    @DisplayName("a recovered entry's account is locked until it executes, and its client gets the reply")
    void accountLockedUntilExecuted() {
        ClientRef client = new ClientRef(7, 3);
        Ballot b = electWith(recovered(0, 5, client));

        assertThat(outcome(txn.onClientRequest(new ClientRef(8, 1), new DepositChecking(5, 1))))
                .isEqualTo(Outcome.ABORTED_CONTENDED);
        assertThat(proposes(txn.onClientRequest(new ClientRef(8, 2), new DepositChecking(6, 1))))
                .as("other accounts are not held up").isTrue();

        List<Action> executed = decide(b, 1);
        assertThat(executed).filteredOn(a -> a instanceof Action.ReplyToClient)
                .extracting(a -> ((Action.ReplyToClient) a).reply()).extracting(ClientReply::client)
                .containsExactly(client);
        assertThat(proposes(txn.onClientRequest(new ClientRef(8, 3), new DepositChecking(5, 1)))).isTrue();
    }

    @Test
    @DisplayName("two recovered entries on one account keep it locked until the LATER one executes")
    void lockHeldByTheLastPendingEntry() {
        Ballot b = electWith(recovered(0, 5, new ClientRef(7, 3)), recovered(1, 5, new ClientRef(9, 1)));

        decide(b, 1);
        assertThat(outcome(txn.onClientRequest(new ClientRef(8, 1), new DepositChecking(5, 1))))
                .as("seq 2 still has to apply to account 5").isEqualTo(Outcome.ABORTED_CONTENDED);

        decide(b, 2);
        assertThat(proposes(txn.onClientRequest(new ClientRef(8, 2), new DepositChecking(5, 1)))).isTrue();
    }
}
