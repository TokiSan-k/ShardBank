package io.shardbank.consensus;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.config.Config;
import io.shardbank.core.time.ManualClock;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.EntryStatus;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.Payload;
import io.shardbank.storage.memory.MemoryStorage;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * ROADMAP 3.4: each cluster is its own Paxos group. Two clusters of three - n1..n3 in c1,
 * n4..n6 in c2 - and n1 under test. Nothing n4 sends may count as a vote, a proposal or
 * a leader in c1, however high its ballot.
 */
class PaxosCoreIsolationTest {

    private static final ClusterId C1 = new ClusterId(1);
    private static final ClusterId C2 = new ClusterId(2);
    private static final NodeId N1 = new NodeId(1);
    private static final NodeId N2 = new NodeId(2);
    private static final NodeId N4 = new NodeId(4);
    /** Higher than anything n1 will campaign with in these tests. */
    private static final Ballot FOREIGN = new Ballot(50, N4);

    private final MemoryStorage storage = new MemoryStorage(C1.value());
    private final ManualClock clock = new ManualClock();
    private final PaxosCore n1;

    PaxosCoreIsolationTest() {
        storage.seedIfEmpty(1, 50, 10, 10);
        n1 = new PaxosCore(header(N1, C1), twoClusters(), storage, clock, Fixtures.TIMEOUTS, Fixtures.NO_JITTER);
    }

    @Test
    @DisplayName("a PROMISE from another cluster is not a vote")
    void foreignPromiseIsNotAVote() {
        Ballot b = campaign();

        n1.onMessageRecieved(N4, new Payload.Promise(header(N4, C2), b, List.of()));
        assertThat(n1.isLeader()).as("n1 + n4 would be 2 of 3 - if n4 counted").isFalse();

        n1.onMessageRecieved(N2, new Payload.Promise(header(N2, C1), b, List.of()));
        assertThat(n1.isLeader()).isTrue();
    }

    @Test
    @DisplayName("an ACCEPTED from another cluster does not decide a slot")
    void foreignAcceptedIsNotAVote() {
        Ballot b = lead();
        n1.propose(Phase.SINGLE, Fixtures.deposit(b, 0, 5, 10));

        n1.onMessageRecieved(N4, new Payload.Accepted(header(N4, C2), b, 1, Phase.SINGLE));
        assertThat(storage.logEntry(1, Phase.SINGLE).orElseThrow().status()).isEqualTo(EntryStatus.ACCEPTED);

        n1.onMessageRecieved(N2, new Payload.Accepted(header(N2, C1), b, 1, Phase.SINGLE));
        assertThat(storage.logEntry(1, Phase.SINGLE).orElseThrow().status()).isNotEqualTo(EntryStatus.ACCEPTED);
    }

    @Test
    @DisplayName("an ACCEPT from another cluster's leader is not written into this log, whatever its ballot")
    void foreignAcceptIsNotStored() {
        List<Action> out = n1.onMessageRecieved(N4,
                new Payload.Accept(header(N4, C2), FOREIGN, 1, Phase.SINGLE, Fixtures.deposit(FOREIGN, 0, 5, 10)));

        assertThat(out).isEmpty();
        assertThat(storage.logEntry(1, Phase.SINGLE)).isEmpty();
        assertThat(n1.leaderHint()).as("n1 must not follow c2's leader").isNull();
        assertThat(storage.promisedBallot()).isEqualTo(Ballot.NONE);
    }

    @Test
    @DisplayName("a HEARTBEAT, HEARTBEAT_ACK or PREPARE from another cluster moves nothing")
    void foreignHeartbeatAndPrepareIgnored() {
        assertThat(n1.onMessageRecieved(N4, new Payload.Heartbeat(header(N4, C2), FOREIGN, 0, 0))).isEmpty();
        assertThat(n1.onMessageRecieved(N4, new Payload.HeartbeatAck(header(N4, C2), FOREIGN, 0))).isEmpty();
        assertThat(n1.onMessageRecieved(N4, new Payload.Prepare(header(N4, C2), FOREIGN, Payload.Prepare.WHOLE_LOG))).isEmpty();

        assertThat(n1.leaderHint()).isNull();
        assertThat(storage.promisedBallot()).isEqualTo(Ballot.NONE);
    }

    // ---- harness ----------------------------------------------------------------

    /** n1's suspicion period ends with no leader heard: it campaigns. Returns its ballot. */
    private Ballot campaign() {
        return Fixtures.only(Fixtures.broadcasts(Fixtures.campaign(n1, clock), Payload.Prepare.class)).ballot();
    }

    private Ballot lead() {
        Ballot b = campaign();
        n1.onMessageRecieved(N2, new Payload.Promise(header(N2, C1), b, List.of()));
        assertThat(n1.isLeader()).isTrue();
        return b;
    }

    private static Topology twoClusters() {
        List<Config.NodeConfig> nodes = new ArrayList<>();
        for (int i = 1; i <= 6; i++) {
            nodes.add(new Config.NodeConfig(new NodeId(i), i <= 3 ? C1 : C2, "127.0.0.1", 9000 + i, 9100 + i));
        }
        return Topology.create(new Config(
                new Config.SystemConfig(1, 2, 3, 100, 10, 10, 1), Fixtures.TIMEOUTS,
                new Config.StorageConfig("memory", "./data", "NORMAL", 64, 500),
                new Config.ConsensusConfig(256, 32, 100), nodes,
                new Config.ShardMapConfig(1L, List.of(
                        new Config.RangeConfig(1, 50, C1), new Config.RangeConfig(51, 100, C2)), Map.of())));
    }

    private static Payload.MetaHeader header(NodeId node, ClusterId cluster) {
        return new Payload.MetaHeader(node.value(), cluster.value(), 1L);
    }
}
