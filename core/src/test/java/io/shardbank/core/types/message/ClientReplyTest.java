package io.shardbank.core.types.message;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** ROADMAP 3.2: a WRONG_SHARD reply always says where to go, and no other reply does. */
class ClientReplyTest {

    private static final ClientRef CLIENT = new ClientRef(1, 1);
    private static final Ballot BALLOT = new Ballot(1, new NodeId(1));
    private static final NodeId LEADER = new NodeId(1);
    private static final WrongShard TO_C2 = new WrongShard(1L, new TreeMap<>(Map.of(4000, new ClusterId(2))));

    @Test
    @DisplayName("WRONG_SHARD without the accounts to re-route is refused")
    void wrongShardNeedsOwners() {
        assertThatThrownBy(() -> new ClientReply(CLIENT, Outcome.WRONG_SHARD, BALLOT, LEADER, false))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("re-route information on any other outcome is refused")
    void onlyWrongShardCarriesOwners() {
        assertThatThrownBy(() -> new ClientReply(CLIENT, Outcome.COMMITTED, BALLOT, LEADER, false, null, TO_C2))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("a WrongShard that names no account is refused: the client could only retry the same place")
    void wrongShardNamesSomething() {
        assertThatThrownBy(() -> new WrongShard(1L, new TreeMap<>()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("a WrongShard does not change when the map it was built from does")
    void wrongShardCopiesItsOwners() {
        TreeMap<Integer, ClusterId> owners = new TreeMap<>(Map.of(4000, new ClusterId(2)));
        WrongShard ws = new WrongShard(1L, owners);

        owners.put(5000, new ClusterId(2));

        assertThat(ws.owners()).containsOnlyKeys(4000);
        assertThat(new ClientReply(CLIENT, Outcome.WRONG_SHARD, BALLOT, LEADER, false, null, ws).wrongShard())
                .isEqualTo(ws);
    }

    @Test
    @DisplayName("6.3/6.4: a reply names a leader with its ballot, or - a follower mid-election - neither; never one without the other")
    void leaderAndBallotTogether() {
        assertThat(new ClientReply(CLIENT, Outcome.COMMITTED, null, null, false).leaderHint()).isNull();
        assertThatThrownBy(() -> new ClientReply(CLIENT, Outcome.COMMITTED, BALLOT, null, false))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ClientReply(CLIENT, Outcome.COMMITTED, null, LEADER, false))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("6.3: seen is empty unless given, is copied, and refuses a negative seq")
    void seenIsCopiedAndChecked() {
        TreeMap<ClusterId, Long> seen = new TreeMap<>(Map.of(new ClusterId(1), 7L));
        ClientReply reply = new ClientReply(CLIENT, Outcome.COMMITTED, BALLOT, LEADER, false).withSeen(seen);

        seen.put(new ClusterId(2), 9L);

        assertThat(new ClientReply(CLIENT, Outcome.COMMITTED, BALLOT, LEADER, false).seen()).isEmpty();
        assertThat(reply.seen()).containsOnlyKeys(new ClusterId(1));
        assertThatThrownBy(() -> reply.withSeen(ClientReply.seenAt(new ClusterId(1), -1)))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
