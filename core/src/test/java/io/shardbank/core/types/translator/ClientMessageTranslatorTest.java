package io.shardbank.core.types.translator;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.Amalgamate;
import io.shardbank.core.op.Balance;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.Operation;
import io.shardbank.core.op.SendPayment;
import io.shardbank.core.op.TransactSavings;
import io.shardbank.core.op.WriteCheck;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.AccountState;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Consistency;
import io.shardbank.core.types.message.ConsistencyLevel;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.core.types.message.WrongShard;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * ROADMAP 1.7: a client request and its reply survive encode -> bytes -> decode unchanged,
 * and a reply missing what proto3 would silently default is refused.
 */
class ClientMessageTranslatorTest {

    private static final ClientRef CLIENT = new ClientRef(7, 1_791_000_000_000_001L);
    private static final Ballot BALLOT = new Ballot(3, new NodeId(2));
    private static final NodeId LEADER = new NodeId(2);

    @Test
    @DisplayName("a request round trips for every one of the six operations")
    void everyOperationRoundTrips() throws Exception {
        List<Operation> ops = List.of(new Balance(42), new DepositChecking(42, 5), new WriteCheck(42, 25),
                new TransactSavings(42, -3), new SendPayment(42, 4001, 2), new Amalgamate(4001, 42));
        for (Operation op : ops) {
            byte[] wire = ClientMessageTranslator.toProto(CLIENT, op).toByteArray();
            io.shardbank.proto.ClientRequest decoded = io.shardbank.proto.ClientRequest.parseFrom(wire);

            assertThat(ClientMessageTranslator.clientOf(decoded)).isEqualTo(CLIENT);
            assertThat(ClientMessageTranslator.operationOf(decoded)).isEqualTo(op);
        }
    }

    @ParameterizedTest
    @EnumSource(value = Outcome.class, names = "WRONG_SHARD", mode = EnumSource.Mode.EXCLUDE)
    @DisplayName("a write's reply round trips for every outcome, penalty flag included")
    void writeReplyRoundTrips(Outcome outcome) throws Exception {
        ClientReply reply = new ClientReply(CLIENT, outcome, BALLOT, LEADER, true);

        assertThat(roundTrip(reply)).isEqualTo(reply);
    }

    @Test
    @DisplayName("a BALANCE reply keeps both columns of the row, not just their sum")
    void balanceReplyRoundTrips() throws Exception {
        ClientReply reply = new ClientReply(CLIENT, Outcome.COMMITTED, BALLOT, LEADER, false,
                new AccountState(42, 8, 12));

        assertThat(roundTrip(reply)).isEqualTo(reply);
    }

    @Test
    @DisplayName("a WRONG_SHARD reply keeps every account it names and each one's owner")
    void wrongShardReplyRoundTrips() throws Exception {
        WrongShard ws = new WrongShard(1L, new TreeMap<>(Map.of(4001, new ClusterId(2), 6001, new ClusterId(3))));
        ClientReply reply = new ClientReply(CLIENT, Outcome.WRONG_SHARD, BALLOT, LEADER, false, null, ws);

        assertThat(roundTrip(reply)).isEqualTo(reply);
    }

    @Test
    @DisplayName("a reply with no outcome on the wire is refused, not read as COMMITTED")
    void replyWithoutOutcomeIsRefused() {
        io.shardbank.proto.ClientReply noOutcome = ClientMessageTranslator
                .toProto(new ClientReply(CLIENT, Outcome.COMMITTED, BALLOT, LEADER, false))
                .toBuilder().clearOutcome().build();

        assertThatThrownBy(() -> ClientMessageTranslator.fromProto(noOutcome))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("a request that names no operation is a bad request, not corrupt state")
    void requestWithoutOperationIsRefused() {
        io.shardbank.proto.ClientRequest empty = ClientMessageTranslator.toProto(CLIENT, new Balance(1))
                .toBuilder().clearOp().build();
        io.shardbank.proto.ClientRequest notSet = ClientMessageTranslator.toProto(CLIENT, new Balance(1))
                .toBuilder().setOp(io.shardbank.proto.Operation.getDefaultInstance()).build();

        assertThatThrownBy(() -> ClientMessageTranslator.operationOf(empty))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ClientMessageTranslator.operationOf(notSet))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @ParameterizedTest
    @EnumSource(ConsistencyLevel.class)
    @DisplayName("6.3/6.4: a request's level round trips, and a SESSION read's token with it")
    void consistencyRoundTrips(ConsistencyLevel level) throws Exception {
        Consistency asked = level == ConsistencyLevel.SESSION ? Consistency.session(42) : Consistency.of(level);
        byte[] wire = ClientMessageTranslator.toProto(CLIENT, new Balance(7), asked).toByteArray();

        assertThat(ClientMessageTranslator.consistencyOf(io.shardbank.proto.ClientRequest.parseFrom(wire))).isEqualTo(asked);
    }

    @Test
    @DisplayName("an unset level is LINEARIZABLE - what a request from before levels meant - not a refusal")
    void unsetLevelIsLinearizable() {
        io.shardbank.proto.ClientRequest old = ClientMessageTranslator.toProto(CLIENT, new Balance(7))
                .toBuilder().clearLevel().build();

        assertThat(ClientMessageTranslator.consistencyOf(old)).isEqualTo(Consistency.LINEARIZABLE);
    }

    @Test
    @DisplayName("a negative token, or a token on a level that would ignore it, is refused as a bad request")
    void badTokenIsRefused() {
        io.shardbank.proto.ClientRequest negative = ClientMessageTranslator.toProto(CLIENT, new Balance(7), Consistency.session(0))
                .toBuilder().setSessionSeq(-1).build();
        io.shardbank.proto.ClientRequest ignored = ClientMessageTranslator.toProto(CLIENT, new Balance(7), Consistency.EVENTUAL)
                .toBuilder().setSessionSeq(5).build();
        io.shardbank.proto.ClientRequest unknown = ClientMessageTranslator.toProto(CLIENT, new Balance(7))
                .toBuilder().setLevelValue(99).build();

        assertThatThrownBy(() -> ClientMessageTranslator.consistencyOf(negative)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ClientMessageTranslator.consistencyOf(ignored)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ClientMessageTranslator.consistencyOf(unknown)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("6.3: what a reply has seen round trips, one cluster or two")
    void seenRoundTrips() throws Exception {
        TreeMap<ClusterId, Long> seen = new TreeMap<>(Map.of(new ClusterId(1), 17L, new ClusterId(2), 4L));
        ClientReply reply = new ClientReply(CLIENT, Outcome.COMMITTED, BALLOT, LEADER, false).withSeen(seen);

        assertThat(roundTrip(reply)).isEqualTo(reply);
    }

    @Test
    @DisplayName("a follower's reply that names no leader round trips as none; half a leader is refused")
    void noLeaderRoundTrips() throws Exception {
        ClientReply reply = new ClientReply(CLIENT, Outcome.COMMITTED, null, null, false, new AccountState(42, 8, 12))
                .withSeen(ClientReply.seenAt(new ClusterId(1), 3));
        io.shardbank.proto.ClientReply halfLeader = ClientMessageTranslator.toProto(reply).toBuilder().setLeaderHint(2).build();

        assertThat(roundTrip(reply)).isEqualTo(reply);
        assertThatThrownBy(() -> ClientMessageTranslator.fromProto(halfLeader)).isInstanceOf(IllegalArgumentException.class);
    }

    private static ClientReply roundTrip(ClientReply reply) throws Exception {
        byte[] wire = ClientMessageTranslator.toProto(reply).toByteArray();
        return ClientMessageTranslator.fromProto(io.shardbank.proto.ClientReply.parseFrom(wire));
    }
}
