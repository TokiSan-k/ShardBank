package io.shardbank.transport;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.Amalgamate;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.ResolvedTxn;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.AcceptLogEntry;
import io.shardbank.core.types.log.AccountState;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.AbortReason;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.core.types.message.Payload;
import io.shardbank.core.types.message.TxnOutcome;
import io.shardbank.core.types.translator.LogValueTranslator;
import io.shardbank.proto.LogEntry;
import io.shardbank.proto.NodeMessageEnvelope;
import io.shardbank.proto.Promise;
import io.shardbank.proto.TPCAck;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The election messages survive encode -> bytes -> decode unchanged (ROADMAP 0.3 / M0 exit
 * criterion, extended to M2). Cheap, and it is what stops a codec bug from first showing up
 * as "the new leader lost seq 7".
 */
class MessageTranslatorTest {

    private static final NodeId N2 = new NodeId(2);
    private static final MessageTranslator CODEC = new MessageTranslator(N2, new ClusterId(1), () -> 3L);
    /** What CODEC stamps on everything it encodes, so a round trip compares equal. */
    private static final Payload.MetaHeader HEADER = new Payload.MetaHeader(2, 1, 3L);

    private static final Ballot OLD = new Ballot(4, new NodeId(1));
    private static final Ballot NEW = new Ballot(5, N2);

    private static final AcceptLogEntry CLIENT_ENTRY = new AcceptLogEntry(7, Phase.SINGLE, OLD,
            LogValue.clientTxn(
                    new ResolvedTxn(TxnId.mint(OLD, 12), TxnType.DEPOSIT_CHECKING,
                            List.of(AccountDelta.add(42, 0, 100)), 0),
                    new DepositChecking(42, 100),
                    new ClientRef(9, 3)));

    /** A gap-fill: no origin, no client - the nulls must come back as nulls. */
    private static final AcceptLogEntry NOOP_ENTRY = new AcceptLogEntry(8, Phase.SINGLE, NEW,
            LogValue.internal(ResolvedTxn.noop(TxnId.mint(NEW, 0))));

    private static Payload roundTrip(Payload msg) throws Exception {
        byte[] wire = CODEC.encode(msg).toByteArray();
        return CODEC.decode(NodeMessageEnvelope.parseFrom(wire));
    }

    @Test
    @DisplayName("PREPARE and HEARTBEAT round trip, fromSeq, commit index and sentAt included")
    void prepareAndHeartbeat() throws Exception {
        Payload prepare = new Payload.Prepare(HEADER, NEW, 2_188L);
        Payload heartbeat = new Payload.Heartbeat(HEADER, NEW, 1_234L, 987_654_321L);

        assertThat(roundTrip(prepare)).isEqualTo(prepare);
        assertThat(roundTrip(heartbeat)).isEqualTo(heartbeat);
    }

    @Test
    @DisplayName("a PREPARE without from_seq, as a sender that predates ROADMAP 2.8 sends it, asks for the whole log")
    void prepareWithoutFromSeq() throws Exception {
        byte[] wire = CODEC.encode(new Payload.Prepare(HEADER, NEW, 2_188L)).toBuilder()
                .setPrepare(io.shardbank.proto.Prepare.newBuilder().setBallot(LogValueTranslator.toProto(NEW)))
                .build().toByteArray();

        assertThat(CODEC.decode(NodeMessageEnvelope.parseFrom(wire)))
                .isEqualTo(new Payload.Prepare(HEADER, NEW, Payload.Prepare.WHOLE_LOG));
    }

    @Test
    @DisplayName("HEARTBEAT_ACK round trips the echoed sentAt, and a negative reading survives in both directions")
    void heartbeatAck() throws Exception {
        // A monotonic origin is arbitrary and may be negative (Clock; VirtualClock's spread
        // is +-500 s), so the codec must not treat sentAt as unsigned or as "0 means unset".
        Payload ack = new Payload.HeartbeatAck(HEADER, NEW, 987_654_321L);
        Payload negativeBeat = new Payload.Heartbeat(HEADER, NEW, 0L, -499_999_999_999L);
        Payload negativeAck = new Payload.HeartbeatAck(HEADER, NEW, -499_999_999_999L);

        assertThat(roundTrip(ack)).isEqualTo(ack);
        assertThat(roundTrip(negativeBeat)).isEqualTo(negativeBeat);
        assertThat(roundTrip(negativeAck)).isEqualTo(negativeAck);
    }

    @Test
    @DisplayName("CATCHUP_REQ and CATCHUP_RESP round trip")
    void catchUp() throws Exception {
        Payload req = new Payload.CatchUpReq(HEADER, 7L, 262L);
        Payload resp = new Payload.CatchUpResp(HEADER, List.of(CLIENT_ENTRY, NOOP_ENTRY));

        assertThat(roundTrip(req)).isEqualTo(req);
        assertThat(roundTrip(resp)).isEqualTo(resp);
    }

    @Test
    @DisplayName("PROMISE round trips its accept log, client entries and no-ops alike")
    void promise() throws Exception {
        Payload empty = new Payload.Promise(HEADER, NEW, List.of());
        Payload full = new Payload.Promise(HEADER, NEW, List.of(CLIENT_ENTRY, NOOP_ENTRY));

        assertThat(roundTrip(empty)).isEqualTo(empty);
        assertThat(roundTrip(full)).isEqualTo(full);
    }

    @Test
    @DisplayName("NEW_VIEW round trips its entries in order")
    void newView() throws Exception {
        Payload view = new Payload.NewView(HEADER, NEW,
                List.of(CLIENT_ENTRY.withBallot(NEW), NOOP_ENTRY));

        assertThat(roundTrip(view)).isEqualTo(view);
    }

    @Test
    @DisplayName("the 2PC messages round trip: TPC_PREPARE's deltas, both outcomes, every NO reason")
    void twoPhaseCommit() throws Exception {
        TxnId txn = TxnId.mint(NEW, 41);
        // Both delta kinds: SEND_PAYMENT's add, and AMALGAMATE's absolute set.
        Payload prepare = new Payload.TpcPrepare(HEADER, txn, TxnType.AMALGAMATE,
                List.of(AccountDelta.add(4000, 0, 25), AccountDelta.set(4001, 0, 0)), new ClusterId(3));
        assertThat(roundTrip(prepare)).isEqualTo(prepare);

        for (Payload msg : List.of(
                new Payload.TpcPrepared(HEADER, txn),
                new Payload.TpcCommit(HEADER, txn),
                new Payload.TpcAbort(HEADER, txn),
                new Payload.TpcAck(HEADER, txn, TxnOutcome.COMMITTED),
                new Payload.TpcAck(HEADER, txn, TxnOutcome.ABORTED),
                // 6.3: the participant's seq, for the client's session token.
                new Payload.TpcAck(HEADER, txn, TxnOutcome.COMMITTED, 17),
                new Payload.TpcStatusReq(HEADER, txn),
                new Payload.TpcStatusResp(HEADER, txn, TxnOutcome.COMMITTED),
                new Payload.TpcStatusResp(HEADER, txn, TxnOutcome.ABORTED),
                new Payload.TpcStatusResp(HEADER, txn, TxnOutcome.UNKNOWN))) {
            assertThat(roundTrip(msg)).isEqualTo(msg);
        }
        for (AbortReason reason : AbortReason.values()) {
            Payload vote = new Payload.TpcAbortVote(HEADER, txn, reason);
            assertThat(roundTrip(vote)).isEqualTo(vote);
        }
    }

    @Test
    @DisplayName("a forwarded client request and the relayed replies round trip (ROADMAP 1.7)")
    void clientForwarding() throws Exception {
        ClientRef client = new ClientRef(9, 4);
        Payload forwarded = new Payload.ForwardedRequest(HEADER, client, new Amalgamate(42, 4001));
        Payload committed = new Payload.RelayedReply(HEADER,
                new ClientReply(client, Outcome.COMMITTED, NEW, N2, true));
        Payload balance = new Payload.RelayedReply(HEADER,
                new ClientReply(client, Outcome.COMMITTED, NEW, N2, false, new AccountState(42, 8, 12)));
        // 6.3: what the reply has seen travels with it, as far as the follower holding the call.
        Payload seen = new Payload.RelayedReply(HEADER, new ClientReply(client, Outcome.COMMITTED, NEW, N2, false)
                .withSeen(ClientReply.seenAt(new ClusterId(1), 23)));

        assertThat(roundTrip(forwarded)).isEqualTo(forwarded);
        assertThat(roundTrip(committed)).isEqualTo(committed);
        assertThat(roundTrip(balance)).isEqualTo(balance);
        assertThat(roundTrip(seen)).isEqualTo(seen);
    }

    @Test
    @DisplayName("an ACK with no outcome on the wire is refused, not read as COMMITTED")
    void ackWithoutOutcomeIsRefused() {
        NodeMessageEnvelope env = CODEC.encode(new Payload.TpcAck(HEADER, TxnId.mint(NEW, 1), TxnOutcome.COMMITTED))
                .toBuilder()
                .setTpcAck(TPCAck.newBuilder().setTxnId(TxnId.mint(NEW, 1).value()))
                .build();

        assertThatThrownBy(() -> CODEC.decode(env)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("UNKNOWN is a status answer, never an ACK: an ACK carrying it is refused")
    void ackSayingUnknownIsRefused() {
        NodeMessageEnvelope env = CODEC.encode(new Payload.TpcAck(HEADER, TxnId.mint(NEW, 1), TxnOutcome.UNKNOWN));

        assertThatThrownBy(() -> CODEC.decode(env)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("a log entry with no value on the wire is refused, not decoded as an empty one")
    void entryWithoutValueIsRefused() {
        LogEntry noValue = LogEntry.newBuilder()
                .setSeq(1)
                .setPhase(io.shardbank.proto.Phase.PHASE_SINGLE)
                .setBallot(LogValueTranslator.toProto(NEW))
                .build();
        NodeMessageEnvelope env = CODEC.encode(new Payload.Promise(HEADER, NEW, List.of())).toBuilder()
                .setPromise(Promise.newBuilder()
                        .setBallot(LogValueTranslator.toProto(NEW))
                        .addAcceptedLogs(noValue))
                .build();

        assertThatThrownBy(() -> CODEC.decode(env)).isInstanceOf(LogValueTranslator.LogCodecException.class);
    }
}
