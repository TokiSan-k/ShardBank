package io.shardbank.replica;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.Operation;
import io.shardbank.core.time.ManualClock;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.core.types.message.Payload;
import io.shardbank.transport.Transport;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * ROADMAP 1.7, the node half: every answer reaches whoever waits for it on this node - a
 * client's open call, or the follower that forwarded the request - and nothing is forwarded
 * twice or kept forever.
 */
class ClientGatewayTest {

    private static final NodeId N1 = new NodeId(1);
    private static final NodeId N2 = new NodeId(2);
    private static final NodeId N3 = new NodeId(3);
    private static final long PATIENCE_MILLIS = 5_000;
    private static final ClientRef CLIENT = new ClientRef(7, 5);
    private static final Operation DEP = new DepositChecking(42, 5);
    private static final ClientReply COMMITTED = new ClientReply(CLIENT, Outcome.COMMITTED, new Ballot(1, N1), N1, false);

    private final ManualClock clock = new ManualClock();
    private final RecordingTransport n2Wire = new RecordingTransport();
    /** n2, a follower: its clients' calls are open here. */
    private final ClientGateway n2 = gateway(N2, n2Wire);

    @Test
    @DisplayName("a call open here gets the reply, and the request is forgotten after")
    void localCallIsAnswered() {
        FakeCall call = new FakeCall();
        n2.onCall(CLIENT, call);

        n2.deliver(COMMITTED);

        assertThat(call.replies).containsExactly(COMMITTED);
        assertThat(n2.waitingCount()).isZero();
    }

    @Test
    @DisplayName("follower forwards, leader relays back, follower answers its client: the whole round trip")
    void forwardAndRelay() {
        FakeCall call = new FakeCall();
        n2.onCall(CLIENT, call);
        n2.forward(new Action.SendClientRequestToLeader(CLIENT, DEP, N1));
        assertThat(n2Wire.sent).containsExactly(new Sent(N1, new Payload.ForwardedRequest(header(N2), CLIENT, DEP)));

        RecordingTransport n1Wire = new RecordingTransport();
        ClientGateway n1 = gateway(N1, n1Wire);
        n1.onForwarded(N2, CLIENT);
        n1.deliver(COMMITTED);
        assertThat(n1Wire.sent).containsExactly(new Sent(N2, new Payload.RelayedReply(header(N1), COMMITTED)));

        n2.deliver(COMMITTED);
        assertThat(call.replies).containsExactly(COMMITTED);
    }

    @Test
    @DisplayName("a retry broadcast to every node is answered once per call, and relayed to each follower once")
    void everyWaiterGetsOneAnswer() {
        RecordingTransport n1Wire = new RecordingTransport();
        ClientGateway n1 = gateway(N1, n1Wire);
        FakeCall direct = new FakeCall();
        n1.onCall(CLIENT, direct);
        n1.onForwarded(N2, CLIENT);
        n1.onForwarded(N3, CLIENT);
        n1.onForwarded(N2, CLIENT);          // n2 forwarded both the original and the retry

        n1.deliver(COMMITTED);
        n1.deliver(COMMITTED);               // the retry's cached reply, after the real one

        assertThat(direct.replies).containsExactly(COMMITTED);
        assertThat(n1Wire.sent).extracting(Sent::to).containsExactly(N2, N3);
    }

    @Test
    @DisplayName("a request that arrived forwarded is never forwarded again: no loops mid-election")
    void forwardedRequestIsNotForwardedAgain() {
        n2.onForwarded(N3, CLIENT);

        n2.forward(new Action.SendClientRequestToLeader(CLIENT, DEP, N1));

        assertThat(n2Wire.sent).isEmpty();
    }

    @Test
    @DisplayName("with no leader known the call ends at once, so the client retries now and not at its deadline")
    void noLeaderEndsTheCall() {
        FakeCall call = new FakeCall();
        n2.onCall(CLIENT, call);

        n2.forward(new Action.SendClientRequestToLeader(CLIENT, DEP, null));

        assertThat(call.unavailable).isTrue();
        assertThat(n2Wire.sent).isEmpty();
        assertThat(n2.waitingCount()).isZero();
    }

    @Test
    @DisplayName("a reply nobody waits for is dropped - the normal case after a failover")
    void unexpectedReplyIsDropped() {
        n2.deliver(COMMITTED);

        assertThat(n2Wire.sent).isEmpty();
        assertThat(n2.waitingCount()).isZero();
    }

    @Test
    @DisplayName("waiters past clientRequestMs are ended and forgotten; a cancelled call is pruned sooner")
    void waitersExpire() {
        FakeCall call = new FakeCall();
        n2.onCall(CLIENT, call);
        FakeCall cancelled = new FakeCall();
        cancelled.open = false;
        n2.onCall(new ClientRef(8, 1), cancelled);

        n2.expire();
        assertThat(call.unavailable).isFalse();
        assertThat(n2.waitingCount()).as("the cancelled call's request is gone").isEqualTo(1);

        clock.advanceMillis(PATIENCE_MILLIS);
        n2.expire();
        assertThat(call.unavailable).isTrue();
        assertThat(n2.waitingCount()).isZero();
    }

    // ---- harness ----------------------------------------------------------------

    private ClientGateway gateway(NodeId me, Transport wire) {
        return new ClientGateway(me, wire, () -> header(me), clock, PATIENCE_MILLIS);
    }

    private static Payload.MetaHeader header(NodeId node) {
        return new Payload.MetaHeader(node.value(), 1, 1L);
    }

    private record Sent(NodeId to, Payload msg) { }

    private static final class RecordingTransport implements Transport {
        final List<Sent> sent = new ArrayList<>();

        @Override public void send(NodeId to, Payload msg) {
            sent.add(new Sent(to, msg));
        }

        @Override public void send(Collection<NodeId> to, Payload msg) {
            to.forEach(peer -> send(peer, msg));
        }

        @Override public void listen(Listener listener) { }
        @Override public void start() { }
        @Override public void close() { }
    }

    private static final class FakeCall implements Transport.ClientCall {
        final List<ClientReply> replies = new ArrayList<>();
        boolean unavailable;
        boolean open = true;

        @Override public void reply(ClientReply reply) {
            replies.add(reply);
        }

        @Override public void unavailable(String why) {
            unavailable = true;
        }

        @Override public boolean isOpen() {
            return open;
        }
    }
}
