package io.shardbank.replica;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.Payload;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** ROADMAP 5.2: naming, arming and firing a crash point, with the halt replaced by a counter. */
class CrashPointsTest {

    private static final NodeId N1 = new NodeId(1);
    private static final Payload.MetaHeader HEADER = new Payload.MetaHeader(1, 1, 1);
    private static final Ballot BALLOT = new Ballot(1, N1);

    private final AtomicInteger halts = new AtomicInteger();
    private final ByteArrayOutputStream errBytes = new ByteArrayOutputStream();
    private final CrashPoints points = CrashPoints.forTest(N1, halts::incrementAndGet,
            new PrintStream(errBytes, true, StandardCharsets.UTF_8));

    @Test
    @DisplayName("a point is named after the payload type, plus the phase for Accept, Accepted and Commit")
    void names() {
        assertThat(CrashPoints.nameOf(new Payload.Accept(HEADER, BALLOT, 3, Phase.COMMIT, null)))
                .isEqualTo("before-send:Accept:C");
        assertThat(CrashPoints.nameOf(new Payload.Accepted(HEADER, BALLOT, 3, Phase.PREPARE)))
                .isEqualTo("before-send:Accepted:P");
        assertThat(CrashPoints.nameOf(new Payload.Commit(HEADER, BALLOT, 3, Phase.SINGLE)))
                .isEqualTo("before-send:Commit:N");
        assertThat(CrashPoints.nameOf(new Payload.TpcCommit(HEADER, TxnId.mint(BALLOT, 9))))
                .isEqualTo("before-send:TpcCommit");
        assertThat(CrashPoints.nameOf(new Payload.Heartbeat(HEADER, BALLOT, 0, 0)))
                .isEqualTo("before-send:Heartbeat");
        assertThat(CrashPoints.nameOf(new Payload.HeartbeatAck(HEADER, BALLOT, 0)))
                .isEqualTo("before-send:HeartbeatAck");
    }

    @Test
    @DisplayName("fires on the nth matching send, once: other messages and earlier hits pass through")
    void firesOnTheNthHit() {
        points.arm("before-send:Accept:C", 2);

        points.beforeSend(new Payload.Accept(HEADER, BALLOT, 3, Phase.PREPARE, null));
        points.beforeSend(new Payload.Commit(HEADER, BALLOT, 3, Phase.COMMIT));
        points.beforeSend(new Payload.Accept(HEADER, BALLOT, 3, Phase.COMMIT, null));
        assertThat(halts).as("first Accept:C is skipped").hasValue(0);

        points.beforeSend(new Payload.Accept(HEADER, BALLOT, 4, Phase.COMMIT, null));
        assertThat(halts).hasValue(1);
        assertThat(errBytes.toString(StandardCharsets.UTF_8))
                .as("the line crash-test.ps1 looks for").contains("CRASHPOINT before-send:Accept:C n1");

        points.beforeSend(new Payload.Accept(HEADER, BALLOT, 5, Phase.COMMIT, null));
        assertThat(halts).as("a fired point is spent").hasValue(1);
        assertThat(points.describe()).isEmpty();
    }

    @Test
    @DisplayName("before-reply fires on a client reply, not on a send")
    void beforeReply() {
        points.arm("before-reply", 1);
        points.beforeSend(new Payload.Heartbeat(HEADER, BALLOT, 0, 0));
        assertThat(halts).hasValue(0);
        points.beforeReply();
        assertThat(halts).hasValue(1);
    }

    @Test
    @DisplayName("disarm, and re-arming replaces what was armed")
    void disarmAndReplace() {
        points.arm("before-send:TpcCommit", 1);
        points.arm("before-send:TpcAck", 1);
        assertThat(points.describe()).contains("before-send:TpcAck (1 to go)");
        points.beforeSend(new Payload.TpcCommit(HEADER, TxnId.mint(BALLOT, 9)));
        assertThat(halts).as("replaced, so TpcCommit no longer fires").hasValue(0);

        points.disarm();
        assertThat(points.describe()).isEmpty();
    }

    @Test
    @DisplayName("a name no message can match is refused, so a typo cannot arm a point that never fires")
    void typosAreRefused() {
        assertThatThrownBy(() -> points.arm("before-send:TpcCommmit", 1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> points.arm("before-send:Accept", 1))
                .as("Accept needs its phase").isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> points.arm("before-send:Accept:X", 1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> points.arm("before-send:TpcAck:C", 1))
                .as("TpcAck has no phase").isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> points.arm("after-send:TpcAck", 1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> points.arm(null, 1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> points.arm("before-reply", 0)).isInstanceOf(IllegalArgumentException.class);
        assertThat(points.describe()).isEmpty();
    }

    @Test
    @DisplayName("a node started without --crashpoints cannot be armed")
    void disabledRefusesToArm() {
        CrashPoints off = CrashPoints.disabled();
        assertThat(off.enabled()).isFalse();
        assertThatThrownBy(() -> off.arm("before-reply", 1)).isInstanceOf(IllegalStateException.class);
    }
}
