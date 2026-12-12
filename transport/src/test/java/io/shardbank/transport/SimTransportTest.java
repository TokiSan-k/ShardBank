package io.shardbank.transport;

import io.shardbank.core.types.id.NodeId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.shardbank.transport.SimFixture.N1;
import static io.shardbank.transport.SimFixture.N2;
import static io.shardbank.transport.SimFixture.N3;
import static io.shardbank.transport.SimFixture.ping;
import static io.shardbank.transport.SimFixture.pong;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The per-node half: delivery through the queue, lifecycle guards, and teardown. */
class SimTransportTest {

    @Test
    @DisplayName("nothing is delivered until the scheduler runs")
    void deliveryIsNeverInline() {
        SimFixture f = SimFixture.fixedLatency(1L, 5);
        SimTransport t1 = f.node(N1);
        f.node(N2);

        t1.send(N2, ping(N1, 7));

        assertThat(f.received).isEmpty();          // send() only schedules
        f.advanceMillis(4);
        assertThat(f.received).isEmpty();          // not due yet
        f.advanceMillis(1);
        assertThat(f.received).containsExactly("n2<-n1#7@5ms");
    }

    @Test
    @DisplayName("the listener sees the sender, not the receiver")
    void listenerReceivesSenderId() {
        SimFixture f = SimFixture.fixedLatency(2L, 1);
        SimTransport t1 = f.node(N1);
        SimTransport t2 = f.node(N2);

        t1.send(N2, ping(N1, 1));
        t2.send(N1, pong(N2, 2));
        f.advanceMillis(10);

        assertThat(f.received).containsExactly("n2<-n1#1@1ms", "n1<-n2#2@1ms");
    }

    @Nested
    @DisplayName("self-send")
    class SelfSend {

        @Test
        @DisplayName("goes through the queue rather than being delivered inline")
        void goesThroughTheQueue() {
            SimFixture f = SimFixture.fixedLatency(3L, 5);
            SimTransport t1 = f.node(N1);

            t1.send(N1, ping(N1, 42));

            assertThat(f.received).isEmpty();
            f.advanceMillis(1);
            assertThat(f.received).containsExactly("n1<-n1#42@0ms");
        }

        @Test
        @DisplayName("uses the loopback delay, not the peer latency range")
        void usesLoopbackDelay() {
            SimFixture f = SimFixture.fixedLatency(4L, 50);
            f.net.setSelfLatencyNanos(2_000_000L);          // 2ms
            SimTransport t1 = f.node(N1);

            t1.send(N1, ping(N1, 1));
            f.advanceMillis(2);

            assertThat(f.received).containsExactly("n1<-n1#1@2ms");
        }

        @Test
        @DisplayName("is exempt from drops - a node cannot lose a packet to itself")
        void isExemptFromDrops() {
            SimFixture f = SimFixture.fixedLatency(5L, 1);
            f.net.setDropRate(1.0);
            SimTransport t1 = f.node(N1);
            f.node(N2);

            t1.send(N2, ping(N1, 1));                       // dropped
            t1.send(N1, ping(N1, 2));                       // survives
            f.advanceMillis(10);

            assertThat(f.received).containsExactly("n1<-n1#2@0ms");
        }

        @Test
        @DisplayName("is exempt from partitions - a node cannot be cut off from itself")
        void isExemptFromPartitions() {
            SimFixture f = SimFixture.fixedLatency(6L, 1);
            SimTransport t1 = f.node(N1);
            f.node(N2);
            f.net.partition(java.util.Set.of(N1), java.util.Set.of(N2));

            t1.send(N1, ping(N1, 9));
            f.advanceMillis(10);

            assertThat(f.received).containsExactly("n1<-n1#9@0ms");
        }

        @Test
        @DisplayName("draws no randomness, so it cannot shift the fault stream")
        void doesNotPerturbTheRngStream() {
            long withSelfSends = runAndDigest(true);
            long withoutSelfSends = runAndDigest(false);
            assertThat(withSelfSends).isEqualTo(withoutSelfSends);
        }

        /** Sends the same peer traffic either way; the self-sends must not change the draws. */
        private long runAndDigest(boolean alsoSendToSelf) {
            SimFixture f = new SimFixture(77L);
            f.net.setLatencyRangeMillis(1, 40).setDropRate(0.3).setDuplicateRate(0.2);
            SimTransport t1 = f.node(N1);
            f.node(N2);

            for (int i = 0; i < 50; i++) {
                if (alsoSendToSelf) {
                    t1.send(N1, ping(N1, 10_000 + i));
                }
                t1.send(N2, ping(N1, i));
            }
            f.advanceMillis(500);

            return f.received.stream()
                    .filter(line -> line.startsWith("n2<-"))   // peer traffic only
                    .reduce("", (acc, line) -> acc + line)
                    .hashCode();
        }
    }

    @Nested
    @DisplayName("lifecycle")
    class Lifecycle {

        @Test
        void listenAfterStartIsRejected() {
            SimFixture f = new SimFixture(10L);
            SimTransport t1 = f.node(N1);

            assertThatThrownBy(() -> t1.listen((from, msg) -> { }))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("before start()");
        }

        @Test
        void startWithoutListenerIsRejected() {
            SimFixture f = new SimFixture(11L);
            SimTransport bare = f.bareNode(N1);

            assertThatThrownBy(bare::start)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("no listener registered");
        }

        @Test
        void startTwiceIsRejected() {
            SimFixture f = new SimFixture(12L);
            SimTransport t1 = f.node(N1);

            assertThatThrownBy(t1::start)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("already started");
        }

        @Test
        void sendBeforeStartIsRejected() {
            SimFixture f = new SimFixture(13L);
            SimTransport bare = f.bareNode(N1);
            bare.listen((from, msg) -> { });

            assertThatThrownBy(() -> bare.send(N2, ping(N1, 1)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("before start()");
        }

        @Test
        void sendAfterCloseIsRejected() {
            SimFixture f = new SimFixture(14L);
            SimTransport t1 = f.node(N1);
            f.node(N2);
            t1.close();

            assertThatThrownBy(() -> t1.send(N2, ping(N1, 1)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("after close()");
        }

        @Test
        void sendToUnknownNodeIsRejected() {
            SimFixture f = new SimFixture(15L);
            SimTransport t1 = f.node(N1);

            assertThatThrownBy(() -> t1.send(new NodeId(99), ping(N1, 1)))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("no such node");
        }

        @Test
        void registeringTheSameNodeTwiceIsRejected() {
            SimFixture f = new SimFixture(16L);
            f.node(N1);
            SimTransport duplicate = f.bareNode(N1);
            duplicate.listen((from, msg) -> { });

            assertThatThrownBy(duplicate::start)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("already on this network");
        }

        @Test
        @DisplayName("close() drops what was still in flight to that node")
        void closeDropsInFlight() {
            SimFixture f = SimFixture.fixedLatency(17L, 10);
            SimTransport t1 = f.node(N1);
            SimTransport t2 = f.node(N2);

            t1.send(N2, ping(N1, 1));
            f.advanceMillis(5);            // still on the wire
            t2.close();
            f.advanceMillis(20);

            assertThat(f.received).isEmpty();
            assertThat(f.net.stats().dropped()).isEqualTo(1);
            assertThat(f.net.nodes()).containsExactly(N1);
        }

        @Test
        void closeIsIdempotentAndSafeBeforeStart() {
            SimFixture f = new SimFixture(18L);
            SimTransport t1 = f.node(N1);
            t1.close();
            t1.close();                     // no throw

            SimTransport neverStarted = f.bareNode(N3);
            neverStarted.close();           // no throw
            assertThat(f.net.nodes()).isEmpty();
        }
    }

    @Test
    @DisplayName("a listener that throws propagates - in simulation that is the bug we want")
    void listenerExceptionsPropagate() {
        SimFixture f = SimFixture.fixedLatency(19L, 1);
        SimTransport t1 = f.node(N1);
        SimTransport t2 = f.bareNode(N2);
        t2.listen((from, msg) -> {
            throw new IllegalStateException("boom");
        });
        t2.start();

        t1.send(N2, ping(N1, 1));

        assertThatThrownBy(() -> f.advanceMillis(5))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("boom");
    }

    @Test
    void nodeIdIsExposed() {
        SimFixture f = new SimFixture(20L);
        assertThat(f.bareNode(N2).nodeId()).isEqualTo(N2);
    }

    @Test
    void threeNodesAllSeeEachOther() {
        SimFixture f = SimFixture.fixedLatency(21L, 2);
        SimTransport t1 = f.node(N1);
        f.node(N2);
        f.node(N3);

        t1.send(N2, ping(N1, 1));
        t1.send(N3, ping(N1, 2));
        f.advanceMillis(5);

        assertThat(f.received).containsExactlyInAnyOrder("n2<-n1#1@2ms", "n3<-n1#2@2ms");
        assertThat(f.net.nodes()).containsExactly(N1, N2, N3);
        assertThat(List.copyOf(f.net.nodes())).isSorted();
    }
}
