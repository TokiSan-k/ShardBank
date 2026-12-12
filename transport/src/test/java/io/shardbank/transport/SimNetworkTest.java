package io.shardbank.transport;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static io.shardbank.transport.SimFixture.N1;
import static io.shardbank.transport.SimFixture.N2;
import static io.shardbank.transport.SimFixture.N3;
import static io.shardbank.transport.SimFixture.ping;
import static io.shardbank.transport.SimFixture.pong;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The fault model: latency, reordering, drops, duplicates, partitions and pauses. */
class SimNetworkTest {

    @Nested
    @DisplayName("latency")
    class Latency {

        @Test
        void drawnDelayLandsInsideTheConfiguredRange() {
            SimFixture f = new SimFixture(100L);
            f.net.setLatencyRangeMillis(20, 30);
            SimTransport t1 = f.node(N1);
            f.node(N2);

            t1.send(N2, ping(N1, 1));
            f.advanceMillis(19);
            assertThat(f.received).isEmpty();          // never earlier than the minimum
            f.advanceMillis(11);
            assertThat(f.received).hasSize(1);         // never later than the maximum
        }

        @Test
        @DisplayName("reordering is emergent: a later send with a shorter draw arrives first")
        void messagesReorderWhenLatenciesDiffer() {
            SimFixture f = new SimFixture(101L);
            f.net.setLatencyRangeMillis(1, 200);
            SimTransport t1 = f.node(N1);
            f.node(N2);

            List<String> sentOrder = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                t1.send(N2, ping(N1, i));
                sentOrder.add("n2<-n1#" + i);
            }
            f.advanceMillis(500);

            List<String> arrivalOrder = f.received.stream()
                    .map(line -> line.substring(0, line.indexOf('@')))
                    .toList();

            assertThat(arrivalOrder).containsExactlyInAnyOrderElementsOf(sentOrder);
            assertThat(arrivalOrder).isNotEqualTo(sentOrder);   // nothing sorts; the queue did this
        }

        @Test
        void equalBoundsGiveAFixedLatencyNetwork() {
            SimFixture f = SimFixture.fixedLatency(102L, 7);
            SimTransport t1 = f.node(N1);
            f.node(N2);

            t1.send(N2, ping(N1, 1));
            t1.send(N2, ping(N1, 2));
            f.advanceMillis(7);

            assertThat(f.received).containsExactly("n2<-n1#1@7ms", "n2<-n1#2@7ms");
        }
    }

    @Nested
    @DisplayName("drops and duplicates")
    class DropsAndDuplicates {

        @Test
        void dropRateOneDeliversNothingBetweenPeers() {
            SimFixture f = SimFixture.fixedLatency(110L, 1);
            f.net.setDropRate(1.0);
            SimTransport t1 = f.node(N1);
            f.node(N2);

            for (int i = 0; i < 10; i++) {
                t1.send(N2, ping(N1, i));
            }
            f.advanceMillis(50);

            assertThat(f.received).isEmpty();
            assertThat(f.net.stats().dropped()).isEqualTo(10);
            assertThat(f.net.stats().delivered()).isZero();
        }

        @Test
        void dropRateZeroDeliversEverything() {
            SimFixture f = SimFixture.fixedLatency(111L, 1);
            SimTransport t1 = f.node(N1);
            f.node(N2);

            for (int i = 0; i < 10; i++) {
                t1.send(N2, ping(N1, i));
            }
            f.advanceMillis(50);

            assertThat(f.received).hasSize(10);
            assertThat(f.net.stats().dropped()).isZero();
        }

        @Test
        void aPartialDropRateLosesSomeButNotAll() {
            SimFixture f = SimFixture.fixedLatency(112L, 1);
            f.net.setDropRate(0.5);
            SimTransport t1 = f.node(N1);
            f.node(N2);

            for (int i = 0; i < 200; i++) {
                t1.send(N2, ping(N1, i));
            }
            f.advanceMillis(50);

            SimNetwork.Stats stats = f.net.stats();
            assertThat(stats.sent()).isEqualTo(200);
            assertThat(stats.delivered()).isBetween(60L, 140L);   // wide: this is one fixed seed
            assertThat(stats.delivered() + stats.dropped()).isEqualTo(200);
        }

        @Test
        void duplicateRateOneDeliversEveryMessageTwice() {
            SimFixture f = SimFixture.fixedLatency(113L, 3);
            f.net.setDuplicateRate(1.0);
            SimTransport t1 = f.node(N1);
            f.node(N2);

            t1.send(N2, ping(N1, 1));
            f.advanceMillis(10);

            assertThat(f.received).containsExactly("n2<-n1#1@3ms", "n2<-n1#1@3ms");
            assertThat(f.net.stats().duplicated()).isEqualTo(1);
            assertThat(f.net.stats().delivered()).isEqualTo(2);
        }

        @Test
        @DisplayName("a duplicate draws its own latency, so it can overtake the original")
        void duplicatesDrawTheirOwnLatency() {
            SimFixture f = new SimFixture(114L);
            f.net.setLatencyRangeMillis(1, 100).setDuplicateRate(1.0);
            SimTransport t1 = f.node(N1);
            f.node(N2);

            for (int i = 0; i < 10; i++) {
                t1.send(N2, ping(N1, i));
            }
            f.advanceMillis(300);

            assertThat(f.received).hasSize(20);
            // If both copies always shared a latency, every pair would be adjacent.
            List<String> nonces = f.received.stream()
                    .map(line -> line.substring(line.indexOf('#'), line.indexOf('@')))
                    .toList();
            boolean allPairsAdjacent = true;
            for (int i = 0; i < nonces.size(); i += 2) {
                if (!nonces.get(i).equals(nonces.get(i + 1))) {
                    allPairsAdjacent = false;
                    break;
                }
            }
            assertThat(allPairsAdjacent).isFalse();
        }
    }

    @Nested
    @DisplayName("partitions")
    class Partitions {

        @Test
        void symmetricPartitionBlocksBothDirections() {
            SimFixture f = SimFixture.fixedLatency(120L, 2);
            SimTransport t1 = f.node(N1);
            SimTransport t2 = f.node(N2);
            f.net.partition(Set.of(N1), Set.of(N2));

            t1.send(N2, ping(N1, 1));
            t2.send(N1, pong(N2, 2));
            f.advanceMillis(20);

            assertThat(f.received).isEmpty();
            assertThat(f.net.isLinkUp(N1, N2)).isFalse();
            assertThat(f.net.isLinkUp(N2, N1)).isFalse();
        }

        @Test
        @DisplayName("an asymmetric cut lets B hear A while A hears nothing back")
        void asymmetricCutBlocksOneDirectionOnly() {
            SimFixture f = SimFixture.fixedLatency(121L, 2);
            SimTransport t1 = f.node(N1);
            SimTransport t2 = f.node(N2);
            f.net.setLinkUp(N1, N2, false);

            t1.send(N2, ping(N1, 1));       // blocked
            t2.send(N1, pong(N2, 2));       // still gets through
            f.advanceMillis(20);

            assertThat(f.received).containsExactly("n1<-n2#2@2ms");
            assertThat(f.net.isLinkUp(N1, N2)).isFalse();
            assertThat(f.net.isLinkUp(N2, N1)).isTrue();
        }

        @Test
        void aMinorityIsIsolatedFromTheMajority() {
            SimFixture f = SimFixture.fixedLatency(122L, 2);
            SimTransport t1 = f.node(N1);
            SimTransport t2 = f.node(N2);
            f.node(N3);
            f.net.partition(Set.of(N3), Set.of(N1, N2));

            t1.send(N2, ping(N1, 1));       // inside the majority: fine
            t1.send(N3, ping(N1, 2));       // across the cut: blocked
            t2.send(N3, ping(N2, 3));       // across the cut: blocked
            f.advanceMillis(20);

            assertThat(f.received).containsExactly("n2<-n1#1@2ms");
        }

        @Test
        void healRestoresEveryCutLink() {
            SimFixture f = SimFixture.fixedLatency(123L, 2);
            SimTransport t1 = f.node(N1);
            f.node(N2);
            f.net.partition(Set.of(N1), Set.of(N2));

            t1.send(N2, ping(N1, 1));
            f.advanceMillis(20);
            assertThat(f.received).isEmpty();

            f.net.heal();
            t1.send(N2, ping(N1, 2));
            f.advanceMillis(20);

            assertThat(f.received).containsExactly("n2<-n1#2@22ms");
            assertThat(f.net.isLinkUp(N1, N2)).isTrue();
        }

        @Test
        @DisplayName("messages already in flight when the cut lands still arrive")
        void inFlightMessagesSurviveALaterCut() {
            SimFixture f = SimFixture.fixedLatency(124L, 10);
            SimTransport t1 = f.node(N1);
            f.node(N2);

            t1.send(N2, ping(N1, 1));
            f.advanceMillis(5);
            f.net.partition(Set.of(N1), Set.of(N2));   // cut mid-flight
            f.advanceMillis(20);

            assertThat(f.received).containsExactly("n2<-n1#1@10ms");
        }

        @Test
        void partitionRejectsANodeOnBothSides() {
            SimFixture f = new SimFixture(125L);
            assertThatThrownBy(() -> f.net.partition(Set.of(N1, N2), Set.of(N2)))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("both sides");
        }
    }

    @Nested
    @DisplayName("pause and resume")
    class PauseResume {

        @Test
        void pauseHoldsInboundUntilResume() {
            SimFixture f = SimFixture.fixedLatency(130L, 5);
            SimTransport t1 = f.node(N1);
            f.node(N2);
            f.net.pause(N2);

            t1.send(N2, ping(N1, 1));
            f.advanceMillis(50);

            assertThat(f.received).isEmpty();
            assertThat(f.net.isPaused(N2)).isTrue();
            assertThat(f.net.stats().held()).isEqualTo(1);

            f.net.resume(N2);
            f.advanceMillis(1);

            assertThat(f.received).containsExactly("n2<-n1#1@50ms");
            assertThat(f.net.isPaused(N2)).isFalse();
        }

        @Test
        @DisplayName("held messages are released in arrival order, not send order")
        void resumeReleasesInArrivalOrder() {
            SimFixture f = new SimFixture(131L);
            f.net.setLatencyRangeMillis(1, 100);
            SimTransport t1 = f.node(N1);
            f.node(N2);
            f.net.pause(N2);

            for (int i = 0; i < 8; i++) {
                t1.send(N2, ping(N1, i));
            }
            f.advanceMillis(200);
            assertThat(f.received).isEmpty();

            f.net.resume(N2);
            f.advanceMillis(1);

            assertThat(f.received).hasSize(8);
            // Arrival order was already scrambled by the latency draws; resume preserves it.
            List<String> nonces = f.received.stream()
                    .map(line -> line.substring(line.indexOf('#') + 1, line.indexOf('@')))
                    .toList();
            assertThat(nonces).isNotEqualTo(List.of("0", "1", "2", "3", "4", "5", "6", "7"));
        }

        @Test
        @DisplayName("a paused node's own sends are discarded - it is not executing")
        void pausedNodeOutboundIsDiscarded() {
            SimFixture f = SimFixture.fixedLatency(132L, 5);
            f.node(N1);
            SimTransport t2 = f.node(N2);
            f.net.pause(N2);

            t2.send(N1, pong(N2, 1));
            f.advanceMillis(50);

            assertThat(f.received).isEmpty();
            assertThat(f.net.stats().dropped()).isEqualTo(1);
            assertThat(f.net.stats().held()).isZero();
        }

        @Test
        void pausingOneNodeLeavesTheOthersAlone() {
            SimFixture f = SimFixture.fixedLatency(133L, 2);
            SimTransport t1 = f.node(N1);
            f.node(N2);
            f.node(N3);
            f.net.pause(N3);

            t1.send(N2, ping(N1, 1));
            t1.send(N3, ping(N1, 2));
            f.advanceMillis(20);

            assertThat(f.received).containsExactly("n2<-n1#1@2ms");
        }

        @Test
        void resumingANodeThatWasNeverPausedIsANoop() {
            SimFixture f = SimFixture.fixedLatency(134L, 2);
            SimTransport t1 = f.node(N1);
            f.node(N2);

            f.net.resume(N2);
            t1.send(N2, ping(N1, 1));
            f.advanceMillis(20);

            assertThat(f.received).containsExactly("n2<-n1#1@2ms");
        }

        @Test
        @DisplayName("re-pausing before resume holds the released messages again")
        void rePauseHoldsAgain() {
            SimFixture f = SimFixture.fixedLatency(135L, 5);
            SimTransport t1 = f.node(N1);
            f.node(N2);
            f.net.pause(N2);

            t1.send(N2, ping(N1, 1));
            f.advanceMillis(20);
            f.net.resume(N2);
            f.net.pause(N2);                 // paused again before the redelivery runs
            f.advanceMillis(20);

            assertThat(f.received).isEmpty();

            f.net.resume(N2);
            f.advanceMillis(1);
            assertThat(f.received).hasSize(1);
        }

        @Test
        void healDoesNotResumePausedNodes() {
            SimFixture f = SimFixture.fixedLatency(136L, 2);
            f.node(N1);
            f.node(N2);
            f.net.pause(N2);

            f.net.heal();

            assertThat(f.net.isPaused(N2)).isTrue();
        }
    }

    @Nested
    @DisplayName("configuration guards")
    class Guards {

        @Test
        void rejectsRatesOutsideZeroToOne() {
            SimFixture f = new SimFixture(140L);
            assertThatThrownBy(() -> f.net.setDropRate(-0.1))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("dropRate");
            assertThatThrownBy(() -> f.net.setDropRate(1.5))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> f.net.setDuplicateRate(Double.NaN))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("duplicateRate");
        }

        @Test
        void rejectsAnInvertedOrNegativeLatencyRange() {
            SimFixture f = new SimFixture(141L);
            assertThatThrownBy(() -> f.net.setLatencyRangeMillis(50, 10))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("max latency");
            assertThatThrownBy(() -> f.net.setLatencyRangeNanos(-1, 10))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(">= 0");
            assertThatThrownBy(() -> f.net.setSelfLatencyNanos(-1))
                    .isInstanceOf(IllegalArgumentException.class);
        }

        @Test
        void exposesTheSeedItWasBuiltFrom() {
            assertThat(new SimFixture(4242L).net.seed()).isEqualTo(4242L);
        }
    }

    @Test
    @DisplayName("stats account for every message that was sent")
    void statsBalance() {
        SimFixture f = SimFixture.fixedLatency(150L, 2);
        f.net.setDropRate(0.3).setDuplicateRate(0.3);
        SimTransport t1 = f.node(N1);
        f.node(N2);

        for (int i = 0; i < 100; i++) {
            t1.send(N2, ping(N1, i));
        }
        f.advanceMillis(50);

        SimNetwork.Stats stats = f.net.stats();
        assertThat(stats.sent()).isEqualTo(100);
        assertThat(stats.delivered()).isEqualTo(100 - stats.dropped() + stats.duplicated());
        assertThat(f.received).hasSize((int) stats.delivered());
    }
}
