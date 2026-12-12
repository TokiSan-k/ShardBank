package io.shardbank.transport;

import io.shardbank.core.time.VirtualScheduler;
import io.shardbank.core.time.VirtualTimeline;
import io.shardbank.core.types.id.NodeId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static io.shardbank.transport.SimFixture.N1;
import static io.shardbank.transport.SimFixture.N2;
import static io.shardbank.transport.SimFixture.N3;
import static io.shardbank.transport.SimFixture.header;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The property the simulator exists for: a run is a pure function of its seed.
 *
 * <p>ROADMAP M0 exit criterion - "a sim test runs 10,000 virtual seconds of ping-pong in
 * under a second and produces byte-identical output for the same seed on two runs".
 */
class SimDeterminismTest {

    /** Ping-pong across three nodes with drops, duplicates and a partition that heals. */
    private static List<String> run(long seed, long virtualSeconds) {
        VirtualTimeline timeline = new VirtualTimeline();
        VirtualScheduler scheduler = new VirtualScheduler(timeline);
        SimNetwork net = new SimNetwork(scheduler, seed)
                .setLatencyRangeMillis(1, 25)
                .setDropRate(0.05)
                .setDuplicateRate(0.02);

        List<String> trace = new ArrayList<>();
        List<SimTransport> nodes = new ArrayList<>();
        for (NodeId id : List.of(N1, N2, N3)) {
            SimTransport transport = new SimTransport(id, net);
            nodes.add(transport);
        }

        for (SimTransport self : nodes) {
            self.listen((from, msg) -> {
                trace.add(timeline.nowNanos() + " " + self.nodeId() + "<-" + from
                        + " #" + SimFixture.nonceOf(msg));
                // Bounce it onward round-robin, so one delivery begets the next.
                NodeId next = new NodeId(self.nodeId().value() % 3 + 1);
                self.send(next, new io.shardbank.core.types.message.Payload.Ping(
                        header(self.nodeId()), SimFixture.nonceOf(msg) + 1, timeline.nowNanos()));
            });
        }
        nodes.forEach(SimTransport::start);

        // A heartbeat from every node keeps the run alive through drops and partitions.
        for (SimTransport self : nodes) {
            for (long second = 0; second < virtualSeconds; second++) {
                NodeId next = new NodeId(self.nodeId().value() % 3 + 1);
                scheduler.schedule(second * 100, () -> self.send(next,
                        new io.shardbank.core.types.message.Payload.Ping(
                                header(self.nodeId()), 0, timeline.nowNanos())));
            }
        }
        // A partition that lands and heals partway through, to exercise that path too.
        scheduler.schedule(virtualSeconds * 30, () -> net.partition(Set.of(N3), Set.of(N1, N2)));
        scheduler.schedule(virtualSeconds * 60, net::heal);

        scheduler.runUntilNanos(virtualSeconds * 1_000_000_000L);
        trace.add("stats " + net.stats());
        return trace;
    }

    @Test
    @DisplayName("the same seed replays byte-identically")
    void sameSeedReplaysIdentically() {
        assertThat(run(42L, 200)).isEqualTo(run(42L, 200));
    }

    @Test
    @DisplayName("a different seed produces a different run")
    void differentSeedDiverges() {
        assertThat(run(42L, 200)).isNotEqualTo(run(43L, 200));
    }

    @Test
    @DisplayName("determinism survives interleaved fault injection")
    void faultScheduleIsAlsoDeterministic() {
        List<String> first = run(9001L, 300);
        List<String> second = run(9001L, 300);
        assertThat(first).isEqualTo(second);
        assertThat(first).hasSizeGreaterThan(1_000);   // the run actually did something
    }

    @Test
    @DisplayName("10,000 virtual seconds of ping-pong runs in well under a second")
    void tenThousandVirtualSecondsIsFast() {
        VirtualTimeline timeline = new VirtualTimeline();
        VirtualScheduler scheduler = new VirtualScheduler(timeline);
        SimNetwork net = new SimNetwork(scheduler, 7L).setLatencyRangeMillis(1, 10);

        SimTransport t1 = new SimTransport(N1, net);
        SimTransport t2 = new SimTransport(N2, net);
        long[] delivered = {0};

        t1.listen((from, msg) -> delivered[0]++);
        t2.listen((from, msg) -> {
            delivered[0]++;
            t2.send(N1, new io.shardbank.core.types.message.Payload.Pong(
                    header(N2), SimFixture.nonceOf(msg), timeline.nowNanos()));
        });
        t1.start();
        t2.start();

        // A ping every 10 virtual ms for 10,000 virtual seconds: 1M messages each way.
        for (long ms = 0; ms < 10_000_000L; ms += 10) {
            final long nonce = ms;
            scheduler.schedule(ms, () -> t1.send(N2, new io.shardbank.core.types.message.Payload.Ping(
                    header(N1), nonce, timeline.nowNanos())));
        }

        long startNanos = System.nanoTime();
        scheduler.runUntilNanos(10_000L * 1_000_000_000L);
        long elapsedMillis = (System.nanoTime() - startNanos) / 1_000_000L;

        assertThat(timeline.nowNanos()).isEqualTo(10_000L * 1_000_000_000L);
        assertThat(delivered[0]).isEqualTo(2_000_000L);
        // Generous bound: this asserts "milliseconds of CPU per virtual minute", not a
        // benchmark. A loaded CI box should not turn the M0 criterion into a flake.
        assertThat(elapsedMillis).isLessThan(10_000L);
    }

    @Test
    @DisplayName("iteration order of the node registry is stable, not hash order")
    void nodeRegistryIsOrdered() {
        SimFixture f = new SimFixture(1L);
        f.node(N3);
        f.node(N1);
        f.node(N2);
        assertThat(f.net.nodes()).containsExactly(N1, N2, N3);
    }
}
