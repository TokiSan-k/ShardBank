package io.shardbank.replica;

import io.shardbank.core.time.ManualClock;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.message.Payload;
import io.shardbank.transport.Transport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Drives {@link PingService} over a recording {@link Transport}, so the assertions are about
 * the protocol rather than about gRPC; {@code transport/} has its own tests for the wire.
 *
 * <p>Two disciplines make this deterministic despite the loop being a real thread:
 * the default interval is long enough that {@code start()} produces exactly one round and no
 * tick fires again mid-test, and every {@link ManualClock} mutation happens INSIDE a loop
 * task. {@code ManualClock} is documented as not thread-safe, and advancing it from the test
 * thread while the loop reads it would be a data race in the test itself.
 */
class PingServiceTest {

    private static final NodeId N1 = new NodeId(1);
    private static final NodeId N2 = new NodeId(2);
    private static final NodeId N3 = new NodeId(3);

    /** Long enough that only the round from start() happens, unless a test asks otherwise. */
    private static final long ONE_ROUND_ONLY = 60_000L;

    private final ManualClock clock = new ManualClock();
    private final RecordingTransport transport = new RecordingTransport();
    private final NodeLoop loop = new ThreadedNodeLoop("test");

    private PingService pings;

    @BeforeEach void setUp() {
        loop.start();
        pings = serviceWithInterval(ONE_ROUND_ONLY);
    }

    @AfterEach void tearDown() {
        loop.close();
    }

    private PingService serviceWithInterval(long intervalMillis) {
        return new PingService(N1, 1, List.of(N1, N2, N3), () -> 7L,
                transport, clock, loop, intervalMillis);
    }

    @Test void pingsEveryPeerButItself() {
        onLoop(pings::start);

        List<Sent> sent = transport.awaitCount(2);
        assertThat(sent).extracting(Sent::to).containsExactly(N2, N3);
        assertThat(sent).allSatisfy(s -> assertThat(s.msg()).isInstanceOf(Payload.Ping.class));
    }

    @Test void stampsTheOutboundHeaderFromSelf() {
        onLoop(pings::start);

        Payload.MetaHeader h = transport.awaitCount(1).getFirst().msg().header();
        assertThat(h.senderNodeId()).isEqualTo(1);
        assertThat(h.senderClusterId()).isEqualTo(1);
        assertThat(h.shardEpoch()).isEqualTo(7L);
    }

    @Test void echoesNonceAndTimestampVerbatim() {
        onLoop(() -> pings.onMessage(N2, new Payload.Ping(peerHeader(), 42L, 999_000L)));

        Sent reply = transport.awaitCount(1).getFirst();
        assertThat(reply.to()).isEqualTo(N2);
        assertThat(reply.msg()).isInstanceOfSatisfying(Payload.Pong.class, pong -> {
            assertThat(pong.nonce()).isEqualTo(42L);
            // The peer's monotonic origin is not ours; substituting our own clock here would
            // hand the originator a garbage RTT.
            assertThat(pong.sentAtNanos()).isEqualTo(999_000L);
        });
    }

    @Test void recordsRoundTripTimeFromTheEchoedTimestamp() {
        onLoop(pings::start);
        long nonce = nonceOf(transport.awaitCount(1).getFirst());

        onLoop(() -> {
            clock.advanceNanos(5_000_000L);
            pings.onMessage(N2, new Payload.Pong(peerHeader(), nonce, 0L));
        });

        assertThat(livenessOf(N2).lastRttNanos()).isEqualTo(5_000_000L);
        assertThat(livenessOf(N2).pongsReceived()).isEqualTo(1);
    }

    @Test void duplicatePongRecordsOneSample() {
        onLoop(pings::start);
        long nonce = nonceOf(transport.awaitCount(1).getFirst());
        Payload.Pong pong = new Payload.Pong(peerHeader(), nonce, 0L);

        onLoop(() -> {
            clock.advanceNanos(5_000_000L);
            pings.onMessage(N2, pong);
        });
        onLoop(() -> {
            clock.advanceNanos(3_000_000L);
            pings.onMessage(N2, pong);          // the duplicate section 3 promises will happen
        });

        PingService.PeerLiveness n2 = livenessOf(N2);
        assertThat(n2.pongsReceived()).isEqualTo(1);
        assertThat(n2.staleOrDuplicatePongs()).isEqualTo(1);
        assertThat(n2.lastRttNanos()).isEqualTo(5_000_000L);   // not the 8ms of the replay
    }

    @Test void staleNonceIsIgnored() {
        onLoop(pings::start);
        transport.awaitCount(1);

        onLoop(() -> pings.onMessage(N2, new Payload.Pong(peerHeader(), 99_999L, 0L)));

        assertThat(livenessOf(N2).pongsReceived()).isZero();
        assertThat(livenessOf(N2).staleOrDuplicatePongs()).isEqualTo(1);
    }

    @Test void pongFromANonPeerIsIgnored() {
        onLoop(pings::start);
        transport.awaitCount(1);

        onLoop(() -> pings.onMessage(new NodeId(9), new Payload.Pong(peerHeader(), 1L, 0L)));

        assertThat(livenessOf(N2).pongsReceived()).isZero();
        assertThat(livenessOf(N3).pongsReceived()).isZero();
    }

    @Test void anUnreachablePeerDoesNotStopTheOthers() {
        transport.failSendsTo(N2);
        onLoop(pings::start);

        assertThat(transport.awaitCount(1)).extracting(Sent::to).containsExactly(N3);
        assertThat(livenessOf(N2).pingsSent()).isEqualTo(1);   // attempted, counted, dropped
    }

    @Test void theTickKeepsFiringAfterASendFailure() {
        transport.failSendsTo(N2);
        PingService fast = serviceWithInterval(20L);
        onLoop(fast::start);

        // Three successive ticks still reach N3 even though every N2 send throws.
        assertThat(transport.awaitCount(3)).extracting(Sent::to).containsOnly(N3);
        onLoop(fast::stop);
    }

    @Test void unansweredPingsAreCountedButNeverActedOn() {
        PingService fast = serviceWithInterval(20L);
        onLoop(fast::start);
        transport.awaitCount(4);            // two rounds to N2 and N3, none answered
        onLoop(fast::stop);

        assertThat(livenessOfIn(fast, N2).unanswered()).isGreaterThanOrEqualTo(1);
        assertThat(livenessOfIn(fast, N2).pongsReceived()).isZero();
    }

    @Test void stateIsLoopConfined() {
        onLoop(pings::start);

        // From the test thread, not the loop thread. State here is deliberately
        // unsynchronized, so touching it off-loop must fail loudly rather than corrupt it.
        assertThat(loop.onLoopThread()).isFalse();
        assertThatThrownBy(() -> pings.onMessage(N2, new Payload.Ping(peerHeader(), 1L, 0L)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("loop-confined");
    }

    // ---- helpers ----------------------------------------------------------

    private static Payload.MetaHeader peerHeader() {
        return new Payload.MetaHeader(2, 1, 7L);
    }

    private static long nonceOf(Sent sent) {
        return ((Payload.Ping) sent.msg()).nonce();
    }

    private PingService.PeerLiveness livenessOf(NodeId peer) {
        return livenessOfIn(pings, peer);
    }

    private PingService.PeerLiveness livenessOfIn(PingService service, NodeId peer) {
        return call(service::snapshot).stream()
                .filter(p -> p.peer().equals(peer))
                .findFirst()
                .orElseThrow();
    }

    /** Runs {@code task} on the loop thread and waits, so assertions see its effects. */
    private void onLoop(Runnable task) {
        call(() -> {
            task.run();
            return null;
        });
    }

    private <T> T call(Supplier<T> task) {
        CompletableFuture<T> done = new CompletableFuture<>();
        loop.submit(() -> {
            try {
                done.complete(task.get());
            } catch (Throwable t) {
                done.completeExceptionally(t);
            }
        });
        try {
            return done.get(5, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RuntimeException re) throw re;
            throw new AssertionError(e.getCause());
        } catch (InterruptedException | TimeoutException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("loop did not run the task", e);
        }
    }

    private record Sent(NodeId to, Payload msg) { }

    /** Records sends, and can be told to throw for one peer the way a dead channel would. */
    private static final class RecordingTransport implements Transport {
        private final List<Sent> sent = new ArrayList<>();
        private final List<NodeId> failing = new ArrayList<>();

        synchronized void failSendsTo(NodeId peer) {
            failing.add(peer);
        }

        @Override public synchronized void send(NodeId to, Payload msg) {
            if (failing.contains(to)) throw new IllegalStateException("peer down: " + to);
            sent.add(new Sent(to, msg));
            notifyAll();
        }

        @Override public synchronized void send(Collection<NodeId> to, Payload msg) {
            for (NodeId peer : to) send(peer, msg);
        }

        synchronized List<Sent> awaitCount(int n) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (sent.size() < n) {
                long leftMillis = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
                if (leftMillis <= 0) {
                    throw new AssertionError("wanted " + n + " sends, saw " + sent.size() + ": " + sent);
                }
                try {
                    wait(leftMillis);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            }
            return List.copyOf(sent.subList(0, n));
        }

        @Override public void listen(Listener listener) { }
        @Override public void start() { }
        @Override public void close() { }
    }
}
