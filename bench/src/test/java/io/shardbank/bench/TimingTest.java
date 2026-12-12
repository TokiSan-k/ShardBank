package io.shardbank.bench;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** ROADMAP 7.3's rule: when a request's latency starts. Times in ms for reading; the record takes any unit. */
class TimingTest {

    @Test
    @DisplayName("a client was free in time: latency runs from the send, and the timer's lateness is lag, not latency")
    void onTime() {
        // free at 5, due at 10, the sleep overslept to 11, answered at 14
        Timing t = new Timing(10, 5, 11, 14);
        assertThat(t.late()).isFalse();
        assertThat(t.responseNanos()).isEqualTo(3);
        assertThat(t.serviceNanos()).isEqualTo(3);
        assertThat(t.lagNanos()).isEqualTo(1);
        assertThat(t.waitNanos()).isZero();
    }

    @Test
    @DisplayName("every client was busy when it fell due: the wait for one IS latency - coordinated omission, corrected")
    void late() {
        // due at 10, no client free until 40 (a stall), sent at 40, answered at 43
        Timing t = new Timing(10, 40, 40, 43);
        assertThat(t.late()).isTrue();
        assertThat(t.responseNanos()).isEqualTo(33);
        assertThat(t.serviceNanos()).as("what a closed-loop tool would report").isEqualTo(3);
        assertThat(t.waitNanos()).isEqualTo(30);
        assertThat(t.lagNanos()).isZero();
    }

    @Test
    @DisplayName("free exactly when it fell due is on time")
    void exactlyDue() {
        assertThat(new Timing(10, 10, 10, 12).late()).isFalse();
    }

    @Test
    @DisplayName("closed loop: due the moment the client is free, so latency is the service time")
    void closedLoop() {
        Timing t = Timing.unpaced(100, 107);
        assertThat(t.late()).isFalse();
        assertThat(t.responseNanos()).isEqualTo(7).isEqualTo(t.serviceNanos());
        assertThat(t.lagNanos()).isZero();
    }

    @Test
    @DisplayName("System.nanoTime may be negative: only differences are used")
    void negativeClock() {
        Timing t = new Timing(-100, -130, -95, -90);
        assertThat(t.late()).isFalse();
        assertThat(t.responseNanos()).isEqualTo(5);
        assertThat(t.lagNanos()).isEqualTo(5);
    }
}
