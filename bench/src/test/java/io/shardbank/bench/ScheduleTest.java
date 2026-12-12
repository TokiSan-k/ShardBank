package io.shardbank.bench;

import io.shardbank.bench.BenchConfig.Arrivals;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

/** ROADMAP 7.3's open-loop clock. No sleeping: a schedule is arithmetic until a Runner waits on it. */
class ScheduleTest {

    private static final long SECOND = 1_000_000_000L;

    @Test
    @DisplayName("fixed: operation k is due at start + k / rate, exactly, and the last slot is the last one before the end")
    void fixedIsExact() {
        Schedule s = new Schedule(Arrivals.FIXED, 1000, 5 * SECOND, 6 * SECOND, 1);
        List<Schedule.Slot> slots = drain(s);
        assertThat(slots).hasSize(1000);
        for (int k = 0; k < slots.size(); k++) {
            assertThat(slots.get(k).k()).isEqualTo(k);
            assertThat(slots.get(k).dueNanos()).isEqualTo(5 * SECOND + k * 1_000_000L);
        }
    }

    @Test
    @DisplayName("past the end every claim is null, and stays null")
    void endIsFinal() {
        Schedule s = new Schedule(Arrivals.FIXED, 10, 0, SECOND, 1);
        drain(s);
        assertThat(s.claim()).isNull();
        assertThat(s.claim()).isNull();
        assertThat(s.dueBeforeEnd()).isEqualTo(10);
    }

    @Test
    @DisplayName("poisson: the mean gap is 1/rate, the gaps vary, and about rate x seconds fall in the window")
    void poissonRate() {
        Schedule s = new Schedule(Arrivals.POISSON, 2000, 0, 20 * SECOND, 3);
        List<Schedule.Slot> slots = drain(s);
        // 40000 expected; a Poisson count's standard deviation is sqrt(40000) = 200.
        assertThat(slots.size()).isBetween(39_000, 41_000);
        List<Long> gaps = new ArrayList<>();
        for (int i = 1; i < slots.size(); i++) {
            long gap = slots.get(i).dueNanos() - slots.get(i - 1).dueNanos();
            assertThat(gap).isNotNegative();
            gaps.add(gap);
        }
        double mean = gaps.stream().mapToLong(Long::longValue).average().orElseThrow();
        assertThat(mean).isCloseTo(500_000, within(15_000.0));
        // Exponential: about 1 - e^-1 = 63% of gaps are shorter than the mean - the bursts.
        long shorter = gaps.stream().filter(g -> g < 500_000).count();
        assertThat((double) shorter / gaps.size()).isCloseTo(0.632, within(0.02));
        assertThat(Collections.max(gaps)).isGreaterThan(3 * 500_000L);
    }

    @Test
    @DisplayName("the same seed gives the same due times; another seed, others")
    void poissonIsSeeded() {
        List<Schedule.Slot> a = drain(new Schedule(Arrivals.POISSON, 500, 0, SECOND, 7));
        List<Schedule.Slot> b = drain(new Schedule(Arrivals.POISSON, 500, 0, SECOND, 7));
        List<Schedule.Slot> c = drain(new Schedule(Arrivals.POISSON, 500, 0, SECOND, 8));
        assertThat(a).isEqualTo(b).isNotEqualTo(c);
    }

    @Test
    @DisplayName("dueBeforeEnd counts the slots never claimed too: what a run that kept up would have sent")
    void dueBeforeEndCountsTheRest() {
        Schedule s = new Schedule(Arrivals.FIXED, 100, 0, SECOND, 1);
        for (int i = 0; i < 30; i++) s.claim();
        assertThat(s.dueBeforeEnd()).isEqualTo(100);
    }

    @Test
    @DisplayName("threads claiming at once get every slot exactly once, in due order")
    void concurrentClaims() throws InterruptedException {
        Schedule s = new Schedule(Arrivals.POISSON, 50_000, 0, SECOND, 5);
        List<Schedule.Slot> claimed = Collections.synchronizedList(new ArrayList<>());
        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            threads.add(Thread.ofPlatform().start(() -> {
                Schedule.Slot slot;
                while ((slot = s.claim()) != null) claimed.add(slot);
            }));
        }
        for (Thread t : threads) t.join();
        List<Schedule.Slot> sorted = new ArrayList<>(claimed);
        sorted.sort((x, y) -> Long.compare(x.k(), y.k()));
        assertThat(sorted).isEqualTo(drain(new Schedule(Arrivals.POISSON, 50_000, 0, SECOND, 5)));
    }

    @Test
    @DisplayName("a schedule needs a positive rate")
    void positiveRate() {
        assertThatThrownBy(() -> new Schedule(Arrivals.FIXED, 0, 0, SECOND, 1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static List<Schedule.Slot> drain(Schedule s) {
        List<Schedule.Slot> out = new ArrayList<>();
        Schedule.Slot slot;
        while ((slot = s.claim()) != null) out.add(slot);
        return out;
    }
}
