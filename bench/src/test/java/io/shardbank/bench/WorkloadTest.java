package io.shardbank.bench;

import io.shardbank.core.config.Config;
import io.shardbank.core.config.ConfigLoader;
import io.shardbank.core.op.Amalgamate;
import io.shardbank.core.op.Balance;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.Operation;
import io.shardbank.core.op.SendPayment;
import io.shardbank.core.op.TransactSavings;
import io.shardbank.core.op.WriteCheck;
import io.shardbank.core.topology.Topology;
import io.shardbank.shard.ShardMap;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.within;

/** ROADMAP 7.1: operation k from (seed, k), and the partner knob of ARCHITECTURE 16. */
class WorkloadTest {

    private static final ShardMap THREE = map("cluster-3x3.yaml");
    private static final ShardMap ONE = map("cluster-1x5.yaml");
    private static final Map<String, MixProfile> MIXES = MixProfile.load(MixProfileTest.SHIPPED);
    private static final int OPS = 20_000;

    @Test
    @DisplayName("the same seed sends the same operations, whatever order they are asked for in")
    void seedDecidesTheStream() {
        Workload a = workload("smallbank-canonical", zipfian(), 0.5, 7);
        Workload b = workload("smallbank-canonical", zipfian(), 0.5, 7);
        List<Operation> forwards = LongStream.range(0, 2000).mapToObj(a::op).toList();
        List<Operation> backwards = new ArrayList<>();
        for (long k = 1999; k >= 0; k--) backwards.addFirst(b.op(k));
        assertThat(backwards).isEqualTo(forwards);
    }

    @Test
    @DisplayName("another seed sends other operations")
    void seedMatters() {
        Workload a = workload("smallbank-canonical", zipfian(), 0.5, 7);
        Workload b = workload("smallbank-canonical", zipfian(), 0.5, 8);
        assertThat(LongStream.range(0, 100).mapToObj(a::op).toList())
                .isNotEqualTo(LongStream.range(0, 100).mapToObj(b::op).toList());
    }

    @Test
    @DisplayName("--remote 0: no two-account operation ever crosses shards")
    void remoteZero() {
        assertThat(crossShare(workload("cross-heavy", zipfian(), 0, 1))).isZero();
    }

    @Test
    @DisplayName("--remote 1: every two-account operation crosses shards")
    void remoteOne() {
        assertThat(crossShare(workload("cross-heavy", zipfian(), 1, 1))).isEqualTo(1.0);
    }

    @Test
    @DisplayName("--remote 0.3: about 30% of two-account operations cross, whatever the skew")
    void remoteIsTheShare() {
        for (AccountPicker picker : List.of(AccountPicker.uniform(9000), zipfian(),
                AccountPicker.hotspot(9000, 100, 0.25, 3))) {
            assertThat(crossShare(new Workload(MIXES.get("cross-heavy"), picker, THREE, 0.3, 100, 1)))
                    .as(picker.describe()).isCloseTo(0.3, within(0.02));
        }
    }

    @Test
    @DisplayName("sweeping --remote moves only the partners: types and N1s stay put, operation by operation")
    void sweepKeepsTypesAndN1() {
        Workload local = workload("cross-heavy", zipfian(), 0, 3);
        Workload remote = workload("cross-heavy", zipfian(), 1, 3);
        for (long k = 0; k < OPS; k++) {
            Operation a = local.op(k);
            Operation b = remote.op(k);
            assertThat(b.type()).isEqualTo(a.type());
            assertThat(b.decidingAccount()).isEqualTo(a.decidingAccount());
        }
    }

    @Test
    @DisplayName("a partner is never N1 itself, even when the favourite account is drawn twice")
    void partnerIsNotN1() {
        Workload hot = new Workload(MIXES.get("cross-heavy"),
                AccountPicker.zipfian(9000, 0.99, 1), THREE, 0.5, 100, 1);
        for (long k = 0; k < OPS; k++) {
            Operation op = hot.op(k);
            if (op.type().arity() == 2) {
                assertThat(op.accounts()).hasSize(2);
            }
        }
    }

    @Test
    @DisplayName("amounts are 1..maxAmount, and TRANSACT_SAVINGS only deposits")
    void amounts() {
        Workload w = new Workload(MIXES.get("smallbank-canonical"), AccountPicker.uniform(9000), THREE, 0.5, 40, 1);
        boolean sawTs = false;
        for (long k = 0; k < OPS; k++) {
            Operation op = w.op(k);
            long v = switch (op) {
                case DepositChecking d -> d.v();
                case WriteCheck c -> c.v();
                case TransactSavings t -> t.v();
                case SendPayment s -> s.v();
                case Amalgamate a -> 1;
                case Balance b -> 1;
            };
            sawTs |= op instanceof TransactSavings;
            assertThat(v).as(op.toString()).isBetween(1L, 40L);
        }
        assertThat(sawTs).isTrue();
    }

    @Test
    @DisplayName("the control group sends no two-account operation at any --remote")
    void controlStaysSingleShard() {
        Workload control = workload("single-shard-only", zipfian(), 1, 1);
        for (long k = 0; k < OPS; k++) {
            assertThat(control.op(k).type().arity()).isEqualTo(1);
        }
    }

    @Test
    @DisplayName("one cluster: a remote partner cannot exist, so any --remote above 0 is refused")
    void oneClusterHasNoRemote() {
        AccountPicker picker = AccountPicker.uniform(ONE.accounts());
        assertThatThrownBy(() -> new Workload(MIXES.get("smallbank-uniform"), picker, ONE, 0.5, 100, 1))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("--remote 0");
        assertThatCode(() -> new Workload(MIXES.get("smallbank-uniform"), picker, ONE, 0, 100, 1))
                .doesNotThrowAnyException();
        // Without SP or AMG no partner is ever needed, so the knob cannot matter.
        assertThatCode(() -> new Workload(MIXES.get("single-shard-only"), picker, ONE, 0.5, 100, 1))
                .doesNotThrowAnyException();
    }

    /** Of the two-account operations among the first OPS, the share that crossed shards. */
    private static double crossShare(Workload w) {
        int twoAccount = 0;
        int cross = 0;
        for (long k = 0; k < OPS; k++) {
            Operation op = w.op(k);
            if (op.type().arity() != 2) continue;
            twoAccount++;
            if (w.crossShard(op)) cross++;
        }
        assertThat(twoAccount).isPositive();
        return (double) cross / twoAccount;
    }

    private static Workload workload(String mix, AccountPicker picker, double remote, long seed) {
        return new Workload(MIXES.get(mix), picker, THREE, remote, 100, seed);
    }

    private static AccountPicker zipfian() {
        return AccountPicker.zipfian(9000, 0.9, 1);
    }

    private static ShardMap map(String file) {
        Config config = ConfigLoader.load(Path.of("..", "config", file));
        return ShardMap.create(config, Topology.create(config));
    }
}
