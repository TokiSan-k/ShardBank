package io.shardbank.bench;

import io.shardbank.core.op.Amalgamate;
import io.shardbank.core.op.Balance;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.Operation;
import io.shardbank.core.op.SendPayment;
import io.shardbank.core.op.TransactSavings;
import io.shardbank.core.op.WriteCheck;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.shard.ShardMap;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.SplittableRandom;

/**
 * The SmallBank workload (ROADMAP 7.1): operation number k of a run, from the seed and k
 * alone.
 *
 * <p><b>Why "from k alone".</b> Many client threads take numbers from one counter, and which
 * thread gets which number changes from run to run. If the operations came from one shared
 * random stream, the stream would depend on that timing; here operation k has its own
 * generator, seeded from (seed, k), so the same seed sends the same operations however the
 * threads interleave. That is what lets two runs differ in exactly one thing - open loop vs
 * closed loop (7.11), parallel vs serial prepare (7.12), before vs after resharding (14.4).
 *
 * <p>Each operation draws, in this order: its type (the mix), N1 (the picker), then for
 * SEND_PAYMENT and AMALGAMATE whether the partner is remote and the partner itself, then the
 * amount. Type and N1 come first, so runs that differ only in remotePartnerProbability send
 * the same types to the same N1s - graph 1's sweep changes only where the partners are.
 *
 * <p><b>The partner.</b> With probability remotePartnerProbability, N2 is in another
 * cluster than N1 (a 2PC, ARCHITECTURE 11); otherwise in N1's own (one Paxos round). N2 is
 * drawn from the same picker until it lands on the right side and is not N1, so a hot account
 * is as likely to be a partner as to be an N1. That is the second factor of ARCHITECTURE 16:
 *
 * <pre>  cross-shard fraction = P(two accounts) [the mix] x P(partner remote) [this knob]</pre>
 *
 * <p><b>Amounts</b> are 1..maxAmount for every operation that takes one. TRANSACT_SAVINGS
 * only deposits, like canonical SmallBank's: it is the one operation that adds to savings,
 * which is the whole reason the bench runs it (ARCHITECTURE 7.2). Its refused-withdrawal
 * branch is the simulator's to exercise (ShardingDifferentialTest).
 */
public final class Workload {

    /** Partner draws from the picker before falling back to a uniform choice of the right side. */
    static final int PARTNER_TRIES = 100;
    private static final long GOLDEN_GAMMA = 0x9e3779b97f4a7c15L;

    private final MixProfile mix;
    private final AccountPicker picker;
    private final ShardMap map;
    private final double remotePartnerProbability;
    private final long maxAmount;
    private final long seed;
    /** Per cluster: the accounts it owns, and the ones it does not. Only for the fallback. */
    private final Map<ClusterId, int[]> owned = new HashMap<>();
    private final Map<ClusterId, int[]> notOwned = new HashMap<>();

    public Workload(MixProfile mix, AccountPicker picker, ShardMap map,
                    double remotePartnerProbability, long maxAmount, long seed) {
        this.mix = Objects.requireNonNull(mix, "mix");
        this.picker = Objects.requireNonNull(picker, "picker");
        this.map = Objects.requireNonNull(map, "map");
        if (!(remotePartnerProbability >= 0 && remotePartnerProbability <= 1)) {
            throw new IllegalArgumentException("remotePartnerProbability must be in [0, 1], got "
                    + remotePartnerProbability);
        }
        if (maxAmount < 1) throw new IllegalArgumentException("maxAmount must be at least 1, got " + maxAmount);
        this.remotePartnerProbability = remotePartnerProbability;
        this.maxAmount = maxAmount;
        this.seed = seed;

        Map<ClusterId, List<Integer>> byCluster = new HashMap<>();
        for (int account = 1; account <= map.accounts(); account++) {
            byCluster.computeIfAbsent(map.owner(account), c -> new ArrayList<>()).add(account);
        }
        for (ClusterId cluster : byCluster.keySet()) {
            List<Integer> other = new ArrayList<>();
            byCluster.forEach((c, accounts) -> {
                if (!c.equals(cluster)) other.addAll(accounts);
            });
            owned.put(cluster, toArray(byCluster.get(cluster)));
            notOwned.put(cluster, toArray(other));
        }
        if (mix.twoAccountPercent() > 0) {
            requirePartnersExist(byCluster);
        }
    }

    /**
     * A mix with SEND_PAYMENT or AMALGAMATE needs somewhere to put the partner. On one cluster
     * (cluster-1x5.yaml) no partner can be remote, so any remotePartnerProbability above 0
     * would be a run that silently is not what its header says.
     */
    private void requirePartnersExist(Map<ClusterId, List<Integer>> byCluster) {
        if (remotePartnerProbability > 0 && byCluster.size() < 2) {
            throw new IllegalArgumentException("remotePartnerProbability " + remotePartnerProbability
                    + " needs a second cluster, and this config has one: use --remote 0, or a mix"
                    + " without SP and AMG");
        }
        if (remotePartnerProbability < 1) {
            byCluster.forEach((cluster, accounts) -> {
                if (accounts.size() < 2) {
                    throw new IllegalArgumentException(cluster + " owns only " + accounts
                            + ": no local partner exists for it - use --remote 1");
                }
            });
        }
    }

    /** Operation number {@code k} (from 0) of this run. Pure: any thread, any order. */
    public Operation op(long k) {
        if (k < 0) throw new IllegalArgumentException("operation numbers start at 0: " + k);
        SplittableRandom random = new SplittableRandom(mix64(seed + (k + 1) * GOLDEN_GAMMA));
        return switch (mix.pick(random)) {
            case BALANCE -> new Balance(picker.next(random));
            case DEPOSIT_CHECKING -> new DepositChecking(picker.next(random), amount(random));
            case WRITE_CHECK -> new WriteCheck(picker.next(random), amount(random));
            case TRANSACT_SAVINGS -> new TransactSavings(picker.next(random), amount(random));
            case SEND_PAYMENT -> {
                int n1 = picker.next(random);
                int n2 = partner(n1, random);
                yield new SendPayment(n1, n2, amount(random));
            }
            case AMALGAMATE -> {
                int n1 = picker.next(random);
                yield new Amalgamate(n1, partner(n1, random));
            }
            default -> throw new AssertionError("a mix holds only client operations");
        };
    }

    /** Whether {@code op} has two accounts in different clusters: a 2PC, by this run's map. */
    public boolean crossShard(Operation op) {
        List<Integer> accounts = op.accounts();
        return accounts.size() == 2 && !map.owner(accounts.get(0)).equals(map.owner(accounts.get(1)));
    }

    public MixProfile mix() {
        return mix;
    }

    public AccountPicker picker() {
        return picker;
    }

    private int partner(int n1, SplittableRandom random) {
        // Drawn even at 0 and 1, so every operation's later draws are the same whatever
        // the probability: runs of graph 1's sweep stay aligned operation by operation.
        boolean remote = random.nextDouble() < remotePartnerProbability;
        ClusterId home = map.owner(n1);
        for (int i = 0; i < PARTNER_TRIES; i++) {
            int n2 = picker.next(random);
            if (n2 != n1 && map.owner(n2).equals(home) != remote) {
                return n2;
            }
        }
        // Practically unreachable on the shipped layouts, where each try lands on the right
        // side about a third of the time or better. It bounds the loop for a layout where one
        // side is tiny - a cluster left with a handful of accounts after resharding (M8). A
        // uniform choice of the right side keeps the run honest about where partners are, at
        // the cost of this one operation's popularity.
        if (remote) {
            int[] candidates = notOwned.get(home);
            return candidates[random.nextInt(candidates.length)];
        }
        int[] candidates = owned.get(home);
        int n2 = candidates[random.nextInt(candidates.length - 1)];
        // Skip N1 by taking the last candidate in its place: still uniform over the others.
        return n2 != n1 ? n2 : candidates[candidates.length - 1];
    }

    private long amount(SplittableRandom random) {
        return 1 + random.nextLong(maxAmount);
    }

    /**
     * SplitMix64's finaliser (Stafford's variant 13), the mixing SplittableRandom itself uses:
     * neighbouring k's become unrelated seeds, so operation k's draws are not operation k+1's
     * shifted by one.
     */
    static long mix64(long z) {
        z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
        z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
        return z ^ (z >>> 31);
    }

    private static int[] toArray(List<Integer> accounts) {
        return accounts.stream().mapToInt(Integer::intValue).toArray();
    }
}
