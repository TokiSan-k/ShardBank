package io.shardbank.bench;

import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;

/**
 * Which account an operation touches (ARCHITECTURE 20, "ACCOUNT SELECTION"): orthogonal to
 * the mix. Accounts are 1..accounts, as in the shard map.
 *
 * <p>Skew is what makes contention, and contention is what graphs 2 and 6 measure: under
 * no-wait locking (ARCHITECTURE 10) two requests for one account at once means an abort.
 *
 * <p><b>Popularity is not placement.</b> The popular accounts are a seeded shuffle of all of
 * them, never the lowest ids. Range partitioning puts accounts 1..3000 in c1, so a Zipfian
 * whose favourite is account 1 would pile every hot account into one cluster, and the run
 * would measure c1's contention while calling it the system's. Shuffled, the hot set lands
 * on every cluster in proportion to its size, and {@link #hottest} lets the report show it.
 */
public sealed interface AccountPicker
        permits AccountPicker.Uniform, AccountPicker.Zipfian, AccountPicker.Hotspot {

    /** One account, from {@code random} alone: the same draws give the same account. */
    int next(SplittableRandom random);

    /** The {@code k} most popular accounts, most popular first; empty if none is favoured. */
    List<Integer> hottest(int k);

    /** For the run's header: "zipfian theta 0.90". */
    String describe();

    // ---- the three selections ---------------------------------------------------------

    static AccountPicker uniform(int accounts) {
        return new Uniform(accounts);
    }

    static AccountPicker zipfian(int accounts, double theta, long seed) {
        return new Zipfian(shuffled(accounts, seed), theta);
    }

    static AccountPicker hotspot(int accounts, int hotAccounts, double probability, long seed) {
        if (hotAccounts < 1 || hotAccounts >= accounts) {
            throw new IllegalArgumentException("hotspot accounts must be in 1.." + (accounts - 1)
                    + " for " + accounts + " accounts, got " + hotAccounts);
        }
        int[] order = shuffled(accounts, seed);
        return new Hotspot(Arrays.copyOfRange(order, 0, hotAccounts),
                Arrays.copyOfRange(order, hotAccounts, accounts), probability);
    }

    /** 1..accounts in a seeded random order: Fisher-Yates. */
    static int[] shuffled(int accounts, long seed) {
        if (accounts < 1) throw new IllegalArgumentException("no accounts to pick from");
        int[] order = new int[accounts];
        for (int i = 0; i < accounts; i++) order[i] = i + 1;
        SplittableRandom random = new SplittableRandom(seed);
        for (int i = accounts - 1; i > 0; i--) {
            int j = random.nextInt(i + 1);
            int t = order[i];
            order[i] = order[j];
            order[j] = t;
        }
        return order;
    }

    /** Every account equally likely: no contention beyond chance. */
    record Uniform(int accounts) implements AccountPicker {
        public Uniform {
            if (accounts < 1) throw new IllegalArgumentException("no accounts to pick from");
        }

        @Override public int next(SplittableRandom random) {
            return 1 + random.nextInt(accounts);
        }

        @Override public List<Integer> hottest(int k) {
            return List.of();
        }

        @Override public String describe() {
            return "uniform";
        }
    }

    /**
     * Rank r (0 = most popular) is drawn with probability proportional to 1 / (r+1)^theta:
     * a few accounts take most of the traffic, like real customers. theta = 0 is uniform;
     * 0.9 is ARCHITECTURE 20's default and already very skewed. Must be below 1.
     *
     * <p>The method is YCSB's ZipfianGenerator, from Gray et al., "Quickly Generating
     * Billion-Record Synthetic Databases" (SIGMOD 1994): one sum precomputed, then each draw
     * is one uniform number and one pow(). Ranks 0 and 1 are exact; the rest invert the
     * continuous approximation. Written here rather than taken from a library so that it
     * draws from the bench's own seeded generator.
     */
    final class Zipfian implements AccountPicker {
        private final int[] byRank;
        private final double theta;
        private final double zetan;
        private final double alpha;
        private final double eta;
        /** u * zetan below this, and at or above 1, is rank 1. */
        private final double secondRank;

        Zipfian(int[] byRank, double theta) {
            if (!(theta >= 0 && theta < 1)) {
                throw new IllegalArgumentException("zipfian theta must be in [0, 1), got " + theta);
            }
            this.byRank = byRank.clone();
            this.theta = theta;
            int n = byRank.length;
            this.zetan = zeta(n, theta);
            this.alpha = 1.0 / (1.0 - theta);
            // With n < 3 only ranks 0 and 1 exist, both exact, and eta (0/0) is never read.
            this.eta = (1 - Math.pow(2.0 / n, 1 - theta)) / (1 - zeta(2, theta) / zetan);
            this.secondRank = 1 + Math.pow(0.5, theta);
        }

        @Override public int next(SplittableRandom random) {
            double u = random.nextDouble();
            double uz = u * zetan;
            int rank;
            if (uz < 1.0) {
                rank = 0;
            } else if (uz < secondRank) {
                rank = 1;
            } else {
                rank = (int) (byRank.length * Math.pow(eta * u - eta + 1, alpha));
            }
            // Below n in exact arithmetic; the clamp is for floating point at u near 1.
            return byRank[Math.min(rank, byRank.length - 1)];
        }

        /** P(the most popular account) = 1 / zeta(n, theta): what a test can check exactly. */
        double topShare() {
            return 1.0 / zetan;
        }

        @Override public List<Integer> hottest(int k) {
            return Arrays.stream(byRank, 0, Math.min(k, byRank.length)).boxed().toList();
        }

        @Override public String describe() {
            return String.format("zipfian theta %.2f", theta);
        }

        /** sum over i = 1..n of 1 / i^theta. */
        static double zeta(int n, double theta) {
            double sum = 0;
            for (int i = 1; i <= n; i++) sum += 1.0 / Math.pow(i, theta);
            return sum;
        }
    }

    /**
     * Canonical SmallBank's skew: a small hot set takes a fixed share of all accesses
     * (ARCHITECTURE 20: 100 accounts, 25%). The rest go to the other accounts, so the hot
     * share is exactly {@code probability}, not probability plus the hot set's uniform share.
     */
    final class Hotspot implements AccountPicker {
        private final int[] hot;
        private final int[] cold;
        private final double probability;

        Hotspot(int[] hot, int[] cold, double probability) {
            if (!(probability >= 0 && probability <= 1)) {
                throw new IllegalArgumentException("hotspot probability must be in [0, 1], got " + probability);
            }
            this.hot = hot.clone();
            this.cold = cold.clone();
            this.probability = probability;
        }

        @Override public int next(SplittableRandom random) {
            return random.nextDouble() < probability
                    ? hot[random.nextInt(hot.length)]
                    : cold[random.nextInt(cold.length)];
        }

        @Override public List<Integer> hottest(int k) {
            return Arrays.stream(hot, 0, Math.min(k, hot.length)).boxed().toList();
        }

        @Override public String describe() {
            return String.format("hotspot %d accounts taking %.0f%%", hot.length, probability * 100);
        }
    }
}
