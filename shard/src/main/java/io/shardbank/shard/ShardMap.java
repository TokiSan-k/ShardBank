package io.shardbank.shard;

import io.shardbank.core.config.Config;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.id.ClusterId;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Which cluster owns which account (ARCHITECTURE 13). Accounts are 1..accounts.
 *
 * <p>Two layers: {@code ranges} is the initial contiguous split, and {@code overrides}
 * holds single accounts that live somewhere other than their range says - moved by
 * resharding at M8, or learned by a client from a WRONG_SHARD reply. Overrides are
 * checked first, because they are always newer than the range they contradict.
 *
 * <p>Immutable. A change is a new ShardMap, so a request routed against one map never
 * sees half of the next. At M8 each migration step is a new map with epoch + 1.
 */
public final class ShardMap {

    private static final int FIRST_ACCOUNT = 1;

    private final long epoch;
    private final int accounts;
    private final Set<ClusterId> clusters;
    /** Keyed by range.lo(), so floorEntry(account) is the only range that can hold it. */
    private final NavigableMap<Integer, Config.RangeConfig> rangesByLo;
    private final Map<Integer, ClusterId> overrides;

    private ShardMap(long epoch, int accounts, Set<ClusterId> clusters,
                     NavigableMap<Integer, Config.RangeConfig> rangesByLo, Map<Integer, ClusterId> overrides) {
        this.epoch = epoch;
        this.accounts = accounts;
        this.clusters = clusters;
        this.rangesByLo = rangesByLo;
        this.overrides = overrides;
    }

    public static ShardMap create(Config config, Topology topology) {
        return create(config.shardMapConfig(), config.systemConfig().accounts(), topology);
    }

    /**
     * Refuses any map that leaves an account without an owner, gives one two, or names a
     * cluster the topology does not have. All of those are config mistakes, and they
     * should stop the node at startup rather than surface as a strange exception on
     * whichever request first touches the bad account.
     */
    public static ShardMap create(Config.ShardMapConfig map, int accounts, Topology topology) {
        Objects.requireNonNull(map, "map");
        // Sorted, so an error message lists the clusters the same way every time.
        Set<ClusterId> clusters = Collections.unmodifiableSortedSet(new TreeSet<>(topology.clusters()));
        if (map.epoch() < 1) {
            throw new IllegalArgumentException("shard map epoch must be >= 1, got " + map.epoch());
        }
        if (map.ranges().isEmpty()) {
            throw new IllegalArgumentException("shard map has no ranges");
        }

        List<Config.RangeConfig> sorted = new ArrayList<>(map.ranges());
        sorted.sort(Comparator.comparingInt(Config.RangeConfig::lo));
        NavigableMap<Integer, Config.RangeConfig> rangesByLo = new TreeMap<>();
        // long: a range ending at Integer.MAX_VALUE must not wrap the next expected lo.
        long nextLo = FIRST_ACCOUNT;
        for (Config.RangeConfig r : sorted) {
            if (r.lo() > r.hi()) {
                throw new IllegalArgumentException("range " + show(r) + " is empty");
            }
            if (r.lo() > nextLo) {
                throw new IllegalArgumentException("accounts " + nextLo + ".." + (r.lo() - 1) + " have no owner");
            }
            if (r.lo() < nextLo) {
                throw new IllegalArgumentException("range " + show(r) + " overlaps the range before it");
            }
            requireKnown(r.cluster(), clusters, "range " + show(r));
            rangesByLo.put(r.lo(), r);
            nextLo = (long) r.hi() + 1;
        }
        if (nextLo - 1 != accounts) {
            throw new IllegalArgumentException("ranges end at account " + (nextLo - 1)
                    + " but the system has " + accounts + " accounts");
        }

        ShardMap ranged = new ShardMap(map.epoch(), accounts, clusters,
                Collections.unmodifiableNavigableMap(rangesByLo), Map.of());
        return ranged.withOwners(map.overrides());
    }

    /** The map's version. Every request routed with it can be told which one it was. */
    public long epoch() {
        return epoch;
    }

    /** The highest account id; the lowest is 1. */
    public int accounts() {
        return accounts;
    }

    /** Whether the account exists at all - in some cluster, not necessarily this one. */
    public boolean contains(int account) {
        return account >= FIRST_ACCOUNT && account <= accounts;
    }

    /**
     * Every account {@code cluster} owns, ascending: what that cluster's nodes seed
     * (ROADMAP 3.4). Not necessarily one range, once overrides move single accounts
     * in and out - so it is defined by owner() rather than read off the ranges.
     */
    public List<Integer> accountsOf(ClusterId cluster) {
        List<Integer> owned = new ArrayList<>();
        for (int account = FIRST_ACCOUNT; account <= accounts; account++) {
            if (owner(account).equals(cluster)) {
                owned.add(account);
            }
        }
        return List.copyOf(owned);
    }

    public ClusterId owner(int account) {
        if (!contains(account)) {
            throw new IllegalArgumentException("account " + account + " is outside 1.." + accounts);
        }
        ClusterId moved = overrides.get(account);
        return moved != null ? moved : rangeOwner(account);
    }

    /**
     * This map with {@code owners} applied: what a client does with a WRONG_SHARD reply
     * (ROADMAP 3.2) and, at M8, what a migration step does. The epoch is unchanged -
     * knowing where some accounts live now is not the same as holding the whole newer map.
     *
     * <p>An account set back to its range's owner loses its override rather than
     * keeping a redundant one, so overrides only ever lists accounts that really moved.
     */
    public ShardMap withOwners(Map<Integer, ClusterId> owners) {
        Map<Integer, ClusterId> next = new TreeMap<>(overrides);
        for (Map.Entry<Integer, ClusterId> e : owners.entrySet()) {
            int account = e.getKey();
            ClusterId owner = Objects.requireNonNull(e.getValue(), "owner of " + account);
            if (!contains(account)) {
                throw new IllegalArgumentException("override for account " + account
                        + ", outside 1.." + accounts);
            }
            requireKnown(owner, clusters, "override for account " + account);
            if (owner.equals(rangeOwner(account))) {
                next.remove(account);
            } else {
                next.put(account, owner);
            }
        }
        return new ShardMap(epoch, accounts, clusters, rangesByLo, Map.copyOf(next));
    }

    @Override
    public String toString() {
        List<String> ranges = new ArrayList<>();
        for (Config.RangeConfig r : rangesByLo.values()) {
            ranges.add(show(r) + "->" + r.cluster());
        }
        return "ShardMap{epoch=" + epoch + ", ranges=" + ranges + ", overrides=" + overrides.size() + "}";
    }

    // ---- helpers ------------------------------------------------------------

    /** Only called on accounts in 1..accounts, which create() proved every range covers. */
    private ClusterId rangeOwner(int account) {
        return rangesByLo.floorEntry(account).getValue().cluster();
    }

    private static void requireKnown(ClusterId cluster, Set<ClusterId> clusters, String where) {
        if (!clusters.contains(cluster)) {
            throw new IllegalArgumentException(where + " names " + cluster
                    + ", which is not in the topology " + clusters);
        }
    }

    private static String show(Config.RangeConfig r) {
        return r.lo() + ".." + r.hi();
    }
}
