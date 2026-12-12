package io.shardbank.core.op;

import java.util.Objects;

/**
 * One line of a lock plan, and one row of paxos_log_keys.
 * Deliberately does NOT check that the account id is inside the configured
 * range: that check needs the topology, so it lives in the replica alongside
 * the shard map, not in a type with no dependencies.
 */
public record AccountRef(int accountId, LockMode mode) {
    public AccountRef {
        Objects.requireNonNull(mode, "mode");
    }
}