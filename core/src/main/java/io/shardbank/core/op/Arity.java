package io.shardbank.core.op;

/**
 * How many distinct accounts something touches.
 *
 * This is a property of the operation ALONE. It is NOT whether the operation
 * is cross-shard: an arity-two operation is cross-shard only when its two
 * accounts happen to be in different clusters right now, and moving one of
 * them changes that without changing the operation. Keeping those two ideas
 * apart is what lets the resharding result at milestone 8 mean anything.
 */
public enum Arity {
    /** No accounts. Only the gap-filling no-op from milestone 2. */
    NONE(0),
    /** Single-shard by construction. Can never run two-phase commit. */
    ONE(1),
    /** May run two-phase commit, depending entirely on placement. */
    TWO(2);

    private final int count;

    Arity(int count) { this.count = count; }

    /** For the affinity graph builder and for assertions. */
    public int count() { return count; }
}