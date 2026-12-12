package io.shardbank.core.op;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.types.id.NodeId;

import java.util.Objects;

/**
 * OLD
 * Deterministic transaction identifier.
 *
 * It must NOT come from a random source or a wall clock. It appears in every
 * log entry and in every message the two clusters
 * exchange, so a nondeterministic identifier would destroy the byte-identical
 * replay property the simulator exists to provide (architecture 6).
 *
 * Uniqueness argument: node id makes it unique across nodes, ballot round makes
 * it unique across leadership epochs of the same node, and the counter makes it
 * unique within one epoch. Ballot rounds never repeat for a given node.
 *
 * Text form: c1/n1/b7/0000000042 . Stored in paxos_log.txn_id.
 */

/** Packed transaction id. Top bit always 0, so Long.compare on the packed value is
 *  (node, round, counter) order - the same in Java and in SQLite's signed INTEGER. */
public record TxnId(long value) implements Comparable<TxnId> {
    private static final int ROUND_BITS = 23, COUNTER_BITS = 32, NODE_SHIFT = ROUND_BITS + COUNTER_BITS;

    public TxnId {
        if (value < 0 || (value >>> NODE_SHIFT) == 0)
            throw new IllegalArgumentException("bad packed txn id: " + value);
    }

    /** Minted by a leader from its CURRENT ballot, so node and round cannot mismatch. */
    public static TxnId mint(Ballot ballot, long counter) {
        int node = ballot.node().value(), round = ballot.round();
        if (node >= 1 << 8)                                  throw new IllegalStateException("node id > 255: " + node);
        if (round < 0 || round >= 1 << ROUND_BITS)           throw new IllegalStateException("ballot round overflow: " + round);
        if (counter < 0 || counter >= 1L << COUNTER_BITS)    throw new IllegalStateException("counter overflow: " + counter);
        return new TxnId(((long) node << NODE_SHIFT) | ((long) round << COUNTER_BITS) | counter);
    }

    public NodeId node()      { return new NodeId((int) (value >>> NODE_SHIFT)); }
    public int ballotRound()  { return (int) ((value >>> COUNTER_BITS) & ((1 << ROUND_BITS) - 1)); }
    public long counter()     { return value & ((1L << COUNTER_BITS) - 1); }

    @Override public int compareTo(TxnId o) { return Long.compare(value, o.value);}
    @Override public String toString()      { return "n%d/b%d/%d".formatted(node().value(), ballotRound(), counter()); }
}