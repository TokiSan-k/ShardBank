package io.shardbank.core.types.message;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.AccountState;

import java.util.Collections;
import java.util.Objects;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * The answer to one client request (ARCHITECTURE 8, REPLY).
 *
 * client identifies the request, not just the client: its timestamp is what
 * lets a retrying client match this reply to the attempt it is waiting on.
 * ballot and leaderHint let the client update its believed leader from every
 * reply rather than only from failures. They are null together, and only on a
 * reply from a follower that knows no leader - which since M6 can answer a
 * SESSION or EVENTUAL read itself (ROADMAP 6.3, 6.4).
 *
 * balance is set only on a BALANCE reply (task 1.6) and null on every write
 * reply. It is the whole row, so a read never shows savings from one moment
 * and checking from another (12.0).
 *
 * wrongShard is set on a WRONG_SHARD reply and on nothing else (ROADMAP 3.2):
 * it is what tells the client where to go instead.
 *
 * seen (ROADMAP 6.3) says, per cluster, how far that cluster's log had executed
 * where this reply was made - a seq at or past everything the reply reflects. A
 * write's reply names the seq it executed at, in every cluster it wrote to; a
 * read's names how far the replica that answered had got. The client keeps the
 * highest it has seen per cluster as its session token. Empty on a refusal or
 * an abort, which changed nothing.
 */
public record ClientReply(ClientRef client, Outcome outcome, Ballot ballot, NodeId leaderHint,
                          boolean penaltyApplied, AccountState balance, WrongShard wrongShard,
                          SortedMap<ClusterId, Long> seen) {

    public ClientReply {
        Objects.requireNonNull(client, "client");
        Objects.requireNonNull(outcome, "outcome");
        if ((ballot == null) != (leaderHint == null)) {
            throw new IllegalArgumentException("a reply names a leader together with its ballot, or neither: "
                    + leaderHint + " at " + ballot);
        }
        if ((outcome == Outcome.WRONG_SHARD) != (wrongShard != null)) {
            throw new IllegalArgumentException("a WRONG_SHARD reply, and only that, names where to re-route: "
                    + outcome + " with " + wrongShard);
        }
        Objects.requireNonNull(seen, "seen");
        for (var e : seen.entrySet()) {
            if (e.getKey() == null || e.getValue() == null || e.getValue() < 0) {
                throw new IllegalArgumentException("seen maps a cluster to a seq it has executed to: " + seen);
            }
        }
        seen = Collections.unmodifiableSortedMap(new TreeMap<>(seen));
    }

    /** Any reply but one that carries what it has seen. */
    public ClientReply(ClientRef client, Outcome outcome, Ballot ballot, NodeId leaderHint,
                       boolean penaltyApplied, AccountState balance, WrongShard wrongShard) {
        this(client, outcome, ballot, leaderHint, penaltyApplied, balance, wrongShard, new TreeMap<>());
    }

    /** A BALANCE reply. */
    public ClientReply(ClientRef client, Outcome outcome, Ballot ballot, NodeId leaderHint,
                       boolean penaltyApplied, AccountState balance) {
        this(client, outcome, ballot, leaderHint, penaltyApplied, balance, null);
    }

    /** A write's reply, or any refusal but WRONG_SHARD: no balance attached. */
    public ClientReply(ClientRef client, Outcome outcome, Ballot ballot, NodeId leaderHint,
                       boolean penaltyApplied) {
        this(client, outcome, ballot, leaderHint, penaltyApplied, null, null);
    }

    /** The same reply, saying it reflects {@code seen}. */
    public ClientReply withSeen(SortedMap<ClusterId, Long> seen) {
        return new ClientReply(client, outcome, ballot, leaderHint, penaltyApplied, balance, wrongShard, seen);
    }

    /** One cluster's entry for {@link #seen}: the common case. */
    public static SortedMap<ClusterId, Long> seenAt(ClusterId cluster, long seq) {
        SortedMap<ClusterId, Long> seen = new TreeMap<>();
        seen.put(cluster, seq);
        return seen;
    }
}
