package io.shardbank.shard;

import io.shardbank.core.types.id.ClusterId;

import java.util.Objects;

/**
 * Where an operation runs, and whether that takes one cluster or two (ARCHITECTURE 13).
 *
 * <p>Either way the request goes to the owner of the operation's deciding account, N1:
 * the shape only tells that cluster whether its job is one Paxos round (protocol B) or
 * 2PC over Paxos with itself as coordinator (protocol C, section 11).
 */
public sealed interface Route {

    /** The cluster the request must be sent to, and the only one that may accept it. */
    ClusterId target();

    /** Every account the operation touches is in {@code cluster}. */
    record SingleShard(ClusterId cluster) implements Route {
        public SingleShard {
            Objects.requireNonNull(cluster, "cluster");
        }

        @Override
        public ClusterId target() {
            return cluster;
        }
    }

    /**
     * The coordinator owns N1 and the participant owns N2 (ARCHITECTURE 11.0). Never the
     * other way round: N1's state decides the outcome, so only its owner can decide.
     */
    record CrossShard(ClusterId coordinator, ClusterId participant) implements Route {
        public CrossShard {
            Objects.requireNonNull(coordinator, "coordinator");
            Objects.requireNonNull(participant, "participant");
            if (coordinator.equals(participant)) {
                throw new IllegalArgumentException("cross-shard within one cluster: " + coordinator);
            }
        }

        @Override
        public ClusterId target() {
            return coordinator;
        }
    }
}
