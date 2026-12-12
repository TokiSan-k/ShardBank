package io.shardbank.core.types.message;

import io.shardbank.core.types.id.ClusterId;

import java.util.Collections;
import java.util.Objects;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * Why a leader refused a request, attached to a WRONG_SHARD reply (ARCHITECTURE 8,
 * ROADMAP 3.2): every account of the operation the replying cluster does not own, each
 * with its real owner, as of the leader's map {@code mapEpoch}.
 *
 * <p>Every one, not just the first. A reply naming only one leaves the client wrong
 * about the other, and it finds out by being refused a second time - which is exactly
 * what M3's "misrouted on its SECOND account recovers in one retry" exit criterion rules out.
 *
 * <p>ARCHITECTURE 8 also lists a shardMapDelta. That is the whole change since the
 * client's epoch, and only means something once maps change - M8.
 */
public record WrongShard(long mapEpoch, SortedMap<Integer, ClusterId> owners) {

    public WrongShard {
        Objects.requireNonNull(owners, "owners");
        // A refusal that names nothing gives the client nothing to fix, so it would
        // send the same request to the same place forever.
        if (owners.isEmpty()) {
            throw new IllegalArgumentException("WRONG_SHARD must name at least one account");
        }
        owners = Collections.unmodifiableSortedMap(new TreeMap<>(owners));
    }
}
