package io.shardbank.core.types.message;

import java.util.Objects;

/**
 * What a client asked of a request's freshness (ARCHITECTURE 8 REQUEST, 12.3): a level, and for
 * a SESSION read the session token that comes with it.
 *
 * @param level      only a BALANCE looks at it; a write is linearizable whatever it says
 * @param sessionSeq SESSION only: the highest seq of the target cluster's log this client has
 *                   seen. The replica that answers must have executed at least this far. Zero
 *                   for a client that has seen nothing yet, and on every other level
 */
public record Consistency(ConsistencyLevel level, long sessionSeq) {

    /** What every request was before M6, and what an unset level on the wire still means. */
    public static final Consistency LINEARIZABLE = new Consistency(ConsistencyLevel.LINEARIZABLE, 0);

    public static final Consistency EVENTUAL = new Consistency(ConsistencyLevel.EVENTUAL, 0);

    public Consistency {
        Objects.requireNonNull(level, "level");
        if (sessionSeq < 0) {
            throw new IllegalArgumentException("a session seq is never negative: " + sessionSeq);
        }
        // A token on another level would be ignored, and a token that is silently ignored is a
        // client that believes it has read-your-writes when it does not.
        if (sessionSeq != 0 && level != ConsistencyLevel.SESSION) {
            throw new IllegalArgumentException("only a SESSION read carries a session seq, not " + level);
        }
    }

    public static Consistency session(long sessionSeq) {
        return new Consistency(ConsistencyLevel.SESSION, sessionSeq);
    }

    /** The level alone, with no token: SESSION from a client that has seen nothing yet. */
    public static Consistency of(ConsistencyLevel level) {
        return new Consistency(level, 0);
    }
}
