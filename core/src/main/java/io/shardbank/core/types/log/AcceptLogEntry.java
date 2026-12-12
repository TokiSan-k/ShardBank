package io.shardbank.core.types.log;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.LogValue;

import java.util.Objects;

/**
 * One slot as an acceptor reports it: which value it accepted there, and under which
 * ballot. The element of PROMISE's acceptLog and of NEW_VIEW's entries (ARCHITECTURE 8,
 * 9.3, 9.4), and what the proto LogEntry message carries.
 *
 * <p>Deliberately not {@link LogEntry}: that one also holds this node's status for the
 * slot, which is local bookkeeping, not part of what was accepted - and the new leader's
 * merge must not need it. Highest ballot wins whatever any single node's status says.
 */
public record AcceptLogEntry(long seq, Phase phase, Ballot ballot, LogValue value) {

    public AcceptLogEntry {
        Objects.requireNonNull(phase, "phase");
        Objects.requireNonNull(ballot, "ballot");
        Objects.requireNonNull(value, "value");
    }

    public static AcceptLogEntry of(LogEntry stored) {
        return new AcceptLogEntry(stored.seq(), stored.phase(), stored.ballot(), stored.logValue());
    }

    /** The same slot and value, proposed again under {@code newBallot} (9.4, NEW_VIEW). */
    public AcceptLogEntry withBallot(Ballot newBallot) {
        return new AcceptLogEntry(seq, phase, newBallot, value);
    }
}
