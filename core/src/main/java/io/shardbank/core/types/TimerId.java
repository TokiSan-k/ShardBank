package io.shardbank.core.types;

import java.util.Objects;

/**
 * Names one armed timer: which kind, and which arming of that kind.
 *
 * <p>The generation is what makes a timer that fired late harmless. A driver cannot take
 * back a TimerFired it has already queued, so a timer re-armed on the loop thread can
 * still deliver its previous firing one task later. The core bumps the generation of a
 * kind every time it arms it and ignores any firing whose generation is no longer the
 * current one. Correctness therefore never depends on a cancel landing in time; a driver
 * that cancels the previous timer of the same kind is only keeping its queue short.
 */
public record TimerId(Kind kind, long generation) {

    public enum Kind {
        /** Leader only: time to broadcast HEARTBEAT again (ROADMAP 2.1). */
        HEARTBEAT,
        /** Everyone: end of one suspicion period - was the leader heard from during it? (2.1) */
        SUSPICION,
        /** End of the "saw a PREPARE recently" window, prepareBackoffMs long (2.1). */
        PREPARE_QUIET,
        /**
         * Coordinating leader, while it holds any transaction: one tick that re-sends an
         * un-ACKed decision (ROADMAP 4.4) and gives up on a vote that has not come (4.5).
         * TwoPcCoordinator's, not PaxosCore's - ReplicaCore routes it there.
         */
        TPC_TICK,
        /**
         * Participant leader, while it holds a prepared transaction: time to ask the
         * coordinator cluster how one that has waited too long ended (ROADMAP 4.8). A
         * question, never a decision. TwoPcParticipant's - ReplicaCore routes it there.
         */
        TPC_STATUS
    }

    public TimerId {
        Objects.requireNonNull(kind, "kind");
    }
}
