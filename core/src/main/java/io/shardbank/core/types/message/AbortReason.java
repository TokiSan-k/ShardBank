package io.shardbank.core.types.message;

/**
 * Why a participant voted NO (TPC_ABORT_VOTE, ARCHITECTURE 8). Every one of these is about
 * resources - locks, ownership, availability, a malformed message - and none is about
 * business logic: every business abort is a predicate on N1, and the coordinator owns N1
 * (11.4). If a business reason ever shows up here, the design has changed.
 */
public enum AbortReason {
    /** N2 is held by another transaction. The common case. */
    LOCK_CONFLICT,
    /** A delta names an account this cluster does not own at its map epoch. */
    NOT_OWNER,
    /** This cluster cannot replicate its 'P' right now: an explicit fast no. */
    NO_QUORUM,
    /** The deltas failed validation. Always a coordinator bug, never a client mistake. */
    INVALID_DELTA
}
