package io.shardbank.core.types.message;

/**
 * How a cross-shard transaction ended, as the two clusters tell each other (TPC_ACK,
 * ARCHITECTURE 8). Not {@link Outcome}: that one is the CLIENT's answer and says why an
 * abort happened; between clusters only the decision itself matters.
 *
 * <p>UNKNOWN is legal only in TPC_STATUS_RESP (ROADMAP 4.8): "not decided yet, ask again".
 * An ACK always carries how the transaction ended, never UNKNOWN.
 */
public enum TxnOutcome {
    COMMITTED,
    ABORTED,
    UNKNOWN
}
