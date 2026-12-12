package io.shardbank.core.types.message;

/**
 * How a client request ended (ARCHITECTURE 8, REPLY). Only COMMITTED comes out
 * of executing a log entry; the rest are decided before anything is logged.
 */
public enum Outcome {
    COMMITTED,
    ABORTED_CONTENDED,
    ABORTED_INSUFFICIENT_FUNDS,
    WRONG_SHARD,
    INVALID_ARGUMENT
}
