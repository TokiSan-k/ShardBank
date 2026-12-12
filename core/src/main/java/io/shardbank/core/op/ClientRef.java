package io.shardbank.core.op;

import java.util.Objects;

/**
 * Who asked, and with what per-client timestamp. Drives the exactly-once rule
 * in architecture 9.7 and the client_sessions table.
 * timestamp = client request timestamp
 */
public record ClientRef(int clientId, long timestamp) {
    public ClientRef {
        if (clientId < 1) throw new IllegalArgumentException("clientId must not be less than 1");
        if (timestamp < 0)      throw new IllegalArgumentException("timestamp must not be negative");
    }
}