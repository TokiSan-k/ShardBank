package io.shardbank.core.op;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * One slot's worth of decided value.
 *
 * This, and not ResolvedTxn on its own, is what an ACCEPT message carries and
 * what one paxos_log row holds, because that row also stores op_payload,
 * client_id and client_ts (architecture 7.3). A backup needs all three: the
 * deltas to apply, the original request for PrintLog and for the affinity
 * history collector at milestone 8, and the client identity for its own reply
 * cache. Deciding this now avoids a message and schema change at milestone 4.
 *
 * origin and client are null for entries no client sent: no-ops and the three
 * migration entry types.
 */
public record LogValue(ResolvedTxn resolved, Operation origin, ClientRef client) {

    public LogValue {
        Objects.requireNonNull(resolved, "resolved");
    }

    public static LogValue clientTxn(ResolvedTxn resolved, Operation origin, ClientRef client) {
        return new LogValue(resolved,
                Objects.requireNonNull(origin, "origin"),
                Objects.requireNonNull(client, "client"));
    }

    public static LogValue internal(ResolvedTxn resolved) {
        return new LogValue(resolved, null, null);
    }

    public Optional<Operation> originOperation() { return Optional.ofNullable(origin); }
    public Optional<ClientRef> clientRef()       { return Optional.ofNullable(client); }
}