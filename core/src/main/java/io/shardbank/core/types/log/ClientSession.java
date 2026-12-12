package io.shardbank.core.types.log;

/**
 * What a node remembers about one client (ARCHITECTURE 7.3 client_sessions,
 * 9.7): the timestamp of the last request it EXECUTED for that client, and
 * enough of that request's reply to resend it to a retry.
 *
 * "Enough" is one flag (7.3c, "the reply, or enough to rebuild it"). A logged
 * write only ever ends COMMITTED, and ballot and leader hint describe the
 * leader at resend time, not at execution - so penaltyApplied is the only part
 * of the reply that belongs to the request itself.
 *
 * Written only when an entry executes, in the same storage transaction, so it
 * is identical on every replica and never runs ahead of the log.
 */
public record ClientSession(int clientId, long lastTs, boolean lastPenaltyApplied) {}
