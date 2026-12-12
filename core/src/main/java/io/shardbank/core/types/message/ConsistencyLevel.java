package io.shardbank.core.types.message;

/**
 * How fresh a BALANCE must be (ARCHITECTURE 12.3). The client picks one per request. Writes
 * ignore it: every write goes through the leader's log, and is linearizable whatever it asked.
 *
 * <p>Ordered strongest first. Each level gives up something the one above it promises, and
 * gets cheaper for it.
 */
public enum ConsistencyLevel {

    /**
     * ROADMAP 6.2. The leader answers, at a moment it can prove its state holds every write any
     * client has been told about: under its lease, or once the fallback has confirmed it. A
     * read sent to a follower is forwarded.
     */
    LINEARIZABLE,

    /**
     * ROADMAP 6.3. Any replica answers, once it has executed at least as far as the client's
     * session token - the highest seq of that cluster the client has seen in any reply. The
     * client always sees its own writes, and never sees time go backwards; it may miss another
     * client's write from a moment ago. No lease, no confirmation round, no forwarding.
     */
    SESSION,

    /**
     * ROADMAP 6.4. Any replica answers at once, from whatever it has executed. The fastest and
     * the most available - a replica cut off from its leader still answers - and so the one
     * that can be arbitrarily stale.
     */
    EVENTUAL
}
