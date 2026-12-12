package io.shardbank.storage.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Lob;
import jakarta.persistence.Table;

/**
 * One row per CLIENT, overwritten as that client's requests execute
 * (architecture 7.3). Named ClientSessionEntity, not ClientSession, because
 * core/ already has a ClientSession record that the SPI returns - two types
 * sharing one simple name is how an entity gets imported into consensus/ by
 * mistake (7.3b).
 *
 * lastTs is the highest request timestamp this node has EXECUTED for the
 * client. It is node-side state and is NOT the same thing as
 * ClientRef.timestamp, which belongs to one request and travels inside that
 * request's log entry.
 */
@Entity
@Table(name = "client_sessions")
public class ClientSessionEntity {

    @Id
    @Column(name = "client_id", nullable = false)
    private int clientId;

    @Column(name = "last_ts", nullable = false)
    private long lastTs;

    /**
     * Enough of the last reply to resend it to a duplicate (9.7, 7.3c). That is
     * one flag - see the core ClientSession record for why - stored as a single
     * byte, 0 or 1. The format lives only in the two accessors below.
     */
    @Column(name = "last_reply")
    private byte[] lastReply;

    protected ClientSessionEntity() {} // for JPA

    public ClientSessionEntity(int clientId, long lastTs, boolean lastPenaltyApplied) {
        this.clientId = clientId;
        this.lastTs = lastTs;
        setLastPenaltyApplied(lastPenaltyApplied);
    }

    public int getClientId() { return clientId; }
    public long getLastTs()  { return lastTs; }

    /** Any other shape is a row this build did not write, and must not be guessed at. */
    public boolean isLastPenaltyApplied() {
        if (lastReply == null || lastReply.length != 1 || (lastReply[0] != 0 && lastReply[0] != 1)) {
            throw new IllegalStateException("client " + clientId + " has an unreadable last_reply");
        }
        return lastReply[0] == 1;
    }

    /** A fresh array every time: mutating the managed one in place would dodge dirty checking. */
    public void setLastPenaltyApplied(boolean penaltyApplied) {
        this.lastReply = new byte[] { (byte) (penaltyApplied ? 1 : 0) };
    }

    /**
     * Forward only. A request whose timestamp is not above last_ts is a
     * duplicate and should have been answered from the reply cache instead of
     * executed (9.7), so arriving here with one is a bug upstream, not
     * something to absorb quietly.
     */
    public void setLastTs(long next) {
        if (next <= lastTs) {
            throw new IllegalStateException("client " + clientId
                    + " session timestamp cannot go from " + lastTs + " to " + next);
        }
        lastTs = next;
    }
}
