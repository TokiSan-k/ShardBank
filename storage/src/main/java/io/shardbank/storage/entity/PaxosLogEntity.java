package io.shardbank.storage.entity;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.*;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.EntryStatus;
import io.shardbank.core.types.log.Phase;
import jakarta.persistence.*;

import java.util.*;

@Entity
@Table(name = "paxos_log")
public class PaxosLogEntity {

    @EmbeddedId
    private PaxosLogId id;

    @Column(name = "ballot_round", nullable = false)
    private int ballotRound;

    @Column(name = "ballot_node", nullable = false)
    private int ballotNode;

    @Column(name = "txn_id", nullable = false)
    private long txnId;

    @Enumerated(EnumType.STRING)
    @Column(name = "txn_type", nullable = false)
    private TxnType txnType;

    /** Encoded Operation. Null for entries no client sent. */
    @Column(name = "op_payload")
    private byte[] opPayload;

    /** Encoded ResolvedTxn. */
    @Column(name = "resolved", nullable = false)
    private byte[] resolved;

    /** Wrappers, not primitives: both are null for entries no client sent. */
    @Column(name = "client_id")
    private Integer clientId;

    @Column(name = "client_ts")
    private Long clientTs;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false)
    private EntryStatus status;

    @OneToMany(mappedBy = "entry", cascade = CascadeType.ALL, orphanRemoval = true, fetch = FetchType.LAZY)
    private List<PaxosLogKeyEntity> keys = new ArrayList<>();

    protected PaxosLogEntity() {} // for JPA

    /** A newly accepted slot. Save it with em.persist(), never merge(). */
    public PaxosLogEntity(long seq, Phase phase, Ballot ballot,
                          TxnId txnId, TxnType txnType, byte[] opPayload, byte[] resolved, ClientRef client) {
        this.id = new PaxosLogId(seq, phase);
        this.status = EntryStatus.ACCEPTED;
        setBallot(ballot);
        setValue(txnId, txnType, opPayload, resolved, client);
    }

    public PaxosLogId getId() { return id; }
    public long getSeq()      { return id.getSeq(); }
    public Phase getPhase()   { return id.getPhase(); }

    public Ballot getBallot() {
        return new Ballot(ballotRound, new NodeId(ballotNode));
    }

    public void setBallot(Ballot ballot) {
        ballotRound = ballot.round();
        ballotNode = ballot.node().value();
    }

    public TxnId getTxnId()      { return new TxnId(txnId); }
    public TxnType getTxnType()  { return txnType; }
    public byte[] getOpPayload() { return opPayload; } // do not mutate: dirty checking would write it back
    public byte[] getResolved()  { return resolved; }  // same

    public ClientRef getClient() {
        return clientId == null ? null : new ClientRef(clientId, clientTs);
    }

    /** Every column of the decided value at once, so a re-accept can never keep half of the old value. */
    public void setValue(TxnId txnId, TxnType txnType, byte[] opPayload, byte[] resolved, ClientRef client) {
        this.txnId = Objects.requireNonNull(txnId, "txnId").value();
        this.txnType = Objects.requireNonNull(txnType, "txnType");
        this.opPayload = opPayload;
        this.resolved = Objects.requireNonNull(resolved, "resolved");
        this.clientId = client == null ? null : client.clientId();
        this.clientTs = client == null ? null : client.timestamp();
    }

    public EntryStatus getStatus() { return status; }

    /** Forward only: ACCEPTED -> COMMITTED -> EXECUTED. Relies on EntryStatus declaration order. */
    public void setStatus(EntryStatus next) {
        if (next.compareTo(status) < 0) {
            throw new IllegalStateException("status cannot go back from " + status + " to " + next
                    + " at seq " + getSeq() + " phase " + getPhase());
        }
        status = next;
    }

    public List<PaxosLogKeyEntity> getKeys() { return Collections.unmodifiableList(keys); }

    /**
     * Makes the key rows match refs. Diffs instead of clear-and-re-add, so re-accepting
     * the same accounts under a higher ballot writes nothing to paxos_log_keys.
     */
    public void setKeys(List<AccountRef> refs) {
        Map<Integer, LockMode> wanted = new LinkedHashMap<>();
        for (AccountRef ref : refs) {
            wanted.put(ref.accountId(), ref.mode());
        }
        keys.removeIf(key -> !wanted.containsKey(key.getAccountId())); // orphanRemoval deletes these rows
        for (PaxosLogKeyEntity key : keys) {
            key.setMode(wanted.remove(key.getAccountId()));
        }
        wanted.forEach((accountId, mode) -> keys.add(new PaxosLogKeyEntity(this, accountId, mode)));
    }
}