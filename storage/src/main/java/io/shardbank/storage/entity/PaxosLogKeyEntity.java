package io.shardbank.storage.entity;

import jakarta.persistence.*;
import io.shardbank.core.op.LockMode;

@Entity
@Table(name = "paxos_log_keys")
public class PaxosLogKeyEntity {

    @EmbeddedId
    private PaxosLogKeyId id;

    @MapsId("entryId")
    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumns({
            @JoinColumn(name = "seq", referencedColumnName = "seq"),
            @JoinColumn(name = "phase", referencedColumnName = "phase")
    })
    private PaxosLogEntity entry;

    @Column(name = "mode", nullable = false, length = 1)
    private String mode;

    protected PaxosLogKeyEntity() {}

    PaxosLogKeyEntity(PaxosLogEntity entry, int accountId, LockMode mode) {
        this.id = new PaxosLogKeyId(entry.getId(), accountId);
        this.entry = entry;
        setMode(mode);
    }

    public int getAccountId() { return id.getAccountId(); }
    public LockMode getMode() { return LockMode.fromCode(mode); }

    void setMode(LockMode mode) { this.mode = mode.code(); }
}
