package io.shardbank.storage.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Embeddable;

import java.io.Serializable;
import java.util.Objects;

@Embeddable
public class PaxosLogKeyId implements Serializable {

    private PaxosLogId entryId;

    @Column(name = "account_id", nullable = false)
    private int accountId;

    public PaxosLogKeyId() {}

    public PaxosLogKeyId(PaxosLogId entryId, int accountId){
        this.entryId = entryId;
        this.accountId = accountId;
    }

    public PaxosLogId getEntryId() { return entryId; }
    public int getAccountId()      { return accountId; }

    @Override
    public boolean equals(Object o) {
        return o instanceof PaxosLogKeyId other
                && accountId == other.accountId
                && Objects.equals(entryId, other.entryId);
    }

    @Override
    public int hashCode() { return Objects.hash(entryId, accountId); }
}
