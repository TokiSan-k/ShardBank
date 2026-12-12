package io.shardbank.storage.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "fee_ledger")
public class FeeLedgerEntity {

    @Id
    @Column(name = "cluster_id")
    private int clusterId;

    @Column(name = "fees_collected")
    private long feesCollected;

    public FeeLedgerEntity() {}

    public FeeLedgerEntity(int clusterId, long feesCollected) {
        this.clusterId = clusterId;
        this.feesCollected = feesCollected;
    }

    public int getClusterId()      { return clusterId; }
    public long getFeesCollected() { return feesCollected; }

    /** Fees only ever increase - invariant I11, and ResolvedTxn rejects a negative feeDelta. */
    public void addFees(long delta){
        if(delta < 0){
            throw new IllegalArgumentException("fee delta must not be negative: " + delta);
        }
        feesCollected += delta;
    }

}
