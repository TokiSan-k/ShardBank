package io.shardbank.storage.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

/**
 * Two balances per account, not one (architecture 7.3). Accounts are the
 * leaves of this schema: there is no association from here to anything, and
 * adding one means you have started designing a domain model rather than
 * mapping a storage layout (7.3b, WHAT NOT TO MAP).
 */
@Entity
@Table(name = "account")
public class AccountEntity {

    @Id
    @Column(name = "account_id")
    private int accountId;

    @Column(name = "savings")
    private long savings;

    @Column(name = "checking")
    private long checking;

    public AccountEntity(){}

    public AccountEntity(int accountId, long savings, long checking) {
        this.accountId = accountId;
        this.savings = savings;
        this.checking = checking;
    }

    public int getAccountId()  { return accountId; }
    public long getSavings()   { return savings; }
    public long getChecking()  { return checking; }

    public void setSavings(long amt) {
        savings = amt;
    }
    public void addToSavings(long amt){
        savings += amt;
    }

    public void setChecking(long amt) {
        checking = amt;
    }
    public void addToChecking(long amt){
        checking += amt;
    }
}
