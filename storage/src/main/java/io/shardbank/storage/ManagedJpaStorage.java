package io.shardbank.storage;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.types.log.AccountState;
import io.shardbank.core.types.log.ClientSession;
import io.shardbank.core.types.log.LogEntry;
import io.shardbank.core.types.log.Phase;
import jakarta.persistence.EntityManagerFactory;

import java.util.Collection;
import java.util.List;
import java.util.NavigableMap;
import java.util.Optional;

/**
 * JpaStorage closes the EntityManager it was handed and nothing else,
 * because it did not create anything else. Since this factory creates the
 * EntityManagerFactory, closing it is this factory's debt - and it has to
 * be paid, or a conformance test that opens and closes a store per case
 * leaks a connection and a file handle each time.
 */
public record ManagedJpaStorage(StorageEngine delegate, EntityManagerFactory emf) implements StorageEngine {

    @Override public Ballot promisedBallot()             { return delegate.promisedBallot(); }
    @Override public void promise(Ballot ballot)         { delegate.promise(ballot); }

    @Override public void accept(long seq, Phase phase, Ballot ballot, LogValue value) {
        delegate.accept(seq, phase, ballot, value);
    }
    @Override public boolean markCommitted(long seq, Phase phase, Ballot ballot) {
        return delegate.markCommitted(seq, phase, ballot);
    }
    @Override public Optional<LogEntry> logEntry(long seq, Phase phase) {
        return delegate.logEntry(seq, phase);
    }
    @Override public List<LogEntry> logEntriesBetween(long fromSeq, long toSeq) {
        return delegate.logEntriesBetween(fromSeq, toSeq);
    }
    @Override public NavigableMap<Long, List<Integer>> awaitingOutcome() { return delegate.awaitingOutcome(); }
    @Override public void learnChosen(long seq, Phase phase, Ballot ballot, LogValue value) {
        delegate.learnChosen(seq, phase, ballot, value);
    }
    @Override public boolean execute(long seq, Phase phase) { return delegate.execute(seq, phase); }
    @Override public Optional<Phase> executedOutcome(TxnId txnId) { return delegate.executedOutcome(txnId); }

    @Override public long lastAppliedSeq()                       { return delegate.lastAppliedSeq(); }
    @Override public Optional<AccountState> account(int id)      { return delegate.account(id); }
    @Override public Optional<ClientSession> clientSession(int c){ return delegate.clientSession(c); }
    @Override public long feesCollected()                        { return delegate.feesCollected(); }

    @Override public void seedIfEmpty(Collection<Integer> accountIds, long savings, long checking) {
        delegate.seedIfEmpty(accountIds, savings, checking);
    }
    @Override public List<AccountState> snapshotAccounts() { return delegate.snapshotAccounts(); }

    @Override
    public void close() {
        try {
            delegate.close();
        } finally {
            emf.close();
        }
    }
}
