package io.shardbank.storage;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.types.log.AccountState;
import io.shardbank.core.types.log.ClientSession;
import io.shardbank.core.types.log.LogEntry;
import io.shardbank.core.types.log.Phase;
import io.shardbank.storage.memory.MemoryStorage;

import java.util.Collection;
import java.util.List;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * ROADMAP 0.5's conformance check, as a StorageEngine: every call runs on the reference
 * MemoryStorage and on the engine under test, and the two must answer alike - the same value,
 * or the same exception type. The first call where they differ fails with both answers side by
 * side, so a scenario written once against this class checks JpaStorage against the reference
 * at every step rather than only at the end.
 *
 * <p>What the caller gets back is the reference's answer (or its exception, rethrown), so a
 * scenario reads exactly as it would against one engine.
 *
 * <p>{@link #reopen()} closes the engine under test and opens its file again: a restart. The
 * reference is kept as it is, because a MemoryStorage that survives a crash is how the
 * simulator models a SQLite file that survives one - so after a reopen the two must still agree.
 */
final class TwinStorage implements StorageEngine {

    private final MemoryStorage reference;
    private final Supplier<StorageEngine> opener;
    private StorageEngine subject;

    /** @param opener opens the engine under test over the same file each time it is called */
    TwinStorage(MemoryStorage reference, Supplier<StorageEngine> opener) {
        this.reference = reference;
        this.opener = opener;
        this.subject = opener.get();
    }

    /** A restart of the engine under test: everything it did not write to its file is gone. */
    void reopen() {
        subject.close();
        subject = opener.get();
    }

    /** The engine under test, for what only it can be asked. */
    StorageEngine subject() {
        return subject;
    }

    /**
     * Everything observable, compared whole: the promise, the cursor, the fees, every account,
     * every log row of any status, the 'P's awaiting an outcome, and the sessions of {@code clients}.
     */
    void assertSameState(String when, Collection<Integer> clients) {
        same(when + ": promisedBallot", StorageEngine::promisedBallot);
        same(when + ": lastAppliedSeq", StorageEngine::lastAppliedSeq);
        same(when + ": feesCollected", StorageEngine::feesCollected);
        same(when + ": snapshotAccounts", StorageEngine::snapshotAccounts);
        same(when + ": whole log", s -> s.logEntriesBetween(1, Long.MAX_VALUE));
        same(when + ": awaitingOutcome", StorageEngine::awaitingOutcome);
        for (int client : clients) {
            same(when + ": session of client " + client, s -> s.clientSession(client));
        }
    }

    // ---- the SPI, twice ---------------------------------------------------------

    @Override public Ballot promisedBallot() { return same("promisedBallot()", StorageEngine::promisedBallot); }

    @Override public void promise(Ballot ballot) {
        same("promise(" + ballot + ")", s -> { s.promise(ballot); return null; });
    }

    @Override public void accept(long seq, Phase phase, Ballot ballot, LogValue value) {
        same("accept(" + seq + ", " + phase + ", " + ballot + ", " + value + ")",
                s -> { s.accept(seq, phase, ballot, value); return null; });
    }

    @Override public boolean markCommitted(long seq, Phase phase, Ballot ballot) {
        return same("markCommitted(" + seq + ", " + phase + ", " + ballot + ")", s -> s.markCommitted(seq, phase, ballot));
    }

    @Override public Optional<LogEntry> logEntry(long seq, Phase phase) {
        return same("logEntry(" + seq + ", " + phase + ")", s -> s.logEntry(seq, phase));
    }

    @Override public List<LogEntry> logEntriesBetween(long fromSeq, long toSeq) {
        return same("logEntriesBetween(" + fromSeq + ", " + toSeq + ")", s -> s.logEntriesBetween(fromSeq, toSeq));
    }

    @Override public NavigableMap<Long, List<Integer>> awaitingOutcome() {
        return same("awaitingOutcome()", StorageEngine::awaitingOutcome);
    }

    @Override public void learnChosen(long seq, Phase phase, Ballot ballot, LogValue value) {
        same("learnChosen(" + seq + ", " + phase + ", " + ballot + ", " + value + ")",
                s -> { s.learnChosen(seq, phase, ballot, value); return null; });
    }

    @Override public boolean execute(long seq, Phase phase) {
        return same("execute(" + seq + ", " + phase + ")", s -> s.execute(seq, phase));
    }

    @Override public Optional<Phase> executedOutcome(TxnId txnId) {
        return same("executedOutcome(" + txnId + ")", s -> s.executedOutcome(txnId));
    }

    @Override public long lastAppliedSeq() { return same("lastAppliedSeq()", StorageEngine::lastAppliedSeq); }

    @Override public Optional<AccountState> account(int accountId) {
        return same("account(" + accountId + ")", s -> s.account(accountId));
    }

    @Override public Optional<ClientSession> clientSession(int clientId) {
        return same("clientSession(" + clientId + ")", s -> s.clientSession(clientId));
    }

    @Override public long feesCollected() { return same("feesCollected()", StorageEngine::feesCollected); }

    @Override public void seedIfEmpty(Collection<Integer> accountIds, long savings, long checking) {
        same("seedIfEmpty(" + accountIds.size() + " accounts, " + savings + ", " + checking + ")",
                s -> { s.seedIfEmpty(accountIds, savings, checking); return null; });
    }

    @Override public List<AccountState> snapshotAccounts() {
        return same("snapshotAccounts()", StorageEngine::snapshotAccounts);
    }

    @Override public void close() {
        try {
            subject.close();
        } finally {
            reference.close();
        }
    }

    // ---- the comparison ---------------------------------------------------------

    private record Answer<T>(T value, RuntimeException thrown) {
        static <T> Answer<T> of(StorageEngine engine, Function<StorageEngine, T> call) {
            try {
                return new Answer<>(call.apply(engine), null);
            } catch (RuntimeException e) {
                return new Answer<>(null, e);
            }
        }

        @Override public String toString() {
            return thrown == null ? "returned " + value : "threw " + thrown;
        }
    }

    private String name() {
        return subject instanceof ManagedJpaStorage ? "JpaStorage" : subject.getClass().getSimpleName();
    }

    private <T> T same(String call, Function<StorageEngine, T> body) {
        Answer<T> expected = Answer.of(reference, body);
        Answer<T> actual = Answer.of(subject, body);
        boolean agree = expected.thrown() == null
                ? actual.thrown() == null && Objects.equals(expected.value(), actual.value())
                : actual.thrown() != null && actual.thrown().getClass() == expected.thrown().getClass();
        if (!agree) {
            AssertionError error = new AssertionError(name() + " differs from the reference at "
                    + call + "\n  MemoryStorage " + expected + "\n  " + name() + " " + actual);
            if (actual.thrown() != null) error.addSuppressed(actual.thrown());
            throw error;
        }
        if (expected.thrown() != null) {
            throw expected.thrown();
        }
        return expected.value();
    }
}
