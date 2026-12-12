package io.shardbank.storage.memory;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.ResolvedTxn;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.types.log.AccountState;
import io.shardbank.core.types.log.ClientSession;
import io.shardbank.core.types.log.EntryStatus;
import io.shardbank.core.types.log.LogEntry;
import io.shardbank.core.types.log.Phase;
import io.shardbank.storage.StorageEngine;
import io.shardbank.storage.exception.StorageException;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

/**
 * The reference StorageEngine: plain collections, no Hibernate, no protobuf.
 *
 * This is what the simulator runs (architecture section 6). Thousands of
 * seeded DST runs in CI therefore never touch a persistence context, never
 * depend on flush ordering, and stay as fast and reproducible as hand-written
 * JDBC would have been. It is also the reference implementation to diff
 * against when JpaStorage misbehaves, which is why roadmap 0.5 says to build
 * it FIRST - a hypothesis about JPA is much more expensive to test than a
 * comparison against something that obviously works.
 *
 * NOTHING IS ENCODED HERE. JpaStorage stores op_payload and resolved as blobs
 * because a column needs bytes; this one keeps the LogValue itself. Those core
 * types are records and deep-immutable - ResolvedTxn copies and sorts its
 * delta list in its constructor - so holding a reference is safe and no
 * defensive copy is needed.
 *
 * EVERY MAP IS SORTED, ON PURPOSE. Section 6 forbids HashMap iteration in
 * anything the simulator drives, because its order varies between JVM runs and
 * a DST failure that will not reproduce is worse than no DST at all. TreeMap
 * also gives snapshotAccounts() its account-id ordering for free, which is
 * what invariants I1 and I2 compare across replicas.
 *
 * ATOMICITY IS HAND-ROLLED. JpaStorage gets all-or-nothing from a SQLite
 * transaction. Here, every method that mutates more than one thing validates
 * everything it needs BEFORE it changes anything, so a throw leaves the store
 * exactly as it was. Getting that wrong is how the conformance test starts
 * failing on the second assertion instead of the first.
 *
 * Not thread-safe, deliberately: one writer thread per node (15.1), and the
 * simulator is single-threaded.
 */
public class MemoryStorage implements StorageEngine {

    /** (seq, phase), ordered: point lookups, and slices in log order. */
    private record LogKey(long seq, Phase phase) implements Comparable<LogKey> {
        @Override
        public int compareTo(LogKey o) {
            int bySeq = Long.compare(seq, o.seq);
            return bySeq != 0 ? bySeq : phase.compareTo(o.phase);
        }
    }

    /** One slot. Mutable where a real row would be updated in place: ballot, value, status. */
    private static final class Slot {
        private Ballot ballot;
        private LogValue value;
        private EntryStatus status;

        private Slot(Ballot ballot, LogValue value) {
            this.ballot = ballot;
            this.value = value;
            this.status = EntryStatus.ACCEPTED;
        }

        /** Forward only: ACCEPTED -> COMMITTED -> EXECUTED, same rule as PaxosLogEntity. */
        private void setStatus(EntryStatus next, long seq, Phase phase) {
            if (next.compareTo(status) < 0) {
                throw new IllegalStateException("status cannot go back from " + status + " to " + next
                        + " at seq " + seq + " phase " + phase);
            }
            status = next;
        }
    }

    /** Two balances per account (7.3). A long[2] rather than a record, because execution mutates it. */
    private static final class Balances {
        private long savings;
        private long checking;

        private Balances(long savings, long checking) {
            this.savings = savings;
            this.checking = checking;
        }
    }

    private final NavigableMap<LogKey, Slot> log = new TreeMap<>();
    private final NavigableMap<Integer, Balances> accounts = new TreeMap<>();
    private final NavigableMap<Integer, ClientSession> sessions = new TreeMap<>();

    /** fee_ledger is one row per cluster (7.3), and this node serves exactly one. */
    private final int clusterId;

    private Ballot promisedBallot = Ballot.NONE;
    private long lastAppliedSeq;
    private long feesCollected;

    /**
     * A fresh store, which is the state JpaStorage reaches only after Flyway
     * has inserted its node_state row: promised ballot NONE, nothing applied.
     */
    public MemoryStorage(int clusterId) {
        this.clusterId = clusterId;
    }

    @Override
    public Ballot promisedBallot() {
        return promisedBallot;
    }

    @Override
    public void promise(Ballot ballot) {
        if (ballot.compareTo(promisedBallot) < 0) {
            throw new IllegalArgumentException("Ballot less than current promised ballot");
        }
        if (ballot.equals(promisedBallot)) {
            return;
        }
        promisedBallot = ballot;
    }

    /**
     * An upsert, because until an entry is COMMITTED an acceptor must overwrite
     * it when a higher ballot re-proposes the slot (7.3b, RE-ACCEPT). Accepting
     * b also promises b, in the same step.
     */
    @Override
    public void accept(long seq, Phase phase, Ballot ballot, LogValue value) {
        if (ballot.compareTo(promisedBallot) < 0) {
            throw new StorageException("Ballot lower than current promised ballot");
        }
        boolean promiseRaised = ballot.isGreaterThan(promisedBallot);

        LogKey key = new LogKey(seq, phase);
        Slot slot = log.get(key);

        if (slot == null) {
            log.put(key, new Slot(ballot, value));
        } else if (slot.status == EntryStatus.ACCEPTED) {
            slot.ballot = ballot;
            slot.value = value;
        } else if (!sameValue(slot.value, value)) {
            // Committed or executed: equal ballots imply equal values, so a
            // disagreement here is invariant I3 breaking, not a re-delivery.
            throw new StorageException("different value re-accepted at committed seq "
                    + seq + " phase " + phase + " ballot " + ballot);
        }

        if (promiseRaised) {
            promisedBallot = ballot;
        }
    }

    /** No promise check and no promise change: this node is told a result, it does not vote. */
    @Override
    public void learnChosen(long seq, Phase phase, Ballot ballot, LogValue value) {
        LogKey key = new LogKey(seq, phase);
        Slot slot = log.get(key);
        if (slot == null) {
            slot = new Slot(ballot, value);
            slot.setStatus(EntryStatus.COMMITTED, seq, phase);
            log.put(key, slot);
        } else if (slot.status == EntryStatus.ACCEPTED) {
            slot.ballot = ballot;
            slot.value = value;
            slot.setStatus(EntryStatus.COMMITTED, seq, phase);
        } else if (!sameValue(slot.value, value)) {
            throw new StorageException("learned a different value at committed seq "
                    + seq + " phase " + phase + " ballot " + ballot);
        }
    }

    /**
     * Compared field by field to mirror JpaStorage, which diffs the two encoded blobs
     * and the client columns rather than a whole row.
     */
    private static boolean sameValue(LogValue stored, LogValue incoming) {
        return Objects.equals(stored.resolved(), incoming.resolved())
                && Objects.equals(stored.origin(), incoming.origin())
                && Objects.equals(stored.client(), incoming.client());
    }

    @Override
    public boolean markCommitted(long seq, Phase phase, Ballot ballot) {
        Slot slot = log.get(new LogKey(seq, phase));
        if (slot == null) {
            return false;
        }
        if (slot.status != EntryStatus.ACCEPTED) {
            return true;
        }
        // A node that accepted (b1, v1), missed ACCEPT(b2, v2) and then saw
        // COMMIT(b2) would otherwise commit v1 and diverge. The caller catches up.
        if (ballot.compareTo(slot.ballot) != 0) {
            return false;
        }
        slot.setStatus(EntryStatus.COMMITTED, seq, phase);
        return true;
    }

    @Override
    public Optional<LogEntry> logEntry(long seq, Phase phase) {
        Slot slot = log.get(new LogKey(seq, phase));
        return slot == null
                ? Optional.empty()
                : Optional.of(new LogEntry(seq, phase, slot.ballot, slot.value, slot.status));
    }

    /** LogKey already sorts by (seq, phase), so this is just a slice of the map. */
    @Override
    public List<LogEntry> logEntriesBetween(long fromSeq, long toSeq) {
        List<LogEntry> entries = new ArrayList<>();
        if (toSeq < fromSeq) {
            return List.of();
        }
        Phase first = Phase.values()[0];
        Phase last = Phase.values()[Phase.values().length - 1];
        for (Map.Entry<LogKey, Slot> e : log.subMap(new LogKey(fromSeq, first), true,
                new LogKey(toSeq, last), true).entrySet()) {
            Slot slot = e.getValue();
            entries.add(new LogEntry(e.getKey().seq(), e.getKey().phase(), slot.ballot, slot.value, slot.status));
        }
        return List.copyOf(entries);
    }

    /** A scan of the whole log, like executedOutcome: the reference stays obviously right. */
    @Override
    public NavigableMap<Long, List<Integer>> awaitingOutcome() {
        NavigableMap<Long, List<Integer>> awaiting = new TreeMap<>();
        for (Map.Entry<LogKey, Slot> e : log.entrySet()) {
            long seq = e.getKey().seq();
            Slot slot = e.getValue();
            if (e.getKey().phase() == Phase.PREPARE && slot.status == EntryStatus.EXECUTED
                    && !executed(seq, Phase.COMMIT) && !executed(seq, Phase.ABORT)) {
                awaiting.put(seq, slot.value.resolved().accounts());
            }
        }
        return Collections.unmodifiableNavigableMap(awaiting);
    }

    private boolean executed(long seq, Phase phase) {
        Slot slot = log.get(new LogKey(seq, phase));
        return slot != null && slot.status == EntryStatus.EXECUTED;
    }

    @Override
    public boolean execute(long seq, Phase phase) {
        Slot slot = log.get(new LogKey(seq, phase));
        if (slot == null) {
            throw new StorageException("execute on missing entry seq " + seq + " phase " + phase);
        }
        if (slot.status == EntryStatus.EXECUTED) {
            return false;                       // idempotent
        }
        if (slot.status != EntryStatus.COMMITTED) {
            throw new StorageException("execute before commit at seq " + seq + " phase " + phase);
        }

        // C and A share their seq with the P row that already moved the cursor
        // (7.3), so only N and P are checked against it and only they advance it.
        boolean advancesCursor = (phase == Phase.SINGLE || phase == Phase.PREPARE);
        if (advancesCursor && seq != lastAppliedSeq + 1) {
            throw new StorageException("out-of-order execute: seq " + seq
                    + " with lastAppliedSeq " + lastAppliedSeq);
        }

        // What this row changes. A 'P' only holds its deltas until the outcome: the 'C' at
        // the same seq applies them, and an 'A' leaves them unapplied, so there is nothing
        // to undo. The 'P' is checked before anything below mutates.
        ResolvedTxn applied = switch (phase) {
            case SINGLE -> slot.value.resolved();
            case PREPARE -> null;
            case COMMIT -> executedPrepare(seq, phase, slot.value.resolved().txnId());
            case ABORT -> {
                executedPrepare(seq, phase, slot.value.resolved().txnId());
                yield null;
            }
        };
        if (applied != null) {
            applyResolvedTxn(applied);
        }

        slot.setStatus(EntryStatus.EXECUTED, seq, phase);

        if (advancesCursor) {
            lastAppliedSeq = seq;
        }

        // A 'P' or 'A' row can carry the client too (7.3c, BY ROW), but neither finishes the
        // request: a session written at the 'P' would answer a retry COMMITTED before the
        // outcome is known, and one written at the 'A' would answer it COMMITTED for good.
        ClientRef client = slot.value.client();
        if (client != null && applied != null) {
            upsertClientSession(client, applied);
        }
        return true;
    }

    /** A scan of the whole log: the reference stays obviously right, and retries are rare. */
    @Override
    public Optional<Phase> executedOutcome(TxnId txnId) {
        for (Map.Entry<LogKey, Slot> e : log.entrySet()) {
            Phase phase = e.getKey().phase();
            Slot slot = e.getValue();
            if ((phase == Phase.COMMIT || phase == Phase.ABORT) && slot.status == EntryStatus.EXECUTED
                    && slot.value.resolved().txnId().equals(txnId)) {
                return Optional.of(phase);
            }
        }
        return Optional.empty();
    }

    /**
     * The deltas a 'C' or 'A' at this seq decides: its 'P' row's, which must have executed
     * already. On a backup that is behind, the outcome can be committed before the 'P' is
     * reached, and running it then would apply deltas ahead of the entries before them.
     */
    private ResolvedTxn executedPrepare(long seq, Phase outcome, TxnId txnId) {
        Slot prepare = log.get(new LogKey(seq, Phase.PREPARE));
        if (prepare == null || prepare.status != EntryStatus.EXECUTED) {
            throw new StorageException("execute " + outcome + " at seq " + seq + " before its 'P' executed");
        }
        ResolvedTxn prepared = prepare.value.resolved();
        if (!prepared.txnId().equals(txnId)) {
            throw new StorageException(outcome + " of " + txnId + " at seq " + seq
                    + " sits beside the 'P' of " + prepared.txnId());
        }
        return prepared;
    }

    /**
     * Resolves every account first and only then mutates, so a delta naming an
     * account this cluster does not own leaves the earlier deltas unapplied.
     * JpaStorage gets the same property from a rollback.
     */
    private void applyResolvedTxn(ResolvedTxn transaction) {
        List<Balances> targets = new ArrayList<>(transaction.deltas().size());
        for (AccountDelta delta : transaction.deltas()) {
            Balances balances = accounts.get(delta.accountId());
            if (balances == null) {
                throw new StorageException("No account exists for: " + delta.accountId());
            }
            targets.add(balances);
        }
        for (int i = 0; i < targets.size(); i++) {
            AccountDelta delta = transaction.deltas().get(i);
            Balances balances = targets.get(i);
            // AccountDelta's apply methods are the only definition of `absolute`.
            long savings = delta.applyToSavings(balances.savings);
            long checking = delta.applyToChecking(balances.checking);
            balances.savings = savings;
            balances.checking = checking;
        }
        applyFeeDelta(transaction.feeDelta());
    }

    private void applyFeeDelta(long delta) {
        if (delta == 0) {
            return;
        }
        if (delta < 0) {
            throw new IllegalArgumentException("fee delta must not be negative: " + delta);
        }
        feesCollected += delta;
    }

    /**
     * Raises the client's executed-timestamp watermark (7.3, client_sessions),
     * and caches what the reply needs to be resent (ClientSession javadoc).
     *
     * Forward only, and never an error. A row older than the session can
     * legitimately execute after a newer one: a client gives up on a
     * cross-shard request whose 'C' is still to come, sends its next request,
     * and that one's 'N' executes first. The older row was decided, so its
     * deltas apply - but the session stays with the newer request. Lowering it
     * would let a retry of the newer request run twice; throwing would stop
     * this cluster's execution at that row for good (StorageConformanceTest).
     */
    private void upsertClientSession(ClientRef client, ResolvedTxn resolved) {
        ClientSession previous = sessions.get(client.clientId());
        if (previous != null && client.timestamp() <= previous.lastTs()) {
            return;
        }
        sessions.put(client.clientId(),
                new ClientSession(client.clientId(), client.timestamp(), resolved.chargedFee()));
    }

    @Override
    public long lastAppliedSeq() {
        return lastAppliedSeq;
    }

    @Override
    public Optional<AccountState> account(int accountId) {
        Balances balances = accounts.get(accountId);
        return balances == null
                ? Optional.empty()
                : Optional.of(new AccountState(accountId, balances.savings, balances.checking));
    }

    @Override
    public Optional<ClientSession> clientSession(int clientId) {
        return Optional.ofNullable(sessions.get(clientId));
    }

    @Override
    public long feesCollected() {
        return feesCollected;
    }

    /**
     * First startup only. There is no fee_ledger row to create: a long that
     * starts at zero is already the row JpaStorage has to insert, so both
     * implementations report the same thing from a fresh store.
     */
    @Override
    public void seedIfEmpty(Collection<Integer> accountIds, long savings, long checking) {
        if (!accounts.isEmpty()) {
            return;
        }
        for (int id : accountIds) {
            accounts.put(id, new Balances(savings, checking));
        }
    }

    /** Ascending by account id, because I1 and I2 diff these lists across replicas. */
    @Override
    public List<AccountState> snapshotAccounts() {
        List<AccountState> snapshot = new ArrayList<>(accounts.size());
        for (Map.Entry<Integer, Balances> entry : accounts.entrySet()) {
            Balances balances = entry.getValue();
            snapshot.add(new AccountState(entry.getKey(), balances.savings, balances.checking));
        }
        return List.copyOf(snapshot);
    }

    /** Nothing to release. Kept for SPI symmetry, and so tests can close both the same way. */
    @Override
    public void close() {
        // no-op
    }

    /** For assertions and PrintDB: which cluster's fee ledger this store is. */
    public int clusterId() {
        return clusterId;
    }
}
