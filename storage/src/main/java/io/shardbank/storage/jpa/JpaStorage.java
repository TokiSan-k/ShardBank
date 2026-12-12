package io.shardbank.storage.jpa;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.*;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.log.*;
import io.shardbank.core.types.translator.LogValueTranslator;
import io.shardbank.storage.StorageEngine;
import io.shardbank.storage.entity.*;
import io.shardbank.storage.exception.StorageException;
import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityTransaction;

import java.util.*;
import java.util.function.Supplier;

public class JpaStorage implements StorageEngine {

    /** Rows per page when logEntriesBetween reads a range (15.4). */
    public static final int LOG_PAGE_ROWS = 512;

    /**
     * Keyset paging on the primary key, in SQL's order for it - phase by its code letter.
     * The first page passes afterPhase = "", below every letter, so it starts AT fromSeq.
     */
    private static final String LOG_PAGE =
            "SELECT e FROM PaxosLogEntity e"
            + " WHERE (e.id.seq > :afterSeq OR (e.id.seq = :afterSeq AND e.id.phase > :afterPhase))"
            + " AND e.id.seq <= :to"
            + " ORDER BY e.id.seq, e.id.phase";

    /**
     * ARCHITECTURE 7.3b's recovery query, with the outcome check narrowed to EXECUTED rows
     * (see awaitingOutcome). The key rows come in the same SELECT.
     */
    private static final String AWAITING_OUTCOME =
            "SELECT p FROM PaxosLogEntity p LEFT JOIN FETCH p.keys"
            + " WHERE p.id.phase = :prepare AND p.status = :executed"
            + " AND NOT EXISTS (SELECT o.id.seq FROM PaxosLogEntity o"
            + "     WHERE o.id.seq = p.id.seq AND o.id.phase IN :outcomes AND o.status = :executed)"
            + " ORDER BY p.id.seq";

    private final EntityManager em;
    private final LogValueTranslator lvTranslator = new LogValueTranslator();

    /** fee_ledger is one row per cluster (7.3), and this node serves exactly one. */
    private final int clusterId;

    private final int logPageRows;

    private Ballot promisedBallot;
    private long lastAppliedSeq;

    public JpaStorage(EntityManager _em, ClusterId _clusterId){
        this(_em, _clusterId, LOG_PAGE_ROWS);
    }

    /** Test seam: a page of a few rows lets a test see paging on a short log. */
    public JpaStorage(EntityManager _em, ClusterId _clusterId, int _logPageRows){
        if(_logPageRows < 1){
            throw new IllegalArgumentException("logPageRows must be at least 1: " + _logPageRows);
        }
        em = _em;
        clusterId = _clusterId.value();
        logPageRows = _logPageRows;
        loadNodeState();
    }

    @Override
    public Ballot promisedBallot() {
        return promisedBallot;
    }

    /**
     * Sets promisedBallot and LastAppliedSeq in a single transaction.
     */
    private void loadNodeState(){
        EntityTransaction txn = em.getTransaction();
        txn.begin();
        try {
            NodeStateEntity nodeStateEntity = em.find(NodeStateEntity.class, NodeStateEntity.ID);
            if(nodeStateEntity == null){
                throw new StorageException("node_state row missing");
            }
            promisedBallot = nodeStateEntity.getBallot();
            lastAppliedSeq = nodeStateEntity.getLastAppliedSeq();
            txn.commit();
        }catch (RuntimeException ex){
            if(txn.isActive()){
                txn.rollback();
            }
            em.clear();
            throw ex instanceof StorageException se ? se : new StorageException("Error: Reading Ballot in NodeState", ex);
        }
    }

    /**
     * @param ballot
     * Cache's promisedBallot on successful save.
     */
    @Override
    public void promise(Ballot ballot) {
        if(ballot.compareTo(promisedBallot) < 0){
            throw new IllegalArgumentException("Ballot less than current promised ballot");
        }

        if(ballot.equals(promisedBallot)){
            return;
        }

        EntityTransaction txn = em.getTransaction();
        txn.begin();
        try{
            NodeStateEntity nodeStateEntity = em.find(NodeStateEntity.class, NodeStateEntity.ID);
            if(nodeStateEntity == null){
                throw new StorageException("node_state row missing");
            }
            nodeStateEntity.setBallot(ballot);
            txn.commit();
        }catch (RuntimeException ex){
            if(txn.isActive()){
                txn.rollback();
            }
            em.clear();
            throw ex instanceof StorageException se ? se : new StorageException("Error in persisting ballot: "+ballot, ex);
        }
        promisedBallot = ballot;
    }

    @Override
    public void accept(long seq, Phase phase, Ballot ballot, LogValue value) {
        if(ballot.compareTo(promisedBallot) < 0){
            throw new StorageException("Ballot lower than current promised ballot");
        }
        boolean promiseRaised = ballot.isGreaterThan(promisedBallot);

        EntityTransaction txn = em.getTransaction();
        txn.begin();
        try {
            byte[] opPayload = lvTranslator.encodeOperation(value.origin());
            byte[] resolvedTxn = lvTranslator.encodeResolved(value.resolved());

            PaxosLogEntity entry = em.find(PaxosLogEntity.class, new PaxosLogId(seq, phase));

            if(entry == null){
                entry = new PaxosLogEntity(seq, phase, ballot, value.resolved().txnId(), value.resolved().type(),
                        opPayload, resolvedTxn, value.client());
                entry.setKeys(keysOf(value.resolved()));
                em.persist(entry);
            } else if(entry.getStatus() == EntryStatus.ACCEPTED){
                entry.setBallot(ballot);
                entry.setValue(value.resolved().txnId(), value.resolved().type(), opPayload, resolvedTxn, value.client());
                entry.setKeys(keysOf(value.resolved()));
            } else{
                //Committed || Executed
                if(!Arrays.equals(entry.getResolved(), resolvedTxn)
                        || !Arrays.equals(entry.getOpPayload(), opPayload)
                        || !Objects.equals(entry.getClient(), value.client())){
                    throw new StorageException("different value re-accepted at committed seq "
                            + seq + " phase " + phase + " ballot " + ballot);
                }
            }
            if(promiseRaised){
                NodeStateEntity nodeStateEntity = em.find(NodeStateEntity.class, NodeStateEntity.ID);
                if(nodeStateEntity == null){
                    throw new StorageException("node_state row missing");
                }
                nodeStateEntity.setBallot(ballot);
            }
            txn.commit();
        } catch (RuntimeException ex){
            if(txn.isActive()){
                txn.rollback();
            }
            throw ex instanceof StorageException se ? se
                    : new StorageException("Error accepting seq " + seq + " phase " + phase + " ballot " + ballot, ex);
        } finally {
            em.clear();
        }
        if(promiseRaised) {
            promisedBallot = ballot;
        }
    }

    @Override
    public boolean markCommitted(long seq, Phase phase, Ballot ballot) {
        EntityTransaction eTxn = em.getTransaction();
        eTxn.begin();
        try{
            PaxosLogEntity entry = em.find(PaxosLogEntity.class, new PaxosLogId(seq, phase));
            if(entry == null){
                eTxn.commit();
                return false;
            } else if(entry.getStatus() == EntryStatus.ACCEPTED){
                if(ballot.compareTo(entry.getBallot()) == 0){
                    entry.setStatus(EntryStatus.COMMITTED);

                    eTxn.commit();
                    return true;
                } else {
                    eTxn.commit();
                    return false;
                }
            } else{
                eTxn.commit();
                return true;
            }
        } catch(RuntimeException ex) {
            if(eTxn.isActive()){
                eTxn.rollback();
            }
            throw ex instanceof StorageException se ? se
                    : new StorageException("Error Committing seq " + seq + " phase " + phase + " ballot " + ballot, ex);
        } finally {
            em.clear();
        }
    }

    /**
     * The stored slot, rebuilt into core/ types. Does NOT fetch the key rows:
     * they are a recovery index, not part of the decided value, and the
     * fetch-joined scan in 7.3b is the one place that wants them.
     */
    @Override
    public Optional<LogEntry> logEntry(long seq, Phase phase) {
        return read("seq " + seq + " phase " + phase, () -> {
            PaxosLogEntity entry = em.find(PaxosLogEntity.class, new PaxosLogId(seq, phase));
            return entry == null ? Optional.<LogEntry>empty() : Optional.of(toLogEntry(entry));
        });
    }

    /**
     * One read() per page, so the persistence context is cleared between pages: what this
     * holds while reading is one page of managed rows and their dirty-checking snapshots,
     * however long the range (15.4 step 2). Keyset, not OFFSET, which would have SQLite
     * step over every earlier row again for each page.
     *
     * Sorted by phase in Java, not in SQL: the phase column holds the code letter, and
     * ORDER BY on it gives A, C, N, P instead of the N, P, C, A that MemoryStorage
     * returns - and the SPI promises both the same order. That order is still a total
     * order, which is all the keyset needs. Like logEntry, never touches the lazy key rows.
     */
    @Override
    public List<LogEntry> logEntriesBetween(long fromSeq, long toSeq) {
        if(toSeq < fromSeq){
            return List.of();
        }
        List<LogEntry> entries = new ArrayList<>();
        long afterSeq = fromSeq;
        String afterPhase = "";
        while(true){
            long pageSeq = afterSeq;
            String pagePhase = afterPhase;
            List<LogEntry> page = read("log seq " + fromSeq + ".." + toSeq + ", page after " + pageSeq + pagePhase, () ->
                    em.createQuery(LOG_PAGE, PaxosLogEntity.class)
                            .setParameter("afterSeq", pageSeq)
                            .setParameter("afterPhase", pagePhase)
                            .setParameter("to", toSeq)
                            .setMaxResults(logPageRows)
                            .getResultStream()
                            .map(this::toLogEntry)
                            .toList());
            entries.addAll(page);
            if(page.size() < logPageRows){
                break;
            }
            afterSeq = page.getLast().seq();
            afterPhase = String.valueOf(page.getLast().phase().code());
        }
        entries.sort(Comparator.comparingLong(LogEntry::seq).thenComparing(LogEntry::phase));
        return List.copyOf(entries);
    }

    /**
     * One SELECT, the key rows fetch-joined (7.3b). Walking each 'P''s lazy getKeys()
     * instead is just as correct and issues one more SELECT per in-doubt transaction,
     * which no short test log would ever notice (RecoveryQueryTest counts them).
     *
     * Narrower than the 7.3b sketch, which drops a 'P' as soon as ANY outcome row sits
     * beside it: a 'C' that is only ACCEPTED, or COMMITTED and not yet applied, would then
     * let the cursor stop waiting on accounts that are still held.
     */
    @Override
    public NavigableMap<Long, List<Integer>> awaitingOutcome() {
        return read("'P' rows awaiting an outcome", () -> {
            NavigableMap<Long, List<Integer>> awaiting = new TreeMap<>();
            for(PaxosLogEntity prepare : em.createQuery(AWAITING_OUTCOME, PaxosLogEntity.class)
                    .setParameter("prepare", String.valueOf(Phase.PREPARE.code()))
                    .setParameter("outcomes", List.of(String.valueOf(Phase.COMMIT.code()),
                            String.valueOf(Phase.ABORT.code())))
                    .setParameter("executed", EntryStatus.EXECUTED)
                    .getResultList()){
                awaiting.put(prepare.getSeq(), prepare.getKeys().stream()
                        .map(PaxosLogKeyEntity::getAccountId)
                        .sorted()
                        .toList());
            }
            return Collections.unmodifiableNavigableMap(awaiting);
        });
    }

    /** Same shape as accept(), minus the promise: this node is told a result, it does not vote. */
    @Override
    public void learnChosen(long seq, Phase phase, Ballot ballot, LogValue value) {
        EntityTransaction txn = em.getTransaction();
        txn.begin();
        try {
            byte[] opPayload = lvTranslator.encodeOperation(value.origin());
            byte[] resolvedTxn = lvTranslator.encodeResolved(value.resolved());
            PaxosLogEntity entry = em.find(PaxosLogEntity.class, new PaxosLogId(seq, phase));

            if(entry == null){
                entry = new PaxosLogEntity(seq, phase, ballot, value.resolved().txnId(), value.resolved().type(),
                        opPayload, resolvedTxn, value.client());
                entry.setKeys(keysOf(value.resolved()));
                entry.setStatus(EntryStatus.COMMITTED);
                em.persist(entry);
            } else if(entry.getStatus() == EntryStatus.ACCEPTED){
                entry.setBallot(ballot);
                entry.setValue(value.resolved().txnId(), value.resolved().type(), opPayload, resolvedTxn, value.client());
                entry.setKeys(keysOf(value.resolved()));
                entry.setStatus(EntryStatus.COMMITTED);
            } else if(!Arrays.equals(entry.getResolved(), resolvedTxn)
                    || !Arrays.equals(entry.getOpPayload(), opPayload)
                    || !Objects.equals(entry.getClient(), value.client())){
                throw new StorageException("learned a different value at committed seq "
                        + seq + " phase " + phase + " ballot " + ballot);
            }
            txn.commit();
        } catch (RuntimeException ex){
            if(txn.isActive()){
                txn.rollback();
            }
            throw ex instanceof StorageException se ? se
                    : new StorageException("Error learning seq " + seq + " phase " + phase + " ballot " + ballot, ex);
        } finally {
            em.clear();
        }
    }

    private LogEntry toLogEntry(PaxosLogEntity entry) {
        return new LogEntry(
                entry.getSeq(),
                entry.getPhase(),
                entry.getBallot(),
                new LogValue(
                        lvTranslator.decodeResolved(entry.getResolved()),
                        lvTranslator.decodeOperation(entry.getOpPayload()), // null for entries no client sent
                        entry.getClient()),
                entry.getStatus());
    }

    @Override
    public boolean execute(long seq, Phase phase) {
        EntityTransaction eTxn = em.getTransaction();
        eTxn.begin();
        boolean advance = false;
        try{
            PaxosLogEntity entry = em.find(PaxosLogEntity.class, new PaxosLogId(seq, phase));
            if (entry == null) {
                throw new StorageException("execute on missing entry seq " + seq + " phase " + phase);
            }
            if (entry.getStatus() == EntryStatus.EXECUTED) {
                eTxn.commit();
                return false;
            }
            if (entry.getStatus() != EntryStatus.COMMITTED) {
                throw new StorageException("execute before commit at seq " + seq + " phase " + phase);
            }

            boolean advancesCursor = (phase == Phase.SINGLE || phase == Phase.PREPARE);
            if (advancesCursor && seq != lastAppliedSeq + 1) {
                throw new StorageException("out-of-order execute: seq " + seq
                        + " with lastAppliedSeq " + lastAppliedSeq);
            }

            // What this row changes. A 'P' only holds its deltas until the outcome: the 'C'
            // at the same seq applies them, and an 'A' leaves them unapplied, so there is
            // nothing to undo.
            ResolvedTxn resolved = lvTranslator.decodeResolved(entry.getResolved());
            ResolvedTxn applied = switch (phase) {
                case SINGLE  -> resolved;
                case PREPARE -> null;
                case COMMIT  -> executedPrepare(seq, phase, resolved.txnId());
                case ABORT   -> {
                    executedPrepare(seq, phase, resolved.txnId());
                    yield null;
                }
            };
            if (applied != null) {
                applyResolvedTxn(applied);
            }

            // Same transaction as the balance write, on purpose (7.3c): as a
            // separate commit, a crash between the two replays this entry on
            // restart and applies a DEPOSIT_CHECKING twice.
            entry.setStatus(EntryStatus.EXECUTED);

            if (advancesCursor) {
                NodeStateEntity ns = em.find(NodeStateEntity.class, NodeStateEntity.ID);
                if (ns == null) throw new StorageException("node_state row missing");
                ns.setLastAppliedSeq(seq);
                advance = true;
            }

            // A 'P' or 'A' row can carry the client too (7.3c, BY ROW), but neither
            // finishes the request: a session written at the 'P' would answer a retry
            // COMMITTED before the outcome is known, and one written at the 'A' would
            // answer it COMMITTED for good.
            ClientRef client = entry.getClient();
            if (client != null && applied != null) {
                upsertClientSession(client, applied); // M1 task 1.5, same transaction
            }

            eTxn.commit();
        } catch(RuntimeException ex){
            if(eTxn.isActive()){
                eTxn.rollback();
            }
            throw ex instanceof StorageException se ? se
                    : new StorageException("Error Executing seq " + seq + " phase " + phase, ex);
        } finally {
            em.clear();
        }
        if(advance){
            lastAppliedSeq = seq;
        }
        return true;
    }

    /** By the txn_id column, which is copied out of resolved so that no blob is decoded (7.3c). */
    @Override
    public Optional<Phase> executedOutcome(TxnId txnId){
        return read("outcome of " + txnId, () ->
                em.createQuery("SELECT e FROM PaxosLogEntity e WHERE e.txnId = :txn"
                                + " AND e.id.phase IN :outcomes AND e.status = :executed", PaxosLogEntity.class)
                        .setParameter("txn", txnId.value())
                        .setParameter("outcomes", List.of(String.valueOf(Phase.COMMIT.code()),
                                String.valueOf(Phase.ABORT.code())))
                        .setParameter("executed", EntryStatus.EXECUTED)
                        .getResultStream()
                        .map(PaxosLogEntity::getPhase)
                        .findFirst());
    }

    /**
     * The deltas a 'C' or 'A' at this seq decides: its 'P' row's, which must have executed
     * already. On a backup that is behind, the outcome can be committed before the 'P' is
     * reached, and running it then would apply deltas ahead of the entries before them.
     */
    private ResolvedTxn executedPrepare(long seq, Phase outcome, TxnId txnId){
        PaxosLogEntity prepare = em.find(PaxosLogEntity.class, new PaxosLogId(seq, Phase.PREPARE));
        if(prepare == null || prepare.getStatus() != EntryStatus.EXECUTED){
            throw new StorageException("execute " + outcome + " at seq " + seq + " before its 'P' executed");
        }
        ResolvedTxn prepared = lvTranslator.decodeResolved(prepare.getResolved());
        if(!prepared.txnId().equals(txnId)){
            throw new StorageException(outcome + " of " + txnId + " at seq " + seq
                    + " sits beside the 'P' of " + prepared.txnId());
        }
        return prepared;
    }

    private void applyResolvedTxn(ResolvedTxn transaction){
        for(AccountDelta accDelta : transaction.deltas()){
            AccountEntity acc = em.find(AccountEntity.class, accDelta.accountId());
            if(acc == null){
                throw new StorageException("No account exists for: "+accDelta.accountId());
            }
            // AccountDelta's two apply methods are the only definition of what
            // `absolute` means - re-deciding it here is how this and the I10
            // checker drift apart, and AMALGAMATE's abort path is what pays.
            acc.setSavings(accDelta.applyToSavings(acc.getSavings()));
            acc.setChecking(accDelta.applyToChecking(acc.getChecking()));
        }
        applyFeeDelta(transaction.feeDelta());
    }

    private void applyFeeDelta(long delta){
        if(delta == 0){
            return;
        }
        FeeLedgerEntity feeLedger = em.find(FeeLedgerEntity.class, clusterId);
        if(feeLedger == null){
            throw new StorageException("fee_ledger row missing for cluster " + clusterId);
        }
        feeLedger.addFees(delta);
    }

    /**
     * Raises the client's executed-timestamp watermark inside the execution
     * transaction (7.3, client_sessions). A separate commit would let a crash
     * between the two run a client retry a second time.
     *
     * Also caches what the reply needs to be resent (core ClientSession javadoc).
     * Forward only, never an error, exactly as MemoryStorage: an older request
     * executing after a newer one keeps its deltas but not the session (see
     * MemoryStorage.upsertClientSession for why both alternatives are worse).
     */
    private void upsertClientSession(ClientRef client, ResolvedTxn resolved){
        ClientSessionEntity session = em.find(ClientSessionEntity.class, client.clientId());
        if(session == null){
            em.persist(new ClientSessionEntity(client.clientId(), client.timestamp(), resolved.chargedFee()));
        } else if(client.timestamp() > session.getLastTs()) {
            session.setLastTs(client.timestamp());
            session.setLastPenaltyApplied(resolved.chargedFee());
        }
    }

    @Override
    public long lastAppliedSeq() {
        return lastAppliedSeq;
    }

    @Override
    public Optional<AccountState> account(int accountId) {
        return read("account " + accountId, () -> {
            AccountEntity acc = em.find(AccountEntity.class, accountId);
            return acc == null
                    ? Optional.empty()
                    : Optional.of(new AccountState(acc.getAccountId(), acc.getSavings(), acc.getChecking()));
        });
    }

    @Override
    public Optional<ClientSession> clientSession(int clientId) {
        return read("client session " + clientId, () -> {
            ClientSessionEntity session = em.find(ClientSessionEntity.class, clientId);
            return session == null
                    ? Optional.empty()
                    : Optional.of(new ClientSession(session.getClientId(), session.getLastTs(),
                            session.isLastPenaltyApplied()));
        });
    }

    @Override
    public long feesCollected() {
        return read("fees collected", () -> {
            FeeLedgerEntity feeLedger = em.find(FeeLedgerEntity.class, clusterId);
            if(feeLedger == null){
                throw new StorageException("fee_ledger row missing for cluster " + clusterId);
            }
            return feeLedger.getFeesCollected();
        });
    }

    /**
     * First startup only, and creates cluster's accounts, and its own fee_ledger row.
     * Each node creates its own accounts and fee_ledger if not already created.
     * The Flyway migration cannot create the latter because the cluster id is node
     * configuration, not schema.
     */
    @Override   //Check
    public void seedIfEmpty(Collection<Integer> accountIds, long savings, long checking) {
        EntityTransaction eTxn = em.getTransaction();
        eTxn.begin();
        try {
            if(em.find(FeeLedgerEntity.class, clusterId) == null){
                em.persist(new FeeLedgerEntity(clusterId, 0L));
            }
            long existing = em.createQuery("SELECT COUNT(a) FROM AccountEntity a", Long.class)
                    .getSingleResult();
            if(existing == 0){
                for(int id : accountIds){
                    em.persist(new AccountEntity(id, savings, checking));
                }
            }
            eTxn.commit();
        } catch (RuntimeException ex){
            if(eTxn.isActive()){
                eTxn.rollback();
            }
            throw ex instanceof StorageException se ? se
                    : new StorageException("Error seeding " + accountIds.size() + " accounts", ex);
        } finally {
            em.clear();
        }
    }

    /**
     * Ordered by account id so two replicas produce identical lists: this is
     * what the I1 conservation check and the I2 cross-replica diff compare.
     */
    @Override
    public List<AccountState> snapshotAccounts() {
        return read("account snapshot", () ->
                em.createQuery("SELECT a FROM AccountEntity a ORDER BY a.accountId", AccountEntity.class)
                        .getResultStream()
                        .map(acc -> new AccountState(acc.getAccountId(), acc.getSavings(), acc.getChecking()))
                        .toList());
    }

    /** Closes the EntityManager only. The factory is owned by whoever built it. */
    @Override
    public void close(){
        if(em.isOpen()){
            em.close();
        }
    }

    /**
     * Every read goes through one transaction and clears the persistence
     * context afterwards, exactly like the writes above. Leaving read entities
     * managed on the long-lived writer EntityManager is what makes every later
     * flush dirty-check rows nobody touched (15.2).
     */
    private <T> T read(String what, Supplier<T> body){
        EntityTransaction eTxn = em.getTransaction();
        eTxn.begin();
        try {
            T result = body.get();
            eTxn.commit();
            return result;
        } catch (RuntimeException ex){
            if(eTxn.isActive()){
                eTxn.rollback();
            }
            throw ex instanceof StorageException se ? se
                    : new StorageException("Error reading " + what, ex);
        } finally {
            em.clear();
        }
    }

    private static List<AccountRef> keysOf(ResolvedTxn resolved) {
        return resolved.accounts().stream()
                .map(id -> new AccountRef(id, LockMode.EXCLUSIVE))
                .toList();
    }
}