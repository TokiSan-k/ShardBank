package io.shardbank.storage;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.types.log.AccountState;
import io.shardbank.core.types.log.ClientSession;
import io.shardbank.core.types.log.LogEntry;
import io.shardbank.core.types.log.Phase;

import java.util.Collection;
import java.util.List;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.stream.IntStream;

public interface StorageEngine extends AutoCloseable{

    Ballot promisedBallot();
    void promise(Ballot ballot);

    void accept(long seq, Phase phase, Ballot ballot, LogValue value);
    boolean markCommitted(long seq, Phase phase, Ballot ballot);

    Optional<LogEntry> logEntry(long seq, Phase phase);

    /**
     * Every stored slot with fromSeq <= seq <= toSeq, whatever its status, ascending by
     * seq and then by Phase declaration order (N, P, C, A) - the same order in every
     * implementation, because a PROMISE built from it must not depend on which engine
     * the node runs. What a PROMISE reports as its acceptLog (ARCHITECTURE 9.3) and what
     * a CATCHUP_RESP is cut from (9.5).
     *
     * Read in pages (15.4): what an engine holds while reading stays one page, however
     * long the range. The list it returns is still the whole range: a PROMISE asks from
     * the candidate's first unfinished seq (ROADMAP 2.8), and a candidate far behind still
     * asks for a long one.
     */
    List<LogEntry> logEntriesBetween(long fromSeq, long toSeq);

    /**
     * Restart's in-doubt scan (ARCHITECTURE 15.4 step 3): every EXECUTED 'P' whose 'C' or
     * 'A' has not EXECUTED here, as seq -> the accounts the 'P' holds deltas for, both
     * ascending. These are the seqs PaxosCore's execution cursor must keep waiting on.
     *
     * An outcome row that is only ACCEPTED is a vote, not a decision. One that is COMMITTED
     * is decided but not applied: the cursor applies it first thing after a restart, and
     * until it has, its 'P''s accounts are still held. Both keep the 'P' in this map.
     *
     * From the paxos_log_keys index, never by decoding the log (7.3b): one query, however
     * many 'P's are in doubt.
     */
    NavigableMap<Long, List<Integer>> awaitingOutcome();

    /**
     * Records a value this node LEARNED was chosen, from a peer that holds it committed
     * (catch-up, ARCHITECTURE 9.5). Not an acceptance: there is no promise check, and
     * the promised ballot does not move - this node is not voting, it is being told the
     * result of a vote.
     *
     *   absent or ACCEPTED  -> stored with this ballot and value, status COMMITTED. An
     *                          ACCEPTED value that differs is overwritten: a slot has
     *                          one chosen value, so what this node held there lost.
     *   COMMITTED/EXECUTED  -> the values must already be equal; if not, two replicas
     *                          decided different values at one seq (I3) and this throws.
     */
    void learnChosen(long seq, Phase phase, Ballot ballot, LogValue value);

    /**
     * Applies the committed row at (seq, phase) in one storage transaction with its EXECUTED
     * mark. False if it had executed already; throws if it is not committed.
     *
     *   'N'  applies its own deltas and fee. Moves last_applied_seq.
     *   'P'  changes no balance: it holds the deltas until the outcome. Moves last_applied_seq.
     *   'C'  applies the deltas and fee of the 'P' at its seq.
     *   'A'  changes nothing: the 'P''s deltas are never applied, so there is nothing to undo.
     *
     * 'C' and 'A' share their 'P''s seq, so they leave last_applied_seq alone, and they throw
     * unless that 'P' - the same transaction's - has executed first. Only 'N' and 'C' write
     * the client's session: they are the rows that finish a request. The session only moves
     * forward: a row whose client timestamp is not above it still applies, and leaves the
     * session as it was.
     *
     * All or nothing: if it throws, no balance, fee, session, status or cursor has changed.
     */
    boolean execute(long seq, Phase phase);

    /**
     * How this transaction ended here: the phase of its executed 'C' or 'A' row, if there is
     * one. A participant reads it to answer a TPC_COMMIT it already carried out - its ACK was
     * lost, and the coordinator is retrying (ROADMAP 4.4). From the log, not from memory, so
     * a new leader of the cluster answers the same way.
     */
    Optional<Phase> executedOutcome(TxnId txnId);


    long lastAppliedSeq();
    Optional<AccountState> account(int accountId);
    Optional<ClientSession> clientSession(int clientId);
    long feesCollected();


    /**
     * First startup only: creates exactly these accounts, each with the same balances,
     * if the store holds no accounts yet. A node seeds only what its cluster owns
     * (ROADMAP 3.4; ARCHITECTURE 7.3, "only keys this cluster owns"), and with resharding
     * overrides that is not one contiguous range - hence a collection. All or nothing:
     * a store that already has accounts is left alone, so seeding range by range in
     * separate calls would stop after the first.
     */
    void seedIfEmpty(Collection<Integer> accountIds, long savings, long checking);

    /** Every account in firstAccount..lastAccount: a single-cluster setup, or a test. */
    default void seedIfEmpty(int firstAccount, int lastAccount, long savings, long checking) {
        if (firstAccount > lastAccount) {
            throw new IllegalArgumentException("empty account range: " + firstAccount + ".." + lastAccount);
        }
        seedIfEmpty(IntStream.rangeClosed(firstAccount, lastAccount).boxed().toList(), savings, checking);
    }
    List<AccountState> snapshotAccounts();

    @Override
    void close();
}
