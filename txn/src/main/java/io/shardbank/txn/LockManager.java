package io.shardbank.txn;

import io.shardbank.core.op.AccountRef;
import io.shardbank.core.op.LockMode;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * Per-account locks, no-wait (ARCHITECTURE 10.1 steps 2-3, 10.4 WHY NO-WAIT).
 * A request either gets every lock in its plan at once or gets none and aborts;
 * nothing ever waits, so there is no wait-for graph and no deadlock.
 *
 * Takes a LOCK PLAN (7.5, ROADMAP 3.3), never a fixed pair: one account for the
 * arity-1 writes, two for SEND_PAYMENT and AMALGAMATE, none for BALANCE.
 *
 * Leader only, and in memory only at M1: backups never lock, and a leader that
 * steps down drops the table. M4 rebuilds it on restart from paxos_log_keys.
 *
 * Every mode conflicts with every other. The only SHARED user would be BALANCE,
 * and it takes no lock at all (12.3); field-granularity locking is stretch S4b.
 */
public class LockManager {

    private final Map<Integer, LockEntry> holders = new HashMap<>();

    /**
     * All or nothing: checks every account before taking any, so a refused
     * request leaves the table exactly as it found it.
     *
     * The plan must be in ascending account id (7.5 CANONICAL ACQUISITION ORDER).
     * No-wait does not need that for correctness - nothing waits, so there is no
     * cycle to order away - but it keeps acquisition traces comparable between runs
     * and lets no-wait be swapped for wait-die later without re-deriving anything.
     * Enforced rather than hoped for, so nobody "optimises" it away. Strictly
     * ascending also means no account twice: (N, N) must have been refused as
     * INVALID_ARGUMENT before it got here, or it would abort against itself.
     *
     * @return false if any account in the plan is already held
     */
    public boolean tryAcquire(List<AccountRef> plan, TxnId txnId, TxnType type) {
        requireAscending(plan);
        for (AccountRef ref : plan) {
            if (holders.containsKey(ref.accountId())) {
                return false;
            }
        }
        for (AccountRef ref : plan) {
            holders.put(ref.accountId(), new LockEntry(txnId, type, ref.mode()));
        }
        return true;
    }

    /**
     * For entries a new leader recovered (ROADMAP 2.4): they are in the log already,
     * so there is nothing to refuse - the lock exists only to keep new requests off
     * these accounts until the entries have executed. Takes the account even if an
     * earlier recovered entry holds it: execution is in seq order, so the account must
     * stay locked until the LAST pending entry that touches it is applied, and that is
     * the one whose onExecuted will find itself the holder and release it.
     */
    public void holdUntilExecuted(TxnId txnId, TxnType type, List<Integer> accounts) {
        for (int account : accounts) {
            // Everything in the log that touches an account writes it.
            holders.put(account, new LockEntry(txnId, type, LockMode.EXCLUSIVE));
        }
    }

    /**
     * Releases only what this txn holds. An account held by someone else is left
     * alone, so a stray or repeated release cannot free another request's lock.
     */
    public void release(TxnId txnId, List<Integer> accounts) {
        for (int account : accounts) {
            LockEntry held = holders.get(account);
            if (held != null && held.txnId().equals(txnId)) {
                holders.remove(account);
            }
        }
    }

    public void clear() {
        holders.clear();
    }

    /** Invariant I5 at a quiet point: nothing is still locked. */
    public boolean isEmpty() {
        return holders.isEmpty();
    }

    /** Account -> holder, ascending by account. A copy: for PrintLocks (3.6) and invariant checks. */
    public SortedMap<Integer, LockEntry> snapshot() {
        return Collections.unmodifiableSortedMap(new TreeMap<>(holders));
    }

    private static void requireAscending(List<AccountRef> plan) {
        for (int i = 1; i < plan.size(); i++) {
            if (plan.get(i - 1).accountId() >= plan.get(i).accountId()) {
                throw new IllegalArgumentException("lock plan must be strictly ascending by account id: " + plan);
            }
        }
    }
}
