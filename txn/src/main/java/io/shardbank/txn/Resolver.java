package io.shardbank.txn;

import io.shardbank.core.op.*;
import io.shardbank.core.types.log.AccountState;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.storage.StorageEngine;
import io.shardbank.storage.exception.StorageException;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * ARCHITECTURE 10.2, step 4 of 10.1: turns what the client asked for into what
 * the cluster will do. Reads the accounts the operation depends on and freezes
 * the answer into deltas plus a fee, so backups apply numbers and never re-run
 * this (ROADMAP 1.3).
 *
 * The ONLY place operation-specific write logic lives. The M4 coordinator calls
 * this same class, which is why it is not inside TxnCore.
 *
 * Reads executed state, so it is only correct while the caller holds the
 * operation's locks until the entry executes - otherwise a pipelined write to
 * the same account is invisible to it.
 */
public class Resolver {

    /** What resolution decided: either a value to replicate, or an abort before consensus. */
    public sealed interface Resolution {
        record Resolved(ResolvedTxn txn) implements Resolution {
            public Resolved {
                Objects.requireNonNull(txn, "txn");
            }
        }

        record Aborted(Outcome outcome) implements Resolution {
            public Aborted {
                Objects.requireNonNull(outcome, "outcome");
            }
        }
    }

    private final StorageEngine storage;
    private final long penalty;

    public Resolver(StorageEngine storage, long penalty) {
        this.storage = Objects.requireNonNull(storage, "storage");
        this.penalty = penalty;
    }

    public Resolution resolve(Operation op, TxnId txnId) {
        // Only the deciding account is ever read. For the arity-2 operations that is
        // N1: N2 is credited blind, which is what lets M4's participant act without
        // seeing N1 (11.5).
        Optional<AccountState> account = storage.account(op.decidingAccount());
        ResolvedTxn resolved;
        switch (op){
            case DepositChecking txn:
                resolved = new ResolvedTxn(txnId, op.type(),
                        List.of(new AccountDelta(txn.decidingAccount(), 0, txn.v(), false)), 0);
                break;
            case WriteCheck txn :
                if( account.get().savings() + account.get().checking() < txn.v()){
                    resolved = new ResolvedTxn(txnId, op.type(),
                            List.of(new AccountDelta(txn.decidingAccount(), 0,-(txn.v()+penalty), false)), penalty);
                } else {
                    resolved = new ResolvedTxn(txnId, op.type(),
                            List.of(new AccountDelta(txn.decidingAccount(), 0, -txn.v(), false)), 0);
                }
                break;
            case SendPayment txn:
                // The abort is a predicate on N1 alone (11.4): N2's balance never matters.
                if (account.get().checking() < txn.v()) {
                    return new Resolution.Aborted(Outcome.ABORTED_INSUFFICIENT_FUNDS);
                }
                resolved = new ResolvedTxn(txnId, op.type(), List.of(
                        AccountDelta.add(txn.n1(), 0, -txn.v()),
                        AccountDelta.add(txn.n2(), 0, txn.v())), 0);
                break;
            case Amalgamate txn:
                // 11.5: M is read here, under the lock on N1, and frozen into a constant.
                // N1 is SET to zero rather than reduced by M, so replaying the entry on a
                // diverged replica still lands on zero. Never aborts: M = 0 moves nothing
                // and commits, and a negative M (an overdrawn N1) moves the debt.
                long moved = account.get().savings() + account.get().checking();
                resolved = new ResolvedTxn(txnId, op.type(), List.of(
                        AccountDelta.set(txn.n1(), 0, 0),
                        AccountDelta.add(txn.n2(), 0, moved)), 0);
                break;
            case TransactSavings txn:
                // 10.2 (ROADMAP 7.2): only S(N) is read, and it may reach zero but never go
                // below - the half of I6(a) this operation is responsible for. An add, not a
                // set: like a deposit, the delta means the same on every replica.
                if (account.get().savings() + txn.v() < 0) {
                    return new Resolution.Aborted(Outcome.ABORTED_INSUFFICIENT_FUNDS);
                }
                resolved = new ResolvedTxn(txnId, op.type(),
                        List.of(AccountDelta.add(txn.decidingAccount(), txn.v(), 0)), 0);
                break;
            default:
                // BALANCE never gets here: TxnCore serves it on the read path (12).
                throw new UnsupportedOperationException("resolve " + op.type());
        }
        return new Resolution.Resolved(resolved);
    }
}
