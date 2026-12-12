package io.shardbank.bench;

import io.shardbank.core.op.Amalgamate;
import io.shardbank.core.op.Balance;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.Operation;
import io.shardbank.core.op.SendPayment;
import io.shardbank.core.op.TransactSavings;
import io.shardbank.core.op.WriteCheck;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Outcome;

import java.util.Locale;
import java.util.concurrent.atomic.LongAdder;

/**
 * Invariant I1 from outside the cluster (ARCHITECTURE 17; ROADMAP 7.8 asks for it after every
 * run): the money in all accounts at the end must equal the money at the start plus what the
 * bench was TOLD happened. A COMMITTED deposit that is not in the end balances is an
 * acknowledged write lost - the one thing a bank must never do.
 *
 * <p>Only three operations move money in or out of the accounts: DEPOSIT_CHECKING (+V),
 * WRITE_CHECK (-V, and -penalty more when the reply says one was charged: the fee leaves the
 * accounts for the fee ledger, which BALANCE does not show) and TRANSACT_SAVINGS (+V).
 * SEND_PAYMENT and AMALGAMATE move it between accounts, and a refused or aborted request
 * changed nothing.
 *
 * <p>A request with no reply is unknown: it may or may not have executed, so it widens the
 * expected total to a range instead of being guessed at. A two-account one has a further
 * catch - still in flight at the end scan, it could be applied in one cluster and not yet in
 * the other, so a total outside the range with such a request outstanding is INCONCLUSIVE,
 * not FAILED.
 *
 * <p>Correct only while the bench is the cluster's only client: anyone else's deposit would
 * count as money from nowhere.
 */
final class MoneyTally {

    enum Verdict { OK, INCONCLUSIVE, FAILED }

    private final long penalty;
    /** Net flow of every COMMITTED reply. */
    private final LongAdder certain = new LongAdder();
    /** The most and least an unanswered request can have added: up >= 0, down <= 0. */
    private final LongAdder unknownUp = new LongAdder();
    private final LongAdder unknownDown = new LongAdder();
    private final LongAdder unknownRequests = new LongAdder();
    private final LongAdder unknownTwoAccount = new LongAdder();

    MoneyTally(long penalty) {
        this.penalty = penalty;
    }

    /** Every request of the run, warmup included: money moves then too. {@code reply} null: none came. */
    void record(Operation op, ClientReply reply) {
        if (reply != null) {
            if (reply.outcome() == Outcome.COMMITTED) certain.add(flow(op, reply.penaltyApplied()));
            return;
        }
        unknownRequests.increment();
        switch (op) {
            case DepositChecking d -> unknownUp.add(d.v());
            case WriteCheck w -> unknownDown.add(-(w.v() + penalty));
            case TransactSavings t -> {
                if (t.v() > 0) unknownUp.add(t.v()); else unknownDown.add(t.v());
            }
            case SendPayment s -> unknownTwoAccount.increment();
            case Amalgamate a -> unknownTwoAccount.increment();
            case Balance b -> { }
        }
    }

    private long flow(Operation op, boolean penaltyApplied) {
        return switch (op) {
            case DepositChecking d -> d.v();
            case WriteCheck w -> -(w.v() + (penaltyApplied ? penalty : 0));
            case TransactSavings t -> t.v();
            case SendPayment s -> 0;
            case Amalgamate a -> 0;
            case Balance b -> 0;
        };
    }

    boolean anyUnknown() {
        return unknownRequests.sum() > 0;
    }

    /** Net money in or out by every COMMITTED reply. */
    long committedFlow() {
        return certain.sum();
    }

    /** The least the accounts can hold at the end: every unanswered withdrawal applied. */
    long expectedLow(long startTotal) {
        return startTotal + certain.sum() + unknownDown.sum();
    }

    /** The most: every unanswered deposit applied. Equal to the least when all were answered. */
    long expectedHigh(long startTotal) {
        return startTotal + certain.sum() + unknownUp.sum();
    }

    long unknownRequests() {
        return unknownRequests.sum();
    }

    long unknownTwoAccount() {
        return unknownTwoAccount.sum();
    }

    Verdict verdict(long startTotal, long endTotal) {
        if (endTotal >= expectedLow(startTotal) && endTotal <= expectedHigh(startTotal)) return Verdict.OK;
        return unknownTwoAccount.sum() > 0 ? Verdict.INCONCLUSIVE : Verdict.FAILED;
    }

    String report(long startTotal, long endTotal) {
        String range = anyUnknown()
                ? String.format(Locale.ROOT, " to %d, with %d request%s unanswered (%d two-account)",
                expectedHigh(startTotal), unknownRequests.sum(), unknownRequests.sum() == 1 ? "" : "s",
                unknownTwoAccount.sum())
                : "";
        String head = String.format(Locale.ROOT, "money (I1): start %d, committed flow %+d, expected %d%s, found %d",
                startTotal, certain.sum(), expectedLow(startTotal), range, endTotal);
        return head + switch (verdict(startTotal, endTotal)) {
            case OK -> "  -> OK, no acknowledged write lost";
            case INCONCLUSIVE -> "  -> INCONCLUSIVE: an unanswered two-account request may be half-applied";
            case FAILED -> "  -> FAILED: the accounts disagree with what the cluster acknowledged";
        };
    }
}
