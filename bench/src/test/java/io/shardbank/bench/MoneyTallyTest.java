package io.shardbank.bench;

import io.shardbank.core.op.Amalgamate;
import io.shardbank.core.op.Balance;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.SendPayment;
import io.shardbank.core.op.TransactSavings;
import io.shardbank.core.op.WriteCheck;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Outcome;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** I1 from outside the cluster: what the bench was told, against what the accounts hold. */
class MoneyTallyTest {

    private static final long PENALTY = 1;
    private static final long START = 1_000_000;

    @Test
    @DisplayName("committed deposits, checks and savings deposits are the only flows; moves and reads are 0")
    void committedFlow() {
        MoneyTally tally = new MoneyTally(PENALTY);
        tally.record(new DepositChecking(1, 50), committed(false));
        tally.record(new WriteCheck(2, 20), committed(false));
        tally.record(new TransactSavings(3, 7), committed(false));
        tally.record(new SendPayment(4, 5000, 30), committed(false));
        tally.record(new Amalgamate(6, 7000), committed(false));
        tally.record(new Balance(8), committed(false));
        assertThat(tally.verdict(START, START + 50 - 20 + 7)).isEqualTo(MoneyTally.Verdict.OK);
        assertThat(tally.verdict(START, START + 50 - 20 + 7 - 1)).isEqualTo(MoneyTally.Verdict.FAILED);
    }

    @Test
    @DisplayName("an overdrawn check takes the penalty too: the fee leaves the accounts for the ledger")
    void penaltyLeavesTheAccounts() {
        MoneyTally tally = new MoneyTally(PENALTY);
        tally.record(new WriteCheck(2, 20), committed(true));
        assertThat(tally.verdict(START, START - 21)).isEqualTo(MoneyTally.Verdict.OK);
        assertThat(tally.verdict(START, START - 20)).isEqualTo(MoneyTally.Verdict.FAILED);
    }

    @Test
    @DisplayName("an abort or a refusal moved nothing")
    void abortsMoveNothing() {
        MoneyTally tally = new MoneyTally(PENALTY);
        tally.record(new DepositChecking(1, 50), reply(Outcome.ABORTED_CONTENDED, false));
        tally.record(new TransactSavings(1, 50), reply(Outcome.INVALID_ARGUMENT, false));
        assertThat(tally.anyUnknown()).isFalse();
        assertThat(tally.verdict(START, START)).isEqualTo(MoneyTally.Verdict.OK);
    }

    @Test
    @DisplayName("an unanswered deposit may or may not have happened: either total is OK, more is not")
    void unansweredIsARange() {
        MoneyTally tally = new MoneyTally(PENALTY);
        tally.record(new DepositChecking(1, 50), null);
        tally.record(new WriteCheck(2, 20), null);
        assertThat(tally.anyUnknown()).isTrue();
        assertThat(tally.verdict(START, START)).isEqualTo(MoneyTally.Verdict.OK);
        assertThat(tally.verdict(START, START + 50)).isEqualTo(MoneyTally.Verdict.OK);
        assertThat(tally.verdict(START, START - 21)).isEqualTo(MoneyTally.Verdict.OK);
        assertThat(tally.verdict(START, START + 51)).isEqualTo(MoneyTally.Verdict.FAILED);
        assertThat(tally.verdict(START, START - 22)).isEqualTo(MoneyTally.Verdict.FAILED);
    }

    @Test
    @DisplayName("an unanswered transfer could be caught half-applied, so a miss is INCONCLUSIVE, not FAILED")
    void unansweredTransferIsInconclusive() {
        MoneyTally tally = new MoneyTally(PENALTY);
        tally.record(new SendPayment(4, 5000, 30), null);
        assertThat(tally.verdict(START, START)).isEqualTo(MoneyTally.Verdict.OK);
        assertThat(tally.verdict(START, START - 30)).isEqualTo(MoneyTally.Verdict.INCONCLUSIVE);
        assertThat(tally.report(START, START - 30)).contains("INCONCLUSIVE");
    }

    private static ClientReply committed(boolean penaltyApplied) {
        return reply(Outcome.COMMITTED, penaltyApplied);
    }

    private static ClientReply reply(Outcome outcome, boolean penaltyApplied) {
        return new ClientReply(new ClientRef(1, 1), outcome, null, null, penaltyApplied);
    }
}
