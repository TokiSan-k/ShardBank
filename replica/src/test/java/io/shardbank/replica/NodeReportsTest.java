package io.shardbank.replica;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.ResolvedTxn;
import io.shardbank.core.op.SendPayment;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.Phase;
import io.shardbank.storage.memory.MemoryStorage;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** ROADMAP 1.8: one node's share of PrintDB, PrintLog, PrintStatus and PrintBalance. */
class NodeReportsTest {

    private static final NodeId N1 = new NodeId(1);
    private static final ClusterId C1 = new ClusterId(1);
    private static final Ballot BALLOT = new Ballot(1, N1);

    private final MemoryStorage storage = new MemoryStorage(C1.value());

    NodeReportsTest() {
        storage.seedIfEmpty(1, 10, 10, 10);
        // seq 1: DEP(4, 5), executed.
        storage.accept(1, Phase.SINGLE, BALLOT, LogValue.clientTxn(
                new ResolvedTxn(TxnId.mint(BALLOT, 1), TxnType.DEPOSIT_CHECKING, List.of(AccountDelta.add(4, 0, 5)), 0),
                new DepositChecking(4, 5), new ClientRef(7, 1)));
        storage.markCommitted(1, Phase.SINGLE, BALLOT);
        storage.execute(1, Phase.SINGLE);
        // seq 2: a cross-shard SEND_PAYMENT's 'P', accepted only.
        storage.accept(2, Phase.PREPARE, BALLOT, LogValue.clientTxn(
                new ResolvedTxn(TxnId.mint(BALLOT, 2), TxnType.SEND_PAYMENT, List.of(AccountDelta.add(5, 0, -3)), 0),
                new SendPayment(5, 4001, 3), new ClientRef(7, 2)));
    }

    @Test
    @DisplayName("PrintDB lists only the accounts that moved from their seed, with both columns and the sum")
    void dbShowsModifiedAccounts() {
        String db = NodeReports.db(N1, C1, storage, 10, 10);

        assertThat(db).contains("fees=0").contains("modified=1/10");
        assertThat(db).containsPattern("\\s4\\s+10\\s+15\\s+25");
        assertThat(db).doesNotContainPattern("\\s5\\s+10\\s+10");
    }

    @Test
    @DisplayName("PrintStatus: one letter for a single-shard slot, phase-tagged rows for a cross-shard one, X for nothing")
    void statusLetters() {
        assertThat(NodeReports.status(storage, 1)).isEqualTo("E");
        assertThat(NodeReports.status(storage, 2)).isEqualTo("P:A");
        assertThat(NodeReports.status(storage, 3)).isEqualTo("X");
    }

    @Test
    @DisplayName("PrintLog shows each row's operation in the CSV spelling, and its deltas")
    void logRows() {
        String log = NodeReports.log(N1, C1, storage);

        assertThat(log).contains("rows=2");
        assertThat(log).contains("DEP(4, 5)").contains("4:C+5");
        assertThat(log).contains("SP(5, 4001, 3)").contains("5:C-3");
    }

    @Test
    @DisplayName("/check: sum, fees, in-doubt count and locks, and a digest that equal replicas share")
    void check() {
        String json = NodeReports.check(N1, C1, "leader", storage, 2);

        // 10 accounts at 20, plus seq 1's deposit of 5. Seq 2's 'P' is only accepted, so it
        // has not executed and nothing awaits its outcome yet.
        assertThat(json).startsWith("{\"node\":\"n1\",\"cluster\":\"c1\",\"role\":\"leader\",\"lastApplied\":1,")
                .contains("\"accounts\":10,\"sum\":205,\"fees\":0,")
                .contains("\"inDoubt\":0,\"locks\":2}");

        MemoryStorage twin = new MemoryStorage(C1.value());
        twin.seedIfEmpty(1, 10, 10, 10);
        assertThat(digestOf(NodeReports.check(N1, C1, "backup", twin, 0)))
                .as("one deposit apart").isNotEqualTo(digestOf(json));
        twin.accept(1, Phase.SINGLE, BALLOT, LogValue.clientTxn(
                new ResolvedTxn(TxnId.mint(BALLOT, 1), TxnType.DEPOSIT_CHECKING, List.of(AccountDelta.add(4, 0, 5)), 0),
                new DepositChecking(4, 5), new ClientRef(7, 1)));
        twin.markCommitted(1, Phase.SINGLE, BALLOT);
        twin.execute(1, Phase.SINGLE);
        assertThat(digestOf(NodeReports.check(N1, C1, "backup", twin, 0)))
                .as("the same balances, whatever the role or the log").isEqualTo(digestOf(json));

        storage.markCommitted(2, Phase.PREPARE, BALLOT);
        storage.execute(2, Phase.PREPARE);
        assertThat(NodeReports.check(N1, C1, "leader", storage, 1))
                .as("an executed 'P' with no outcome is in doubt").contains("\"inDoubt\":1,");
    }

    private static String digestOf(String json) {
        return json.replaceAll(".*\"digest\":\"([0-9a-f]+)\".*", "$1");
    }

    @Test
    @DisplayName("PrintBalance shows S, C and the sum, and '-' for an account this node does not hold")
    void balance() {
        assertThat(NodeReports.balance(storage, 4)).isEqualTo("S=10 C=15 (25)");
        assertThat(NodeReports.balance(storage, 4001)).isEqualTo("-");
    }
}
