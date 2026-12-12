package io.shardbank.storage;

import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.AccountState;
import io.shardbank.core.types.log.EntryStatus;
import io.shardbank.core.types.log.Phase;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * ROADMAP 5.4's "kill the process between them if you can contrive it" - contrived. A child
 * JVM opens the store, starts executing an overdrafting WRITE_CHECK, and at the moment every
 * one of its writes has been sent to SQLite but the COMMIT has not, calls Runtime.halt: no
 * shutdown hook, no finally, no rollback - what kill -9 does. Then this JVM opens the same
 * file, as a restarted node would.
 *
 * <p>It must find the WRITE_CHECK not applied at all - balance, fee, cursor, session, status -
 * and still committed, so that executing it now applies it exactly once. Half of it surviving
 * would be money created or destroyed (I1); all of it surviving with the cursor behind would
 * apply it twice.
 */
class KillMidExecuteTest {

    private static final int HALTED = 137;

    @TempDir
    Path dir;

    @Test
    @DisplayName("kill -9 after execute's writes reach SQLite, before its COMMIT: on restart nothing of it is there, and it then runs exactly once")
    void killBetweenTheWritesAndTheCommit() throws IOException, InterruptedException {
        try (StorageEngine storage = StorageFactory.open(ExecuteAtomicityTest.config(dir), new NodeId(1), new ClusterId(1))) {
            storage.seedIfEmpty(1, 10, 10, 10);
            ExecuteAtomicityTest.commit(storage, 1, ExecuteAtomicityTest.overdraft(4, 25));
        }

        Process child = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", System.getProperty("java.class.path"),
                KilledMidExecute.class.getName(), dir.toString())
                .redirectErrorStream(true)
                .start();
        String output = new String(child.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        boolean exited = child.waitFor(3, TimeUnit.MINUTES);
        if (!exited) child.destroyForcibly();

        assertThat(exited).as("the child ended: %s", output).isTrue();
        assertThat(child.exitValue()).as("halted, not finished: %s", output).isEqualTo(HALTED);
        List<String> sent = output.lines().filter(line -> line.startsWith("SENT ")).toList();
        assertThat(sent).as("the balance and the fee had reached SQLite: %s", output)
                .anyMatch(line -> line.startsWith("SENT SQL update account "))
                .anyMatch(line -> line.startsWith("SENT SQL update fee_ledger "))
                .anyMatch(line -> line.startsWith("SENT SQL update node_state "));
        assertThat(output).contains("HALT AT BEFORE COMMIT").doesNotContain("END COMMITTED");

        try (StorageEngine restarted = StorageFactory.open(ExecuteAtomicityTest.config(dir), new NodeId(1), new ClusterId(1))) {
            assertThat(restarted.account(4)).as("balance").contains(new AccountState(4, 10, 10));
            assertThat(restarted.feesCollected()).as("fee").isZero();
            assertThat(restarted.lastAppliedSeq()).as("cursor").isZero();
            assertThat(restarted.clientSession(7)).as("session").isEmpty();
            assertThat(restarted.logEntry(1, Phase.SINGLE).orElseThrow().status()).isEqualTo(EntryStatus.COMMITTED);

            assertThat(restarted.execute(1, Phase.SINGLE)).isTrue();
            assertThat(restarted.account(4)).as("applied once").contains(new AccountState(4, 10, 10 - 26));
            assertThat(restarted.feesCollected()).isEqualTo(1);
            assertThat(restarted.lastAppliedSeq()).isEqualTo(1);
        }
    }
}
