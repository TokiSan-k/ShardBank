package io.shardbank.storage;

import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.Phase;

import java.nio.file.Path;

/**
 * KillMidExecuteTest's child process: opens the store in args[0], executes seq 1, and halts
 * the JVM at the moment the execute's writes have all been sent and its COMMIT has not.
 * Prints each write as "SENT ..." first, so the parent can see they really had left.
 */
final class KilledMidExecute {

    private KilledMidExecute() {}

    public static void main(String[] args) {
        SqlRecorder recorder = new SqlRecorder();
        StorageEngine storage = StorageFactory.openSqlite(ExecuteAtomicityTest.config(Path.of(args[0])),
                new NodeId(1), new ClusterId(1), h -> { h.setInterceptor(recorder); h.setStatementInspector(recorder); });
        recorder.clear();
        recorder.atBeforeCommit(() -> {
            recorder.writes().forEach(sql -> System.out.println("SENT " + sql));
            System.out.println("HALT AT BEFORE COMMIT");
            System.out.flush();
            Runtime.getRuntime().halt(137);
        });
        storage.execute(1, Phase.SINGLE);
        // Only reached if the halt did not happen - the parent fails on this.
        System.out.println("END COMMITTED");
    }
}
