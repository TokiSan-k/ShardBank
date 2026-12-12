package io.shardbank.consensus;

import io.shardbank.core.op.LogValue;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.log.LogEntry;
import io.shardbank.core.types.log.Phase;

import java.util.List;

/**
 * How PaxosCore tells the layer above it that something happened which that
 * layer owns state for - at M1, the lock table in txn/; from M4, the two 2PC
 * halves as well.
 *
 * Defined here, not in txn/, because txn/ depends on consensus/ and never the
 * other way round (ARCHITECTURE 5). PaxosCore calls this without knowing who is
 * listening or what they do with it.
 */
public interface ExecutionListener {

    /** Does nothing. What PaxosCore holds until someone registers. */
    ExecutionListener NONE = new ExecutionListener() {
        @Override public List<Action> onExecuted(long seq, Phase phase, LogValue value) { return List.of(); }
        @Override public void onSteppedDown() {}
        @Override public List<Action> onBecameLeader(List<LogEntry> pending) { return List.of(); }
    };

    /**
     * An entry was applied to this node's state. Called once per entry: 'N' and 'P' rows in
     * seq order, and each 'C' or 'A' after its 'P' (PaxosCore.drainExecute). What it returns
     * goes out with the actions of the event that caused the execution - a 2PC vote, the
     * proposal of an outcome, a reply - because the layer above has no other way to send.
     */
    List<Action> onExecuted(long seq, Phase phase, LogValue value);

    /** This node stopped proposing. Anything it was holding for its own proposals is void. */
    void onSteppedDown();

    /**
     * This node now leads, and has just proposed its NEW_VIEW again (ROADMAP 2.4).
     * {@code pending} is every row of that view still to execute here, in (seq, phase)
     * order, with its status in this node's log:
     * <ul>
     *   <li>every row above last_applied_seq - the old leader's proposals in flight, which
     *       the layer above must treat exactly as if it had proposed them itself;</li>
     *   <li>and every seq still awaiting its outcome (ROADMAP 4.8): the executed 'P', and the
     *       'C' or 'A' beside it if the view holds one. These are the in-doubt transactions
     *       whose 2PC state died with the old leader's memory.</li>
     * </ul>
     * What it returns goes out with the NEW_VIEW - a recovered transaction's outcome
     * proposal, a re-sent vote.
     */
    List<Action> onBecameLeader(List<LogEntry> pending);
}
