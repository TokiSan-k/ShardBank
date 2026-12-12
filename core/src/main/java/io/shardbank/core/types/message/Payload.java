package io.shardbank.core.types.message;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.Operation;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.log.AcceptLogEntry;
import io.shardbank.core.types.log.Phase;

import java.util.List;
import java.util.Objects;

public sealed interface Payload {
    record MetaHeader(int senderNodeId, int senderClusterId, long shardEpoch) {}

    MetaHeader header();
    record Ping(MetaHeader header, long nonce, long sentAtNanos) implements Payload{}
    record Pong(MetaHeader header, long nonce, long sentAtNanos) implements Payload {}
    record Accept(MetaHeader header, Ballot ballot, long seq, Phase phase, LogValue value) implements Payload{}
    record Accepted(MetaHeader header, Ballot ballot, long seq, Phase phase) implements Payload{}
    record Commit(MetaHeader header, Ballot ballot, long seq, Phase phase) implements Payload{}

    /**
     * Paxos phase 1a (ARCHITECTURE 9.3): a candidate asks for promises on ballot, and for
     * what each voter accepted from fromSeq up (ROADMAP 2.8). Below fromSeq the candidate is
     * finished - every seq has executed its 'N', or its 'P' and that 'P''s outcome - so it
     * already knows every value chosen there, and nothing a voter holds could change one.
     */
    record Prepare(MetaHeader header, Ballot ballot, long fromSeq) implements Payload {
        /** The first seq of every log: a candidate that has executed nothing asks for it all. */
        public static final long WHOLE_LOG = 1;

        public Prepare {
            Objects.requireNonNull(ballot, "ballot");
            if (fromSeq < WHOLE_LOG) {
                throw new IllegalArgumentException("fromSeq starts at " + WHOLE_LOG + ", not " + fromSeq);
            }
        }
    }

    /**
     * Paxos phase 1b (9.3): "I will accept nothing below ballot, and this is everything
     * I have accepted from the PREPARE's fromSeq up" (ROADMAP 2.8). No lastCheckpointSeq:
     * there are no checkpoints until 9.7.
     */
    record Promise(MetaHeader header, Ballot ballot, List<AcceptLogEntry> acceptLog) implements Payload {
        public Promise {
            Objects.requireNonNull(ballot, "ballot");
            acceptLog = List.copyOf(acceptLog);
        }
    }

    /**
     * The new leader's merged log (9.4): one message standing in for an ACCEPT per slot.
     * Every entry carries the NEW_VIEW's own ballot - it is being proposed again under it.
     */
    record NewView(MetaHeader header, Ballot ballot, List<AcceptLogEntry> entries) implements Payload {
        public NewView {
            Objects.requireNonNull(ballot, "ballot");
            entries = List.copyOf(entries);
        }
    }

    /**
     * The leader's "still here" (2.1). commitIndex is the leader's lastAppliedSeq: every
     * slot at or below it is decided, so a follower below it knows it has a hole to
     * catch up on (2.5). The lease fields join at M6 (ARCHITECTURE 8, 12.2).
     */
    record Heartbeat(MetaHeader header, Ballot ballot, long commitIndex, long sentAtNanos) implements Payload {}

    record HeartbeatAck(MetaHeader header, Ballot ballot, long echoedSentAtNanos) implements Payload {}

    /** 2.5: "send me the decided slots in [fromSeq, toSeq]" (ARCHITECTURE 9.5). */
    record CatchUpReq(MetaHeader header, long fromSeq, long toSeq) implements Payload {}

    /**
     * 2.5: decided slots only - COMMITTED or EXECUTED at the sender - so the receiver may
     * install them as committed without any vote of its own.
     */
    record CatchUpResp(MetaHeader header, List<AcceptLogEntry> entries) implements Payload {
        public CatchUpResp {
            entries = List.copyOf(entries);
        }
    }

    // ---- two-phase commit: leader to leader, ACROSS clusters (ARCHITECTURE 8, 11.1) ----
    // Never handed to PaxosCore, which drops anything from outside its own cluster. These
    // records only refuse nulls: a malformed TPC_PREPARE is a NO vote (INVALID_DELTA), not
    // an exception in the codec.

    /**
     * Coordinator -> participant: "lock your accounts and apply these". Carries deltas, not
     * the Operation: they were resolved against N1 on the coordinator, and the participant
     * cannot see N1 to recompute them (ARCHITECTURE 8, WHY TPC_PREPARE CARRIES DELTAS).
     */
    record TpcPrepare(MetaHeader header, TxnId txnId, TxnType opType, List<AccountDelta> deltas,
                      ClusterId coordinatorCluster) implements Payload {
        public TpcPrepare {
            Objects.requireNonNull(txnId, "txnId");
            Objects.requireNonNull(opType, "opType");
            Objects.requireNonNull(coordinatorCluster, "coordinatorCluster");
            deltas = List.copyOf(deltas);
        }
    }

    /** Participant -> coordinator: YES. Its 'P' has executed, so from now on it may not decide alone. */
    record TpcPrepared(MetaHeader header, TxnId txnId) implements Payload {
        public TpcPrepared {
            Objects.requireNonNull(txnId, "txnId");
        }
    }

    /** Participant -> coordinator: NO. Nothing was locked or written, so nothing needs undoing. */
    record TpcAbortVote(MetaHeader header, TxnId txnId, AbortReason reason) implements Payload {
        public TpcAbortVote {
            Objects.requireNonNull(txnId, "txnId");
            Objects.requireNonNull(reason, "reason");
        }
    }

    /** Coordinator -> participant: this cluster's 'C' row is decided. */
    record TpcCommit(MetaHeader header, TxnId txnId) implements Payload {
        public TpcCommit {
            Objects.requireNonNull(txnId, "txnId");
        }
    }

    /** Coordinator -> participant: this cluster's 'A' row is decided. */
    record TpcAbort(MetaHeader header, TxnId txnId) implements Payload {
        public TpcAbort {
            Objects.requireNonNull(txnId, "txnId");
        }
    }

    /**
     * Participant -> coordinator: its own 'C' or 'A' row has executed, so the coordinator may forget the txn.
     *
     * <p>{@code seq} (ROADMAP 6.3) is a seq of the participant's log at or past that outcome row: the
     * row's own seq, or the participant's lastAppliedSeq when it answers from its log. The coordinator
     * puts it in the client's COMMITTED, so the client's session token covers N2's half as well as N1's
     * - the only way it can, since the client never hears from the participant. 0 means not known.
     */
    record TpcAck(MetaHeader header, TxnId txnId, TxnOutcome outcome, long seq) implements Payload {
        public TpcAck {
            Objects.requireNonNull(txnId, "txnId");
            Objects.requireNonNull(outcome, "outcome");
            if (seq < 0) throw new IllegalArgumentException("negative seq " + seq);
        }

        /** An ACK that does not say how far the participant has executed. */
        public TpcAck(MetaHeader header, TxnId txnId, TxnOutcome outcome) {
            this(header, txnId, outcome, 0);
        }
    }

    /**
     * Participant -> every node of the coordinator cluster: "how did this end?" (ROADMAP 4.8).
     * Sent by a participant holding a 'P' it may not decide alone - in doubt after a leader
     * change, or prepared too long. Only the coordinator cluster's leader answers.
     */
    record TpcStatusReq(MetaHeader header, TxnId txnId) implements Payload {
        public TpcStatusReq {
            Objects.requireNonNull(txnId, "txnId");
        }
    }

    /** Coordinator -> participant: COMMITTED, ABORTED, or UNKNOWN - not decided yet, ask again. */
    record TpcStatusResp(MetaHeader header, TxnId txnId, TxnOutcome outcome) implements Payload {
        public TpcStatusResp {
            Objects.requireNonNull(txnId, "txnId");
            Objects.requireNonNull(outcome, "outcome");
        }
    }

    // ---- client traffic between nodes of one cluster (ROADMAP 1.7) ----
    // Node consumes both before anything reaches the core: which node holds a client's
    // call open is a connection fact, and the core never knows connections (ReplyToClient).

    /**
     * Follower -> its leader: a request a client sent to the follower. The sender is
     * where the reply goes back to, because that is where the client's call is waiting.
     *
     * <p>Carries no consistency level: a follower answers every SESSION and EVENTUAL read
     * itself (ROADMAP 6.3, 6.4), so what it forwards is a write or a LINEARIZABLE read.
     */
    record ForwardedRequest(MetaHeader header, ClientRef client, Operation op) implements Payload {
        public ForwardedRequest {
            Objects.requireNonNull(client, "client");
            Objects.requireNonNull(op, "op");
        }
    }

    /** Leader -> the follower that forwarded: the answer for a client whose call that follower holds. */
    record RelayedReply(MetaHeader header, ClientReply reply) implements Payload {
        public RelayedReply {
            Objects.requireNonNull(reply, "reply");
        }
    }
}
