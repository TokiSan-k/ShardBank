package io.shardbank.txn;

import io.shardbank.consensus.PaxosCore;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.Event;
import io.shardbank.core.types.message.Payload;

import java.util.List;
import java.util.Objects;

/**
 * The one entry point for everything a node reacts to. Looks at the kind of
 * event and hands it to whoever owns it - nothing else. Client requests go to
 * TxnCore, Paxos messages and timers go straight to PaxosCore - except the
 * two 2PC timers: TPC_TICK is the coordinator's, TPC_STATUS the participant's.
 *
 * The TPC_* messages go by direction (ROADMAP 4.1): what a coordinator sends goes
 * to this node's participant, and what a participant sends goes to its coordinator.
 * Whether this node is part of that transaction at all is theirs to decide.
 *
 * Pure, and in txn/ rather than replica/, so that Node and the simulator both
 * call this one switch instead of each keeping their own copy.
 */
public class ReplicaCore {

    private final PaxosCore paxos;
    private final TxnCore txn;
    private final TwoPcCoordinator coordinator;
    private final TwoPcParticipant participant;

    public ReplicaCore(PaxosCore paxos, TxnCore txn) {
        this.paxos = Objects.requireNonNull(paxos, "paxos");
        this.txn = Objects.requireNonNull(txn, "txn");
        this.coordinator = txn.coordinator();
        this.participant = txn.participant();
    }

    /** The first actions of a node's life: arming its timers. Call once, before any step(). */
    public List<Action> start() {
        return paxos.start();
    }

    public List<Action> step(Event event) {
        return switch (event) {
            case Event.ClientRequest cr -> txn.onClientRequest(cr.client(), cr.op(), cr.consistency());
            case Event.TimerFired t -> switch (t.timer().kind()) {
                case TPC_TICK -> coordinator.onTick(t.timer());
                case TPC_STATUS -> participant.onTick(t.timer());
                case HEARTBEAT, SUSPICION, PREPARE_QUIET -> paxos.onTimer(t.timer());
            };
            case Event.MessageRecieved m -> switch (m.msg()) {
                case Payload.Accept a    -> paxos.onMessageRecieved(m.from(), a);
                case Payload.Accepted a  -> paxos.onMessageRecieved(m.from(), a);
                case Payload.Commit c    -> paxos.onMessageRecieved(m.from(), c);
                case Payload.Prepare p   -> paxos.onMessageRecieved(m.from(), p);
                case Payload.Promise p   -> paxos.onMessageRecieved(m.from(), p);
                case Payload.NewView nv  -> paxos.onMessageRecieved(m.from(), nv);
                case Payload.Heartbeat h -> paxos.onMessageRecieved(m.from(), h);
                case Payload.HeartbeatAck hback -> paxos.onMessageRecieved(m.from(), hback);
                case Payload.CatchUpReq r  -> paxos.onMessageRecieved(m.from(), r);
                case Payload.CatchUpResp r -> paxos.onMessageRecieved(m.from(), r);
                // coordinator -> participant
                case Payload.TpcPrepare p   -> participant.onPrepare(m.from(), p);
                case Payload.TpcCommit c    -> participant.onCommit(m.from(), c);
                case Payload.TpcAbort a     -> participant.onAbort(m.from(), a);
                case Payload.TpcStatusResp s -> participant.onStatus(m.from(), s);
                // participant -> coordinator
                case Payload.TpcPrepared p  -> coordinator.onPrepared(m.from(), p);
                case Payload.TpcAbortVote v -> coordinator.onAbortVote(m.from(), v);
                case Payload.TpcAck a       -> coordinator.onAck(m.from(), a);
                case Payload.TpcStatusReq s -> coordinator.onStatusRequest(m.from(), s);

                case Payload.Ping p     -> List.of();
                case Payload.Pong p     -> List.of();

                case Payload.ForwardedRequest f -> List.of();
                case Payload.RelayedReply r     -> List.of();
            };
        };
    }

    public boolean isLeader() {
        return paxos.isLeader();
    }

    public boolean isCandidate() {
        return paxos.isCandidate();
    }

    /** Entries in this node's lock table: zero on every node once the system is quiet. */
    public int lockCount() {
        return txn.heldLocks().size();
    }
}
