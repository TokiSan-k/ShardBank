package io.shardbank.transport;

import io.shardbank.core.op.TxnId;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.message.AbortReason;
import io.shardbank.core.types.message.Payload;
import io.shardbank.core.types.message.TxnOutcome;
import io.shardbank.core.types.translator.ClientMessageTranslator;
import io.shardbank.core.types.translator.LogValueTranslator;
import io.shardbank.proto.*;

import java.util.function.LongSupplier;

public final class MessageTranslator {
    private Header header;

    private final LongSupplier shardEpoch;

    private long cachedEpoch = -1;

    private Header header() {
        long epoch = shardEpoch.getAsLong();
        if (epoch != cachedEpoch) {                 // rebuilds only when the map changes
            header = header.toBuilder()
                    .setShardEpoch(epoch)
                    .build();
            cachedEpoch = epoch;
        }
        return header;
    }

    public MessageTranslator(NodeId self, ClusterId selfCluster, LongSupplier shardEpoch){
        this.shardEpoch = shardEpoch;
        header = Header.newBuilder()
                .setSenderNodeId(self.value())
                .setSenderClusterId(selfCluster.value())
                .setShardEpoch(shardEpoch.getAsLong())
                .build();
    }

    public NodeMessageEnvelope encode(Payload msg) {
        var envelope = NodeMessageEnvelope.newBuilder().setHeader(header());
        switch (msg) {
            case Payload.Ping p -> envelope.setPing(
                    Ping.newBuilder()
                            .setNonce(p.nonce())
                            .setSentAtNanos(p.sentAtNanos()));
            case Payload.Pong p -> envelope.setPong(
                    Pong.newBuilder()
                            .setNonce(p.nonce())
                            .setSentAtNanos(p.sentAtNanos()));
            case Payload.Accept acpt -> envelope.setAccept(
                    Accept.newBuilder()
                            .setBallot(LogValueTranslator.toProto(acpt.ballot()))
                            .setSeq(acpt.seq())
                            .setPhase(LogValueTranslator.toProto(acpt.phase()))
                            .setValue(LogValueTranslator.toProto(acpt.value())));
            case Payload.Accepted acptd -> envelope.setAccepted(
                    Accepted.newBuilder()
                            .setBallot(LogValueTranslator.toProto(acptd.ballot()))
                            .setSeq(acptd.seq())
                            .setPhase(LogValueTranslator.toProto(acptd.phase())));
            case Payload.Commit cmt -> envelope.setCommit(
                    Commit.newBuilder()
                            .setBallot(LogValueTranslator.toProto(cmt.ballot()))
                            .setSeq(cmt.seq())
                            .setPhase(LogValueTranslator.toProto(cmt.phase())));
            case Payload.Prepare prep -> envelope.setPrepare(
                    Prepare.newBuilder()
                            .setBallot(LogValueTranslator.toProto(prep.ballot()))
                            .setFromSeq(prep.fromSeq()));
            case Payload.Promise prom -> {
                Promise.Builder b = Promise.newBuilder()
                        .setBallot(LogValueTranslator.toProto(prom.ballot()));
                prom.acceptLog().forEach(e -> b.addAcceptedLogs(LogValueTranslator.toProto(e)));
                envelope.setPromise(b);
            }
            case Payload.NewView nv -> {
                NewView.Builder b = NewView.newBuilder()
                        .setBallot(LogValueTranslator.toProto(nv.ballot()));
                nv.entries().forEach(e -> b.addAcceptedLogs(LogValueTranslator.toProto(e)));
                envelope.setNewView(b);
            }
            case Payload.Heartbeat hb -> envelope.setHeartbeat(
                    Heartbeat.newBuilder()
                            .setBallot(LogValueTranslator.toProto(hb.ballot()))
                            .setCommitSeqIndex(hb.commitIndex())
                            .setSentAtNanos(hb.sentAtNanos()));
            case Payload.HeartbeatAck hback-> envelope.setHeartbeatAck(
                    HeartbeatAck.newBuilder()
                            .setBallot(LogValueTranslator.toProto(hback.ballot()))
                            .setEchoedSentAtNanos(hback.echoedSentAtNanos()));
            case Payload.CatchUpReq req -> envelope.setCatchUpReq(
                    CatchUpReq.newBuilder()
                            .setFromSeq(req.fromSeq())
                            .setToSeq(req.toSeq()));
            case Payload.CatchUpResp resp -> {
                CatchUpResp.Builder b = CatchUpResp.newBuilder();
                resp.entries().forEach(e -> b.addAcceptedLogs(LogValueTranslator.toProto(e)));
                envelope.setCatchUpResp(b);
            }
            case Payload.TpcPrepare prep -> {
                TPCPrepare.Builder b = TPCPrepare.newBuilder()
                        .setTxnId(prep.txnId().value())
                        .setOpType(LogValueTranslator.toProto(prep.opType()))
                        .setCoordinatorCluster(prep.coordinatorCluster().value());
                prep.deltas().forEach(d -> b.addDeltas(LogValueTranslator.toProto(d)));
                envelope.setTpcPrepare(b);
            }
            case Payload.TpcPrepared p -> envelope.setTpcPrepared(
                    TPCPrepared.newBuilder().setTxnId(p.txnId().value()));
            case Payload.TpcAbortVote v -> envelope.setTpcAbortVote(
                    TPCAbortVote.newBuilder()
                            .setTxnId(v.txnId().value())
                            .setReason(toProto(v.reason())));
            case Payload.TpcCommit c -> envelope.setTpcCommit(
                    TPCCommit.newBuilder().setTxnId(c.txnId().value()));
            case Payload.TpcAbort a -> envelope.setTpcAbort(
                    TPCAbort.newBuilder().setTxnId(a.txnId().value()));
            case Payload.TpcAck ack -> envelope.setTpcAck(
                    TPCAck.newBuilder()
                            .setTxnId(ack.txnId().value())
                            .setOutcome(toProto(ack.outcome()))
                            .setSeq(ack.seq()));
            case Payload.TpcStatusReq req -> envelope.setTpcStatusReq(
                    TPCStatusReq.newBuilder().setTxnId(req.txnId().value()));
            case Payload.TpcStatusResp resp -> envelope.setTpcStatusResp(
                    TPCStatusResp.newBuilder()
                            .setTxnId(resp.txnId().value())
                            .setOutcome(toProto(resp.outcome())));
            case Payload.ForwardedRequest f -> envelope.setClientRequest(
                    ClientMessageTranslator.toProto(f.client(), f.op()));
            case Payload.RelayedReply r -> envelope.setClientReply(
                    ClientMessageTranslator.toProto(r.reply()));
        }
        return envelope.build();
    }

    public Payload decode(NodeMessageEnvelope env) {
        Payload.MetaHeader header = new Payload.MetaHeader(env.getHeader().getSenderNodeId(), env.getHeader().getSenderClusterId(), env.getHeader().getShardEpoch());
        return switch (env.getPayloadCase()) {
            case PING -> new Payload.Ping(header, env.getPing().getNonce(),
                    env.getPing().getSentAtNanos());
            case PONG -> new Payload.Pong(header, env.getPong().getNonce(),
                    env.getPong().getSentAtNanos());
            case ACCEPT -> new Payload.Accept(header,
                    LogValueTranslator.fromProto(env.getAccept().getBallot()),
                    env.getAccept().getSeq(),
                    LogValueTranslator.fromProto(env.getAccept().getPhase()),
                    LogValueTranslator.fromProto(env.getAccept().getValue()));
            case ACCEPTED -> new Payload.Accepted(header,
                    LogValueTranslator.fromProto(env.getAccepted().getBallot()),
                    env.getAccepted().getSeq(),
                    LogValueTranslator.fromProto(env.getAccepted().getPhase()));
            case COMMIT -> new Payload.Commit(header,
                    LogValueTranslator.fromProto(env.getCommit().getBallot()),
                    env.getCommit().getSeq(),
                    LogValueTranslator.fromProto(env.getCommit().getPhase()));
            // An unset from_seq (0) comes from a sender that predates ROADMAP 2.8: whole log.
            case PREPARE -> new Payload.Prepare(header,
                    LogValueTranslator.fromProto(env.getPrepare().getBallot()),
                    Math.max(Payload.Prepare.WHOLE_LOG, env.getPrepare().getFromSeq()));
            case PROMISE -> new Payload.Promise(header,
                    LogValueTranslator.fromProto(env.getPromise().getBallot()),
                    env.getPromise().getAcceptedLogsList().stream().map(LogValueTranslator::fromProto).toList());
            case NEW_VIEW -> new Payload.NewView(header,
                    LogValueTranslator.fromProto(env.getNewView().getBallot()),
                    env.getNewView().getAcceptedLogsList().stream().map(LogValueTranslator::fromProto).toList());
            case HEARTBEAT -> new Payload.Heartbeat(header,
                    LogValueTranslator.fromProto(env.getHeartbeat().getBallot()),
                    env.getHeartbeat().getCommitSeqIndex(),
                    env.getHeartbeat().getSentAtNanos());
            case HEARTBEAT_ACK -> new Payload.HeartbeatAck(header,
                    LogValueTranslator.fromProto(env.getHeartbeatAck().getBallot()),
                    env.getHeartbeatAck().getEchoedSentAtNanos());
            case CATCH_UP_REQ -> new Payload.CatchUpReq(header,
                    env.getCatchUpReq().getFromSeq(),
                    env.getCatchUpReq().getToSeq());
            case CATCH_UP_RESP -> new Payload.CatchUpResp(header,
                    env.getCatchUpResp().getAcceptedLogsList().stream().map(LogValueTranslator::fromProto).toList());
            case TPC_PREPARE -> new Payload.TpcPrepare(header,
                    new TxnId(env.getTpcPrepare().getTxnId()),
                    LogValueTranslator.fromProto(env.getTpcPrepare().getOpType()),
                    env.getTpcPrepare().getDeltasList().stream().map(LogValueTranslator::fromProto).toList(),
                    new ClusterId(env.getTpcPrepare().getCoordinatorCluster()));
            case TPC_PREPARED -> new Payload.TpcPrepared(header, new TxnId(env.getTpcPrepared().getTxnId()));
            case TPC_ABORT_VOTE -> new Payload.TpcAbortVote(header,
                    new TxnId(env.getTpcAbortVote().getTxnId()),
                    fromProto(env.getTpcAbortVote().getReason()));
            case TPC_COMMIT -> new Payload.TpcCommit(header, new TxnId(env.getTpcCommit().getTxnId()));
            case TPC_ABORT -> new Payload.TpcAbort(header, new TxnId(env.getTpcAbort().getTxnId()));
            case TPC_ACK -> new Payload.TpcAck(header,
                    new TxnId(env.getTpcAck().getTxnId()),
                    ackOutcome(env.getTpcAck().getOutcome()),
                    env.getTpcAck().getSeq());
            case TPC_STATUS_REQ -> new Payload.TpcStatusReq(header, new TxnId(env.getTpcStatusReq().getTxnId()));
            case TPC_STATUS_RESP -> new Payload.TpcStatusResp(header,
                    new TxnId(env.getTpcStatusResp().getTxnId()),
                    statusOutcome(env.getTpcStatusResp().getOutcome()));
            case CLIENT_REQUEST -> new Payload.ForwardedRequest(header,
                    ClientMessageTranslator.clientOf(env.getClientRequest()),
                    ClientMessageTranslator.operationOf(env.getClientRequest()));
            case CLIENT_REPLY -> new Payload.RelayedReply(header,
                    ClientMessageTranslator.fromProto(env.getClientReply()));
            case PAYLOAD_NOT_SET -> throw new IllegalArgumentException("empty envelope");
            default -> throw new IllegalArgumentException(
                    "unhandled payload " + env.getPayloadCase() + " from " + env.getHeader().getSenderNodeId());
        };
    }

    // ---- 2PC enums ------------------------------------------------------------
    // UNSPECIFIED is what an unset field decodes to and UNRECOGNIZED is a value from a newer
    // .proto. Neither may become a silent LOCK_CONFLICT or COMMITTED - an ACK that reads
    // COMMITTED by accident would let a coordinator forget a transaction that aborted.

    private static io.shardbank.proto.AbortReason toProto(AbortReason reason) {
        return switch (reason) {
            case LOCK_CONFLICT -> io.shardbank.proto.AbortReason.ABORT_REASON_LOCK_CONFLICT;
            case NOT_OWNER     -> io.shardbank.proto.AbortReason.ABORT_REASON_NOT_OWNER;
            case NO_QUORUM     -> io.shardbank.proto.AbortReason.ABORT_REASON_NO_QUORUM;
            case INVALID_DELTA -> io.shardbank.proto.AbortReason.ABORT_REASON_INVALID_DELTA;
        };
    }

    private static AbortReason fromProto(io.shardbank.proto.AbortReason reason) {
        return switch (reason) {
            case ABORT_REASON_LOCK_CONFLICT -> AbortReason.LOCK_CONFLICT;
            case ABORT_REASON_NOT_OWNER     -> AbortReason.NOT_OWNER;
            case ABORT_REASON_NO_QUORUM     -> AbortReason.NO_QUORUM;
            case ABORT_REASON_INVALID_DELTA -> AbortReason.INVALID_DELTA;
            case ABORT_REASON_UNSPECIFIED, UNRECOGNIZED ->
                    throw new IllegalArgumentException("abort vote carries no usable reason: " + reason);
        };
    }

    private static io.shardbank.proto.TxnOutcome toProto(TxnOutcome outcome) {
        return switch (outcome) {
            case COMMITTED -> io.shardbank.proto.TxnOutcome.TXN_OUTCOME_COMMITTED;
            case ABORTED   -> io.shardbank.proto.TxnOutcome.TXN_OUTCOME_ABORTED;
            case UNKNOWN   -> io.shardbank.proto.TxnOutcome.TXN_OUTCOME_UNKNOWN;
        };
    }

    /** An ACK says how the txn ended. UNKNOWN is legal only in TPC_STATUS_RESP (ROADMAP 4.8). */
    private static TxnOutcome ackOutcome(io.shardbank.proto.TxnOutcome outcome) {
        TxnOutcome decoded = statusOutcome(outcome);
        if (decoded == TxnOutcome.UNKNOWN) {
            throw new IllegalArgumentException("ack carries no usable outcome: " + outcome);
        }
        return decoded;
    }

    private static TxnOutcome statusOutcome(io.shardbank.proto.TxnOutcome outcome) {
        return switch (outcome) {
            case TXN_OUTCOME_COMMITTED -> TxnOutcome.COMMITTED;
            case TXN_OUTCOME_ABORTED   -> TxnOutcome.ABORTED;
            case TXN_OUTCOME_UNKNOWN   -> TxnOutcome.UNKNOWN;
            case TXN_OUTCOME_UNSPECIFIED, UNRECOGNIZED ->
                    throw new IllegalArgumentException("message carries no usable outcome: " + outcome);
        };
    }
}