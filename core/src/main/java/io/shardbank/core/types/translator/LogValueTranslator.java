package io.shardbank.core.types.translator;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.AccountDelta;
import io.shardbank.core.op.Amalgamate;
import io.shardbank.core.op.Balance;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.Operation;
import io.shardbank.core.op.ResolvedTxn;
import io.shardbank.core.op.SendPayment;
import io.shardbank.core.op.TransactSavings;
import io.shardbank.core.op.TxnId;
import io.shardbank.core.op.TxnType;
import io.shardbank.core.op.WriteCheck;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.AcceptLogEntry;
import io.shardbank.core.types.log.Phase;
import com.google.protobuf.InvalidProtocolBufferException;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * The only place a core/ value becomes bytes and bytes become a core/ value.
 * Backed by the Operation and ResolvedTxn messages in shardbank/common.proto.
 *
 * The core types are imported plainly; every generated type is written out in
 * full. Most of them - Operation, ResolvedTxn, AccountDelta, TxnType, LogValue,
 * Ballot, Phase, ClientRef - share a simple name with the core type they map,
 * so in this one class the qualified name is what tells you which side of the
 * boundary you are standing on. That is also why the wire converters live here
 * and not in transport: MessageTranslator wildcard-imports io.shardbank.proto,
 * and calling into this class means it never has to name a core type at all.
 *
 * NULL IS LEGAL ON ONE SIDE ONLY, AND THE SCHEMA SAYS WHICH.
 * paxos_log.resolved is NOT NULL (architecture 7.3): every entry decided
 * something, including a no-op, whose ResolvedTxn is just empty. So the
 * resolved methods reject null on both ends.
 * paxos_log.op_payload IS nullable, because no-ops and the three migration
 * entry types were not sent by a client (the LogValue-by-row table in 7.3c).
 * So the operation methods pass null straight through: null in, null out.
 * That asymmetry is the contract - do not "tidy" it into requireNonNull on all
 * four, or accept() stops being able to log a gap-fill no-op at milestone 2.
 *
 * THE SWITCHES ARE EXHAUSTIVE ON PURPOSE. Operation's javadoc names "the
 * payload codec" as one of the places a seventh operation must fail to
 * compile, so neither direction has a default branch and neither maps enums by
 * name. Adding a record to the sealed interface breaks this file, which is the
 * intended outcome.
 *
 * ENCODING IS BYTE-STABLE. These messages hold no maps and no extensions, and
 * a message built here carries no unknown fields, so protobuf writes the
 * fields in tag order and two nodes encoding the same ResolvedTxn produce the
 * same bytes. Invariant I10 compares rolling digests of exactly these bytes
 * across replicas, and ResolvedTxn's own constructor sorting the deltas is the
 * other half of that guarantee.
 */
public class LogValueTranslator {

    // ---- Operation <-> paxos_log.op_payload --------------------------------

    /** @param op null for an entry no client sent; returns null for those. */
    public byte[] encodeOperation(Operation op) {
        if (op == null) {
            return null;
        }
        return toProto(op).toByteArray();
    }

    /** @param bytes null when op_payload was null; returns null for those. */
    public Operation decodeOperation(byte[] bytes) {
        if (bytes == null) {
            return null;
        }
        try {
            return fromProto(io.shardbank.proto.Operation.parseFrom(bytes));
        } catch (InvalidProtocolBufferException ex) {
            throw new LogCodecException("op_payload does not parse as an Operation", ex);
        }
    }

    // ---- ResolvedTxn <-> paxos_log.resolved --------------------------------

    public byte[] encodeResolved(ResolvedTxn resolved) {
        Objects.requireNonNull(resolved, "resolved: paxos_log.resolved is NOT NULL");
        return toProto(resolved).toByteArray();
    }

    public ResolvedTxn decodeResolved(byte[] bytes) {
        Objects.requireNonNull(bytes, "resolved bytes: a stored entry always has a decided value");
        try {
            return fromProto(io.shardbank.proto.ResolvedTxn.parseFrom(bytes));
        } catch (InvalidProtocolBufferException ex) {
            throw new LogCodecException("resolved does not parse as a ResolvedTxn", ex);
        }
    }

    // ---- LogValue <-> the wire ---------------------------------------------

    /**
     * The storage methods above split the triple across paxos_log's own
     * columns; on the wire it stays whole, as the LogValue message. Same three
     * values, same null rule: origin and client are unset for entries no client
     * sent, and a LogValue message field is absent rather than zero, so the
     * null survives the round trip.
     */
    public static io.shardbank.proto.LogValue toProto(LogValue value) {
        Objects.requireNonNull(value, "value");
        io.shardbank.proto.LogValue.Builder b = io.shardbank.proto.LogValue.newBuilder()
                .setResolved(toProto(value.resolved()));
        if (value.origin() != null) {
            b.setOrigin(toProto(value.origin()));
        }
        if (value.client() != null) {
            b.setClient(toProto(value.client()));
        }
        return b.build();
    }

    public static LogValue fromProto(io.shardbank.proto.LogValue p) {
        // Unset resolved is the one thing LogValue will not hold, and proto3
        // would hand us a default-instance ResolvedTxn instead of failing.
        if (!p.hasResolved()) {
            throw new LogCodecException("log value carries no resolved txn");
        }
        return new LogValue(
                fromProto(p.getResolved()),
                p.hasOrigin() ? fromProto(p.getOrigin()) : null,
                p.hasClient() ? fromProto(p.getClient()) : null);
    }

    // ---- AcceptLogEntry <-> the wire's LogEntry ----------------------------

    /** One reported slot, as PROMISE and NEW_VIEW carry it. */
    public static io.shardbank.proto.LogEntry toProto(AcceptLogEntry entry) {
        return io.shardbank.proto.LogEntry.newBuilder()
                .setSeq(entry.seq())
                .setPhase(toProto(entry.phase()))
                .setBallot(toProto(entry.ballot()))
                .setValue(toProto(entry.value()))
                .build();
    }

    public static AcceptLogEntry fromProto(io.shardbank.proto.LogEntry p) {
        // Same reasoning as the resolved check above: an unset message field decodes
        // to a default instance, and a default Ballot or LogValue is not a value
        // anyone accepted.
        if (!p.hasBallot()) {
            throw new LogCodecException("log entry at seq " + p.getSeq() + " carries no ballot");
        }
        if (!p.hasValue()) {
            throw new LogCodecException("log entry at seq " + p.getSeq() + " carries no value");
        }
        return new AcceptLogEntry(p.getSeq(), fromProto(p.getPhase()), fromProto(p.getBallot()),
                fromProto(p.getValue()));
    }

    // ---- Ballot ------------------------------------------------------------

    public static io.shardbank.proto.Ballot toProto(Ballot ballot) {
        return io.shardbank.proto.Ballot.newBuilder()
                .setRound(ballot.round())
                .setNodeId(ballot.node().value())
                .build();
    }

    /** NodeId rejects 0, so an unset ballot fails here rather than becoming n0. */
    public static Ballot fromProto(io.shardbank.proto.Ballot p) {
        return new Ballot(p.getRound(), new NodeId(p.getNodeId()));
    }

    // ---- Phase -------------------------------------------------------------

    public static io.shardbank.proto.Phase toProto(Phase phase) {
        return switch (phase) {
            case SINGLE  -> io.shardbank.proto.Phase.PHASE_SINGLE;
            case PREPARE -> io.shardbank.proto.Phase.PHASE_PREPARE;
            case COMMIT  -> io.shardbank.proto.Phase.PHASE_COMMIT;
            case ABORT   -> io.shardbank.proto.Phase.PHASE_ABORT;
        };
    }

    public static Phase fromProto(io.shardbank.proto.Phase p) {
        return switch (p) {
            case PHASE_SINGLE  -> Phase.SINGLE;
            case PHASE_PREPARE -> Phase.PREPARE;
            case PHASE_COMMIT  -> Phase.COMMIT;
            case PHASE_ABORT   -> Phase.ABORT;
            // Core Phase has no fifth value: UNSPECIFIED is proto3's zero and
            // so also what an unset field decodes to, and UNRECOGNIZED comes
            // from a newer .proto. Neither may become a silent SINGLE.
            case PHASE_UNSPECIFIED, UNRECOGNIZED ->
                    throw new LogCodecException("message carries no usable phase: " + p);
        };
    }

    // ---- ClientRef ---------------------------------------------------------
    // Public, with Operation below, because a client request carries both outside a
    // LogValue (ROADMAP 1.7), and ClientMessageTranslator must encode them as the log does.

    public static io.shardbank.proto.ClientRef toProto(ClientRef client) {
        return io.shardbank.proto.ClientRef.newBuilder()
                .setClientId(client.clientId())
                .setClientTs(client.timestamp())
                .build();
    }

    public static ClientRef fromProto(io.shardbank.proto.ClientRef p) {
        return new ClientRef(p.getClientId(), p.getClientTs());
    }

    // ---- Operation ---------------------------------------------------------

    public static io.shardbank.proto.Operation toProto(Operation op) {
        io.shardbank.proto.Operation.Builder b = io.shardbank.proto.Operation.newBuilder();
        switch (op) {
            case Balance o -> b.setBalance(
                    io.shardbank.proto.Balance.newBuilder()
                            .setAccount(o.n()));
            case DepositChecking o -> b.setDepositChecking(
                    io.shardbank.proto.DepositChecking.newBuilder()
                            .setAccount(o.n())
                            .setAmount(o.v()));
            case WriteCheck o -> b.setWriteCheck(
                    io.shardbank.proto.WriteCheck.newBuilder()
                            .setAccount(o.n())
                            .setAmount(o.v()));
            case TransactSavings o -> b.setTransactSavings(
                    io.shardbank.proto.TransactSavings.newBuilder()
                            .setAccount(o.n())
                            .setAmount(o.v()));
            case SendPayment o -> b.setSendPayment(
                    io.shardbank.proto.SendPayment.newBuilder()
                            .setSourceAccount(o.n1())
                            .setTargetAccount(o.n2())
                            .setAmount(o.v()));
            case Amalgamate o -> b.setAmalgamate(
                    io.shardbank.proto.Amalgamate.newBuilder()
                            .setSourceAccount(o.n1())
                            .setTargetAccount(o.n2()));
        }
        return b.build();
    }

    public static Operation fromProto(io.shardbank.proto.Operation p) {
        return switch (p.getOpCase()) {
            case BALANCE -> new Balance(
                    p.getBalance().getAccount());
            case DEPOSIT_CHECKING -> new DepositChecking(
                    p.getDepositChecking().getAccount(),
                    p.getDepositChecking().getAmount());
            case WRITE_CHECK -> new WriteCheck(
                    p.getWriteCheck().getAccount(),
                    p.getWriteCheck().getAmount());
            case TRANSACT_SAVINGS -> new TransactSavings(
                    p.getTransactSavings().getAccount(),
                    p.getTransactSavings().getAmount());
            case SEND_PAYMENT -> new SendPayment(
                    p.getSendPayment().getSourceAccount(),
                    p.getSendPayment().getTargetAccount(),
                    p.getSendPayment().getAmount());
            case AMALGAMATE -> new Amalgamate(
                    p.getAmalgamate().getSourceAccount(),
                    p.getAmalgamate().getTargetAccount());
            // An op_payload that parses but names no operation is corruption, or
            // a peer running a .proto we do not have. Both must be loud.
            case OP_NOT_SET -> throw new LogCodecException("op_payload names no operation");
        };
    }

    // ---- ResolvedTxn -------------------------------------------------------

    /**
     * The proto message also carries client_id and client_ts. They are left
     * unset deliberately: the client of an entry lives on LogValue and lands in
     * its own two paxos_log columns (7.3c), so writing it inside the blob as
     * well would store the same fact twice and let the two copies disagree.
     */
    private static io.shardbank.proto.ResolvedTxn toProto(ResolvedTxn r) {
        io.shardbank.proto.ResolvedTxn.Builder b = io.shardbank.proto.ResolvedTxn.newBuilder()
                .setTxnId(r.txnId().value())
                .setType(toProto(r.type()))
                .setFeeDelta(r.feeDelta());
        for (AccountDelta d : r.deltas()) {
            b.addDeltas(toProto(d));
        }
        return b.build();
    }

    private static ResolvedTxn fromProto(io.shardbank.proto.ResolvedTxn p) {
        List<AccountDelta> deltas = new ArrayList<>(p.getDeltasCount());
        for (io.shardbank.proto.AccountDelta d : p.getDeltasList()) {
            deltas.add(fromProto(d));
        }
        // TxnId and ResolvedTxn both validate in their constructors, and this is
        // the right place for that to bite: a packed id with a zero node field,
        // or a duplicated account id, means the stored blob is not something
        // this build wrote.
        return new ResolvedTxn(new TxnId(p.getTxnId()), fromProto(p.getType()), deltas, p.getFeeDelta());
    }

    // ---- AccountDelta ------------------------------------------------------
    // Public, with TxnType below, because TPC_PREPARE ships both outside a ResolvedTxn
    // (ARCHITECTURE 8) and the message codec must encode them exactly as the log does.

    public static io.shardbank.proto.AccountDelta toProto(AccountDelta d) {
        return io.shardbank.proto.AccountDelta.newBuilder()
                .setAccountId(d.accountId())
                .setDSavings(d.dSavings())
                .setDChecking(d.dChecking())
                .setAbsolute(d.absolute())
                .build();
    }

    public static AccountDelta fromProto(io.shardbank.proto.AccountDelta d) {
        return new AccountDelta(d.getAccountId(), d.getDSavings(), d.getDChecking(), d.getAbsolute());
    }

    // ---- TxnType -----------------------------------------------------------

    public static io.shardbank.proto.TxnType toProto(TxnType t) {
        return switch (t) {
            case BALANCE          -> io.shardbank.proto.TxnType.TXN_TYPE_BALANCE;
            case DEPOSIT_CHECKING -> io.shardbank.proto.TxnType.TXN_TYPE_DEPOSIT_CHECKING;
            case WRITE_CHECK      -> io.shardbank.proto.TxnType.TXN_TYPE_WRITE_CHECK;
            case TRANSACT_SAVINGS -> io.shardbank.proto.TxnType.TXN_TYPE_TRANSACT_SAVINGS;
            case SEND_PAYMENT     -> io.shardbank.proto.TxnType.TXN_TYPE_SEND_PAYMENT;
            case AMALGAMATE       -> io.shardbank.proto.TxnType.TXN_TYPE_AMALGAMATE;
            case NOOP             -> io.shardbank.proto.TxnType.TXN_TYPE_NOOP;
            case MIGRATE_IN       -> io.shardbank.proto.TxnType.TXN_TYPE_MIGRATE_IN;
            case MIGRATE_OUT      -> io.shardbank.proto.TxnType.TXN_TYPE_MIGRATE_OUT;
            case FREEZE           -> io.shardbank.proto.TxnType.TXN_TYPE_FREEZE;
        };
    }

    public static TxnType fromProto(io.shardbank.proto.TxnType t) {
        return switch (t) {
            case TXN_TYPE_BALANCE          -> TxnType.BALANCE;
            case TXN_TYPE_DEPOSIT_CHECKING -> TxnType.DEPOSIT_CHECKING;
            case TXN_TYPE_WRITE_CHECK      -> TxnType.WRITE_CHECK;
            case TXN_TYPE_TRANSACT_SAVINGS -> TxnType.TRANSACT_SAVINGS;
            case TXN_TYPE_SEND_PAYMENT     -> TxnType.SEND_PAYMENT;
            case TXN_TYPE_AMALGAMATE       -> TxnType.AMALGAMATE;
            case TXN_TYPE_NOOP             -> TxnType.NOOP;
            case TXN_TYPE_MIGRATE_IN       -> TxnType.MIGRATE_IN;
            case TXN_TYPE_MIGRATE_OUT      -> TxnType.MIGRATE_OUT;
            case TXN_TYPE_FREEZE           -> TxnType.FREEZE;
            // UNSPECIFIED is proto3's zero value, so it is also what an unset
            // field decodes to; UNRECOGNIZED is a value from a newer .proto.
            // Neither may become a silent BALANCE.
            case TXN_TYPE_UNSPECIFIED, UNRECOGNIZED ->
                    throw new LogCodecException("resolved carries no usable txn type: " + t);
        };
    }

    /**
     * Unchecked so the StorageEngine SPI stays free of protobuf, and so nothing
     * is tempted to catch it: bytes in paxos_log that do not decode are corrupt
     * durable state, and a node that meets them should fail to start (15.4)
     * rather than carry on with a value it guessed at.
     *
     * Nested only to keep this to one file. Promote it beside StorageException
     * once a second codec needs it.
     */
    public static final class LogCodecException extends RuntimeException {
        public LogCodecException(String message) {
            super(message);
        }

        public LogCodecException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
