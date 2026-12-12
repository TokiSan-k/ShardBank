package io.shardbank.core.types.translator;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.Operation;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.AccountState;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Consistency;
import io.shardbank.core.types.message.ConsistencyLevel;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.core.types.message.WrongShard;

import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * Client requests and replies to and from shardbank/client.proto (ROADMAP 1.7).
 *
 * <p>In core/ beside {@link LogValueTranslator} because three modules speak this format:
 * transport (a follower forwarding a request to its leader), replica (the ClientService
 * every node serves) and the client library. As in LogValueTranslator, every generated
 * type is written out in full, so the qualified name says which side of the boundary
 * a value is on.
 *
 * <p>Decoding refuses anything a core record would refuse, and anything proto3 would
 * otherwise turn into a plausible default. An unset outcome must not read as COMMITTED,
 * and an unset ballot must not read as a ballot. Every failure is an
 * IllegalArgumentException, which the ClientService turns into gRPC INVALID_ARGUMENT.
 */
public final class ClientMessageTranslator {

    private ClientMessageTranslator() {}

    // ---- request -------------------------------------------------------------

    /** A write, or a LINEARIZABLE read. Leaves map_epoch unset: only the client library knows the epoch it routed with. */
    public static io.shardbank.proto.ClientRequest toProto(ClientRef client, Operation op) {
        return toProto(client, op, Consistency.LINEARIZABLE);
    }

    public static io.shardbank.proto.ClientRequest toProto(ClientRef client, Operation op, Consistency consistency) {
        return io.shardbank.proto.ClientRequest.newBuilder()
                .setClient(LogValueTranslator.toProto(client))
                .setOp(LogValueTranslator.toProto(op))
                .setLevel(toProto(consistency.level()))
                .setSessionSeq(consistency.sessionSeq())
                .build();
    }

    /**
     * ROADMAP 6.3, 6.4. An unset level is LINEARIZABLE - what every request meant before levels
     * existed - while a level from a newer .proto is refused rather than guessed at. A negative
     * session seq, or one on a level that would ignore it, is refused too (Consistency).
     */
    public static Consistency consistencyOf(io.shardbank.proto.ClientRequest p) {
        ConsistencyLevel level = switch (p.getLevel()) {
            case CONSISTENCY_LEVEL_UNSPECIFIED, CONSISTENCY_LEVEL_LINEARIZABLE -> ConsistencyLevel.LINEARIZABLE;
            case CONSISTENCY_LEVEL_SESSION -> ConsistencyLevel.SESSION;
            case CONSISTENCY_LEVEL_EVENTUAL -> ConsistencyLevel.EVENTUAL;
            case UNRECOGNIZED -> throw new IllegalArgumentException("request asks for an unknown consistency level");
        };
        return new Consistency(level, p.getSessionSeq());
    }

    public static ClientRef clientOf(io.shardbank.proto.ClientRequest p) {
        if (!p.hasClient()) {
            throw new IllegalArgumentException("request names no client");
        }
        return LogValueTranslator.fromProto(p.getClient());
    }

    public static Operation operationOf(io.shardbank.proto.ClientRequest p) {
        if (!p.hasOp()) {
            throw new IllegalArgumentException("request carries no operation");
        }
        try {
            return LogValueTranslator.fromProto(p.getOp());
        } catch (LogValueTranslator.LogCodecException e) {
            // OP_NOT_SET. From a client this is a bad request, not corrupt durable state.
            throw new IllegalArgumentException(e.getMessage(), e);
        }
    }

    // ---- reply ---------------------------------------------------------------

    public static io.shardbank.proto.ClientReply toProto(ClientReply reply) {
        io.shardbank.proto.ClientReply.Builder b = io.shardbank.proto.ClientReply.newBuilder()
                .setClient(LogValueTranslator.toProto(reply.client()))
                .setOutcome(toProto(reply.outcome()))
                .setPenaltyApplied(reply.penaltyApplied());
        // Null together, on a follower's read that knows no leader (ClientReply).
        if (reply.leaderHint() != null) {
            b.setBallot(LogValueTranslator.toProto(reply.ballot()))
                    .setLeaderHint(reply.leaderHint().value());
        }
        reply.seen().forEach((cluster, seq) -> b.putSeen(cluster.value(), seq));
        if (reply.balance() != null) {
            AccountState row = reply.balance();
            b.setBalance(io.shardbank.proto.AccountBalance.newBuilder()
                    .setAccount(row.accountId())
                    .setSavings(row.savings())
                    .setChecking(row.checking()));
        }
        if (reply.wrongShard() != null) {
            io.shardbank.proto.WrongShard.Builder ws = io.shardbank.proto.WrongShard.newBuilder()
                    .setMapEpoch(reply.wrongShard().mapEpoch());
            reply.wrongShard().owners().forEach((account, cluster) -> ws.putOwners(account, cluster.value()));
            b.setWrongShard(ws);
        }
        return b.build();
    }

    public static ClientReply fromProto(io.shardbank.proto.ClientReply p) {
        if (!p.hasClient()) {
            throw new IllegalArgumentException("reply names no client");
        }
        // Both or neither (ClientReply). leader_hint 0 is proto3's "unset", never a node.
        if (p.hasBallot() != (p.getLeaderHint() != 0)) {
            throw new IllegalArgumentException("reply names a leader without its ballot, or a ballot without its leader");
        }
        Ballot ballot = p.hasBallot() ? LogValueTranslator.fromProto(p.getBallot()) : null;
        NodeId leaderHint = p.hasBallot() ? new NodeId(p.getLeaderHint()) : null;
        SortedMap<ClusterId, Long> seen = new TreeMap<>();
        for (Map.Entry<Integer, Long> e : p.getSeenMap().entrySet()) {
            seen.put(new ClusterId(e.getKey()), e.getValue());
        }
        AccountState balance = null;
        if (p.hasBalance()) {
            balance = new AccountState(p.getBalance().getAccount(),
                    p.getBalance().getSavings(), p.getBalance().getChecking());
        }
        WrongShard wrongShard = null;
        if (p.hasWrongShard()) {
            SortedMap<Integer, ClusterId> owners = new TreeMap<>();
            for (Map.Entry<Integer, Integer> e : p.getWrongShard().getOwnersMap().entrySet()) {
                owners.put(e.getKey(), new ClusterId(e.getValue()));
            }
            wrongShard = new WrongShard(p.getWrongShard().getMapEpoch(), owners);
        }
        // ClusterId and ClientReply validate: a WRONG_SHARD without owners is refused, and so are
        // owners on any other outcome, and a negative seen.
        return new ClientReply(LogValueTranslator.fromProto(p.getClient()), fromProto(p.getOutcome()),
                ballot, leaderHint, p.getPenaltyApplied(), balance, wrongShard, seen);
    }

    // ---- ConsistencyLevel ----------------------------------------------------

    private static io.shardbank.proto.ConsistencyLevel toProto(ConsistencyLevel level) {
        return switch (level) {
            case LINEARIZABLE -> io.shardbank.proto.ConsistencyLevel.CONSISTENCY_LEVEL_LINEARIZABLE;
            case SESSION      -> io.shardbank.proto.ConsistencyLevel.CONSISTENCY_LEVEL_SESSION;
            case EVENTUAL     -> io.shardbank.proto.ConsistencyLevel.CONSISTENCY_LEVEL_EVENTUAL;
        };
    }

    // ---- Outcome -------------------------------------------------------------

    private static io.shardbank.proto.Outcome toProto(Outcome outcome) {
        return switch (outcome) {
            case COMMITTED                  -> io.shardbank.proto.Outcome.OUTCOME_COMMITTED;
            case ABORTED_CONTENDED          -> io.shardbank.proto.Outcome.OUTCOME_ABORTED_CONTENDED;
            case ABORTED_INSUFFICIENT_FUNDS -> io.shardbank.proto.Outcome.OUTCOME_ABORTED_INSUFFICIENT_FUNDS;
            case WRONG_SHARD                -> io.shardbank.proto.Outcome.OUTCOME_WRONG_SHARD;
            case INVALID_ARGUMENT           -> io.shardbank.proto.Outcome.OUTCOME_INVALID_ARGUMENT;
        };
    }

    private static Outcome fromProto(io.shardbank.proto.Outcome p) {
        return switch (p) {
            case OUTCOME_COMMITTED                  -> Outcome.COMMITTED;
            case OUTCOME_ABORTED_CONTENDED          -> Outcome.ABORTED_CONTENDED;
            case OUTCOME_ABORTED_INSUFFICIENT_FUNDS -> Outcome.ABORTED_INSUFFICIENT_FUNDS;
            case OUTCOME_WRONG_SHARD                -> Outcome.WRONG_SHARD;
            case OUTCOME_INVALID_ARGUMENT           -> Outcome.INVALID_ARGUMENT;
            case OUTCOME_UNSPECIFIED, UNRECOGNIZED ->
                    throw new IllegalArgumentException("reply carries no usable outcome: " + p);
        };
    }
}
