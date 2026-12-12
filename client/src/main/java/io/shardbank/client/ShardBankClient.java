package io.shardbank.client;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.config.Config;
import io.shardbank.core.op.Balance;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.Operation;
import io.shardbank.core.time.Clock;
import io.shardbank.core.time.SystemClock;
import io.shardbank.core.topology.NodeAddress;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.Consistency;
import io.shardbank.core.types.message.ConsistencyLevel;
import io.shardbank.core.types.message.Outcome;
import io.shardbank.core.types.translator.ClientMessageTranslator;
import io.shardbank.proto.ClientRequest;
import io.shardbank.proto.ClientServiceGrpc;
import io.shardbank.shard.Route;
import io.shardbank.shard.Router;
import io.shardbank.shard.ShardMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * The client library (ARCHITECTURE 19, ROADMAP 1.7): one client id, one request at a time.
 *
 * <p>What it does for each {@link #submit}:
 * <ol>
 *   <li><b>Route.</b> The cluster that owns the operation's deciding account, by the same
 *       shard map the nodes load. The node there re-checks; a WRONG_SHARD reply updates
 *       this client's map and the request goes again, to the cluster it names.</li>
 *   <li><b>Send to the believed leader</b> of that cluster - learned from every reply's
 *       leader hint - or, knowing none, its first node. A follower forwards it on.</li>
 *   <li><b>Retry with the same timestamp.</b> If a round stays silent for attemptTimeoutMs,
 *       or every call of it fails, the request goes to every node of the cluster. The
 *       ClientRef never changes between attempts, so however many copies arrive, the
 *       leader's exactly-once check (9.7) runs it once, and answers the others from the
 *       reply cache. The first reply from any call is the answer.</li>
 * </ol>
 *
 * <p><b>Consistency levels</b> (ARCHITECTURE 12.3, ROADMAP 6.3, 6.4). A BALANCE can ask for
 * less than LINEARIZABLE, and is then sent to this client's home replica in the cluster - not
 * the leader - which answers it itself:
 * <ul>
 *   <li>EVENTUAL: at once, from whatever that replica has executed.</li>
 *   <li>SESSION: once that replica has executed as far as this client's session token for the
 *       cluster - the highest seq any reply has shown it there. Every reply says what it has
 *       seen ({@link ClientReply#seen}); a write's says where it executed, so the token always
 *       covers this client's own writes (read-your-writes), and a read's says how far its
 *       replica had got, so no later read goes back before it (monotonic reads).</li>
 * </ul>
 * The home replica is fixed per client, so one client's reads keep landing where its last one
 * did, and many clients spread over every replica. Writes ignore the level.
 *
 * <p>One request in flight per client, enforced by {@code synchronized}: a node keeps one
 * session per client id, and two concurrent requests from one id can execute out of
 * timestamp order. For concurrency, use several clients with different ids.
 */
public final class ShardBankClient implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ShardBankClient.class);

    private final int clientId;
    private final Topology topology;
    private final ClientOptions options;
    private final Clock clock;
    private final SplittableRandom jitter = new SplittableRandom();
    private final Map<NodeId, ManagedChannel> channels = new ConcurrentHashMap<>();

    // Guarded by this, like submit().
    private ShardMap map;
    private final Map<ClusterId, NodeId> leaders = new HashMap<>();
    /** The ballot each believed leader was learned at, so an older hint cannot replace a newer one. */
    private final Map<ClusterId, Ballot> leaderBallots = new HashMap<>();
    private long lastTimestamp;
    /** ROADMAP 6.3: per cluster, the highest seq any reply has shown this client. */
    private final Map<ClusterId, Long> sessionTokens = new HashMap<>();
    /**
     * Clusters this client wrote to without learning the seq - a cross-shard commit answered from
     * the reply cache, which only knows the coordinator's side. The token there may not cover
     * that write, so the next SESSION read there goes to the leader, LINEARIZABLE, and its reply
     * puts the token right.
     */
    private final Set<ClusterId> tokenUnknown = new HashSet<>();
    private NodeId lastAnsweredBy;

    /** One answer to one call: every call ends in exactly one of these. */
    private sealed interface Answer {
        NodeId node();

        record Replied(NodeId node, ClientReply reply) implements Answer { }

        record Failed(NodeId node, Throwable cause) implements Answer { }
    }

    public ShardBankClient(Config config, int clientId) {
        this(config, clientId, ClientOptions.from(config.timeoutConfig()), new SystemClock());
    }

    public ShardBankClient(Config config, int clientId, ClientOptions options, Clock clock) {
        if (clientId < 1) throw new IllegalArgumentException("clientId must be at least 1: " + clientId);
        this.clientId = clientId;
        this.topology = Topology.create(config);
        this.map = ShardMap.create(config, topology);
        this.options = Objects.requireNonNull(options, "options");
        this.clock = Objects.requireNonNull(clock, "clock");
        connectToEveryNode();
    }

    /**
     * Opens a channel to every node and asks each to connect, without waiting for any.
     *
     * <p>A JVM's first gRPC channel loads and starts Netty, which was measured at 3 to 20 s
     * on a busy Windows machine. Paid inside the first submit(), that came out of the first
     * request's deadline, and a cold driver's first requests came back NO REPLY from a
     * healthy cluster. Here it is paid once, before any request's clock starts.
     */
    private void connectToEveryNode() {
        for (ClusterId cluster : topology.clusters()) {
            for (NodeId node : topology.nodesIn(cluster)) {
                channel(node).getState(true);
            }
        }
    }

    /**
     * Sends {@code op} and waits for its answer. Every reply is returned, aborts and refusals
     * included - only WRONG_SHARD is handled here, by re-routing.
     *
     * @throws RequestFailedException if no reply came within the deadline, or a node refused
     *         the request as malformed. The request may still execute later.
     */
    public synchronized ClientReply submit(Operation op) {
        return submit(op, ConsistencyLevel.LINEARIZABLE);
    }

    /**
     * As {@link #submit(Operation)}, with a BALANCE asking for {@code level} (ARCHITECTURE 12.3).
     * A write is linearizable whatever this says.
     */
    public synchronized ClientReply submit(Operation op, ConsistencyLevel level) {
        Objects.requireNonNull(op, "op");
        Objects.requireNonNull(level, "level");
        ClientRef ref = new ClientRef(clientId, nextTimestamp());
        long deadline = clock.deadlineAfterMillis(options.requestDeadlineMs());
        BlockingQueue<Answer> answers = new LinkedBlockingQueue<>();
        List<ClientCallStreamObserver<?>> calls = new ArrayList<>();
        try {
            return await(ref, op, level, deadline, answers, calls);
        } finally {
            // Whatever is still open duplicates an answered request, or one given up on.
            calls.forEach(call -> call.cancel("request finished", null));
        }
    }

    private ClientReply await(ClientRef ref, Operation op, ConsistencyLevel level, long deadline,
                              BlockingQueue<Answer> answers, List<ClientCallStreamObserver<?>> calls) {
        ClusterId cluster = targetOf(op);
        Consistency consistency = consistencyFor(op, level, cluster);
        ClientRequest request = request(ref, op, consistency);
        int open = send(List.of(firstTarget(cluster, consistency)), request, deadline, answers, calls);
        int reroutes = 0;
        long backoff = options.backoffMinMs();
        Throwable lastError = null;
        while (true) {
            long wait = Math.min(options.attemptTimeoutMs(), remainingMillis(deadline));
            // At the deadline, still take an answer that has already arrived: sending can
            // itself be slow (a cold JVM's first call loads gRPC), and a reply sitting in
            // the queue is not a reason to report failure.
            Answer answer = wait > 0 ? poll(answers, wait, ref, op) : answers.poll();
            if (answer == null && remainingMillis(deadline) <= 0) {
                throw new RequestFailedException(ref, op,
                        "no reply within " + options.requestDeadlineMs() + " ms", lastError);
            }
            if (answer == null) {
                // A silent round: a dead leader, or a follower forwarding to one. Ask everyone.
                log.debug("{} {}: no answer in {} ms, asking all of {}", ref, op, wait, cluster);
                open += send(topology.nodesIn(cluster), request, deadline, answers, calls);
                continue;
            }
            open--;
            switch (answer) {
                case Answer.Replied r -> {
                    learnLeader(r.reply());
                    learnSeen(r.reply());
                    if (r.reply().outcome() != Outcome.WRONG_SHARD) {
                        noteTokenCoverage(op, consistency, cluster, r.reply());
                        lastAnsweredBy = r.node();
                        return r.reply();
                    }
                    // Only the cluster asked last can send this client somewhere new; a late
                    // copy from one it already left says nothing that was not acted on.
                    if (!topology.clusterOf(r.node()).equals(cluster)) continue;
                    if (++reroutes > options.maxReroutes()) {
                        throw new RequestFailedException(ref, op, "still WRONG_SHARD after "
                                + options.maxReroutes() + " re-routes: " + r.reply().wrongShard(), null);
                    }
                    map = map.withOwners(r.reply().wrongShard().owners());
                    cluster = targetOf(op);
                    // The token is per cluster, so a re-routed SESSION read carries the new one's.
                    consistency = consistencyFor(op, level, cluster);
                    request = request(ref, op, consistency);
                    log.debug("{} {}: WRONG_SHARD, re-routing to {}", ref, op, cluster);
                    open += send(List.of(firstTarget(cluster, consistency)), request, deadline, answers, calls);
                }
                case Answer.Failed f -> {
                    lastError = f.cause();
                    if (!retryable(f.cause())) {
                        throw new RequestFailedException(ref, op, f.node() + " refused it", f.cause());
                    }
                    forgetLeader(f.node());
                    if (open == 0) {
                        // Every call so far has failed - typically mid-election, when nobody
                        // knows a leader. Pause, then ask everyone.
                        pause(Math.min(backoff + jitter.nextLong(backoff + 1), remainingMillis(deadline)), ref, op);
                        backoff = Math.min(backoff * 2, options.backoffMaxMs());
                        open += send(topology.nodesIn(cluster), request, deadline, answers, calls);
                    }
                }
            }
        }
    }

    /** Starts one call per target; each ends with exactly one Answer on {@code answers}. */
    private int send(List<NodeId> targets, ClientRequest request, long deadline,
                     BlockingQueue<Answer> answers, List<ClientCallStreamObserver<?>> calls) {
        long remaining = Math.max(1, remainingMillis(deadline));
        for (NodeId node : targets) {
            ClientServiceGrpc.newStub(channel(node))
                    .withDeadlineAfter(remaining, TimeUnit.MILLISECONDS)
                    .submit(request, new ClientResponseObserver<ClientRequest, io.shardbank.proto.ClientReply>() {
                        @Override public void beforeStart(ClientCallStreamObserver<ClientRequest> call) {
                            calls.add(call);    // on this thread, inside submit(), before it returns
                        }

                        @Override public void onNext(io.shardbank.proto.ClientReply reply) {
                            try {
                                answers.add(new Answer.Replied(node, ClientMessageTranslator.fromProto(reply)));
                            } catch (IllegalArgumentException malformed) {
                                answers.add(new Answer.Failed(node, malformed));
                            }
                        }

                        @Override public void onError(Throwable t) {
                            answers.add(new Answer.Failed(node, t));
                        }

                        @Override public void onCompleted() { }
                    });
        }
        return targets.size();
    }

    /**
     * Only a request the node could not even read is final. Everything else - no leader,
     * a node failed or down, a deadline - another node or a later attempt can fix.
     */
    private static boolean retryable(Throwable t) {
        return switch (Status.fromThrowable(t).getCode()) {
            case INVALID_ARGUMENT, UNIMPLEMENTED -> false;
            default -> true;
        };
    }

    private ClusterId targetOf(Operation op) {
        try {
            return Router.route(map, op).target();
        } catch (IllegalArgumentException noSuchAccount) {
            // No cluster owns it, so any leader can answer INVALID_ARGUMENT - and one must:
            // the CSV harness sends bad requests on purpose.
            return topology.clusters().stream().min(Comparator.naturalOrder()).orElseThrow();
        }
    }

    private ClientRequest request(ClientRef ref, Operation op, Consistency consistency) {
        return ClientMessageTranslator.toProto(ref, op, consistency).toBuilder()
                .setMapEpoch(map.epoch())
                .build();
    }

    /**
     * What the request asks for. Only a BALANCE carries a level - a write is linearizable
     * whatever the caller asked - and only a SESSION read carries a token: this client's for
     * the cluster it is going to, or LINEARIZABLE instead where this client cannot vouch for
     * its token (tokenUnknown).
     */
    private Consistency consistencyFor(Operation op, ConsistencyLevel level, ClusterId cluster) {
        if (!(op instanceof Balance)) {
            return Consistency.LINEARIZABLE;
        }
        return switch (level) {
            case LINEARIZABLE -> Consistency.LINEARIZABLE;
            case EVENTUAL -> Consistency.EVENTUAL;
            case SESSION -> tokenUnknown.contains(cluster)
                    ? Consistency.LINEARIZABLE
                    : Consistency.session(sessionTokens.getOrDefault(cluster, 0L));
        };
    }

    /**
     * The believed leader for anything LINEARIZABLE. A weaker read goes to this client's home
     * replica instead - the same one every time, so its last read is already there, and a
     * different one for the next client id, so reads spread over the cluster (12.3).
     */
    private NodeId firstTarget(ClusterId cluster, Consistency consistency) {
        List<NodeId> replicas = topology.nodesIn(cluster);
        if (consistency.level() != ConsistencyLevel.LINEARIZABLE) {
            return replicas.get(Math.floorMod(clientId, replicas.size()));
        }
        NodeId leader = leaders.get(cluster);
        return leader != null ? leader : replicas.getFirst();
    }

    /** ROADMAP 6.3: the session token only ever moves forward. */
    private void learnSeen(ClientReply reply) {
        reply.seen().forEach((cluster, seq) -> sessionTokens.merge(cluster, seq, Math::max));
    }

    /**
     * Keeps tokenUnknown honest. A COMMITTED write that does not say where it executed in some
     * cluster it wrote to leaves this client's token there short of its own write; a
     * LINEARIZABLE read's reply - the leader's state, holding every answered write - covers
     * them all again. Weaker reads say nothing either way: their replica may lag.
     */
    private void noteTokenCoverage(Operation op, Consistency consistency, ClusterId cluster, ClientReply reply) {
        if (reply.outcome() != Outcome.COMMITTED) {
            return;
        }
        if (op instanceof Balance) {
            if (consistency.level() == ConsistencyLevel.LINEARIZABLE && reply.seen().containsKey(cluster)) {
                tokenUnknown.remove(cluster);
            }
            return;
        }
        List<ClusterId> wrote = Router.route(map, op) instanceof Route.CrossShard cross
                ? List.of(cross.coordinator(), cross.participant())
                : List.of(cluster);
        for (ClusterId c : wrote) {
            if (!reply.seen().containsKey(c)) {
                tokenUnknown.add(c);
            }
        }
    }

    /**
     * Every reply names its cluster's leader and ballot; a newer ballot wins (ARCHITECTURE 19).
     * Except a follower's answer to a weak read in the middle of an election, which names none.
     */
    private void learnLeader(ClientReply reply) {
        if (reply.leaderHint() == null) {
            return;
        }
        ClusterId cluster = topology.clusterOf(reply.leaderHint());
        Ballot known = leaderBallots.get(cluster);
        if (known == null || reply.ballot().isAtleast(known)) {
            leaders.put(cluster, reply.leaderHint());
            leaderBallots.put(cluster, reply.ballot());
        }
    }

    /** A call to the believed leader failed: start from scratch next time. Its ballot stays. */
    private void forgetLeader(NodeId node) {
        ClusterId cluster = topology.clusterOf(node);
        if (node.equals(leaders.get(cluster))) {
            leaders.remove(cluster);
        }
    }

    /**
     * Strictly increasing, starting from the wall clock in microseconds rather than from 1.
     * A node remembers the last timestamp it executed for each client id, so a driver
     * restarted against a running cluster must not come back below it: its new requests
     * would all look like duplicates of old ones (9.7). A counter that outruns the clock
     * (over 1000 requests in a millisecond) keeps counting, so it stays strictly increasing.
     */
    private long nextTimestamp() {
        lastTimestamp = Math.max(lastTimestamp + 1, clock.wallMillis() * 1_000L);
        return lastTimestamp;
    }

    private long remainingMillis(long deadlineNanos) {
        return TimeUnit.NANOSECONDS.toMillis(clock.remainingNanos(deadlineNanos));
    }

    private static Answer poll(BlockingQueue<Answer> answers, long millis, ClientRef ref, Operation op) {
        try {
            return answers.poll(millis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RequestFailedException(ref, op, "interrupted", e);
        }
    }

    private static void pause(long millis, ClientRef ref, Operation op) {
        if (millis <= 0) return;
        try {
            TimeUnit.MILLISECONDS.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RequestFailedException(ref, op, "interrupted", e);
        }
    }

    private ManagedChannel channel(NodeId node) {
        return channels.computeIfAbsent(node, id -> {
            NodeAddress addr = topology.addressOf(id);
            return ManagedChannelBuilder.forAddress(addr.host(), addr.port()).usePlaintext().build();
        });
    }

    // ---- what the driver may want to show ------------------------------------------

    public int clientId() {
        return clientId;
    }

    public Topology topology() {
        return topology;
    }

    /** The map as this client now believes it: the config's, plus every WRONG_SHARD correction. */
    public synchronized ShardMap shardMap() {
        return map;
    }

    public synchronized Optional<NodeId> believedLeader(ClusterId cluster) {
        return Optional.ofNullable(leaders.get(cluster));
    }

    /** ROADMAP 6.3: the highest seq of {@code cluster} any reply has shown this client; 0 before any. */
    public synchronized long sessionToken(ClusterId cluster) {
        return sessionTokens.getOrDefault(cluster, 0L);
    }

    /** The node whose reply the last submit() returned - a follower, for a SESSION or EVENTUAL read. */
    public synchronized Optional<NodeId> lastAnsweredBy() {
        return Optional.ofNullable(lastAnsweredBy);
    }

    @Override
    public void close() {
        channels.values().forEach(ManagedChannel::shutdownNow);
        channels.clear();
    }
}
