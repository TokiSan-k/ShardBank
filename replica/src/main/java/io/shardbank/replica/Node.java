package io.shardbank.replica;

import io.shardbank.txn.ReplicaCore;
import io.shardbank.core.config.Config;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.Operation;
import io.shardbank.core.time.Clock;
import io.shardbank.core.time.Scheduler;
import io.shardbank.core.topology.NodeAddress;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.Action;
import io.shardbank.core.types.Event;
import io.shardbank.core.types.TimerId;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.message.Consistency;
import io.shardbank.core.types.message.Payload;
import io.shardbank.storage.StorageEngine;
import io.shardbank.transport.Transport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/**
 * The node process (ROADMAP task 0.6). Owns the sockets, the threads and the wiring;
 * ARCHITECTURE section 5 makes {@code replica/} the only module allowed to.
 *
 * <p>The shape to hold on to: no foreign thread touches node state. A gRPC handler hands the
 * message to {@link NodeLoop}; an HTTP handler asks the loop for a {@link NodeStatus} and
 * waits. At M1 the loop is where {@code ReplicaCore.step()} runs and where its returned actions
 * are executed. Establishing that boundary now is the cheap version of a decision that costs
 * a rewrite later (ARCHITECTURE section 6).
 */
public class Node {

    private static final Logger log = LoggerFactory.getLogger(Node.class);

    /**
     * How long an admin request waits for the loop before reporting it unresponsive. Long
     * enough that a GC pause is not a false alarm, short enough that a health check is not
     * the thing that hangs.
     */
    static final long STATUS_TIMEOUT_MILLIS = 1_000L;

    /** How often waiters that will never be answered are swept out of {@link ClientGateway}. */
    static final long CLIENT_SWEEP_MILLIS = 1_000L;

    /** /check reads every account this node holds - 3000 rows at 3x3 - so it gets longer than a status. */
    static final long CHECK_TIMEOUT_MILLIS = 5_000L;

    private final NodeId me;
    private final ClusterId myCluster;
    private final Config config;
    private final Topology topology;
    private final StorageEngine storageEngine;
    /** Every byte this node sends or receives on the data plane goes through Fail/Recover's switch. */
    private final DisconnectableTransport transport;
    private final Clock clock;
    private final ReplicaCore replicaCore;
    /** ROADMAP 5.2: off unless the process was started with --crashpoints. */
    private final CrashPoints crashPoints;

    private final NodeLoop loop;
    /** The pending timer of each kind the core has armed. Loop-confined, like all node state. */
    private final Map<TimerId.Kind, Scheduler.Cancellable> timers = new EnumMap<>(TimerId.Kind.class);
    private final PingService pings;
    private final ClientGateway clients;
    private final AdminServer admin;
    private final long startedAtNanos;

    /**
     * Last status built on the loop. Read from HTTP threads only as the fallback when a
     * fresh one times out, which is why it is volatile and why nothing else here is.
     */
    private volatile NodeStatus lastStatus;

    private volatile boolean serving;

    /**
     * Whether replicaCore.start() has run. Loop-confined, like the core itself. Until it has,
     * nothing reaches the core: PaxosCore.start() must come before any other event, and the
     * transport opens before the loop gets to it (start()).
     */
    private boolean coreStarted;

    public Node(NodeId me, Config config, Topology topology, StorageEngine storageEngine,
                Transport transport, Clock clock, ReplicaCore replicaCore) {
        this(me, config, topology, storageEngine, transport, clock, replicaCore,
                PingService.DEFAULT_INTERVAL_MILLIS, CrashPoints.disabled());
    }

    /** ReplicaMain's: crash points on or off. */
    public Node(NodeId me, Config config, Topology topology, StorageEngine storageEngine,
                Transport transport, Clock clock, ReplicaCore replicaCore, CrashPoints crashPoints) {
        this(me, config, topology, storageEngine, transport, clock, replicaCore,
                PingService.DEFAULT_INTERVAL_MILLIS, crashPoints);
    }

    public Node(NodeId me, Config config, Topology topology, StorageEngine storageEngine,
                Transport transport, Clock clock, ReplicaCore replicaCore, long pingIntervalMillis) {
        this(me, config, topology, storageEngine, transport, clock, replicaCore,
                pingIntervalMillis, CrashPoints.disabled());
    }

    public Node(NodeId me, Config config, Topology topology, StorageEngine storageEngine,
                Transport transport, Clock clock, ReplicaCore replicaCore, long pingIntervalMillis,
                CrashPoints crashPoints) {
        this.crashPoints = Objects.requireNonNull(crashPoints, "crashPoints");
        this.me = Objects.requireNonNull(me, "me");
        this.config = Objects.requireNonNull(config, "config");
        this.topology = Objects.requireNonNull(topology, "topology");
        this.storageEngine = Objects.requireNonNull(storageEngine, "storageEngine");
        this.transport = new DisconnectableTransport(Objects.requireNonNull(transport, "transport"), me);
        this.clock = Objects.requireNonNull(clock, "clock");
        this.replicaCore = Objects.requireNonNull(replicaCore, "replicaCore");
        this.myCluster = topology.clusterOf(me);
        this.startedAtNanos = clock.monotonicNanos();
        this.loop = new ThreadedNodeLoop("node-" + me.value());
        this.pings = new PingService(
                me,
                myCluster.value(),
                topology.nodesIn(myCluster),
                () -> config.shardMapConfig().epoch(),
                this.transport,
                clock,
                loop,
                pingIntervalMillis);
        this.clients = new ClientGateway(me, this.transport,
                () -> new Payload.MetaHeader(me.value(), myCluster.value(), config.shardMapConfig().epoch()),
                clock, config.timeoutConfig().clientRequestMs());
        NodeAddress addr = topology.addressOf(me);
        this.admin = new AdminServer(addr.host(), addr.admin(), this::currentStatus);
        registerAdminRoutes();
    }

    public void start() {
        loop.start();
        // Before anything can fail half way, so that stop() cleans up after a start() that
        // threw (every close below tolerates a part that never opened). Also what makes a
        // message that arrives the moment the transport opens meet coreStarted, below, rather
        // than serving - the one rule a test can then pin (NodeStartOrderTest).
        serving = true;

        // listen() before start() - both transports enforce that ordering, and registering
        // the listener first is what stops a message arriving at a null callback.
        transport.listen(this::onMessage);
        transport.listenClients(this::onClientRequest);
        transport.start();

        loop.submit(pings::start);
        // Submitted, not called: the core only ever runs on the loop. A message that arrived
        // since transport.start() is queued ahead of this, and dispatch drops it - a peer
        // retries, as it would after any lost message. Handing it on instead let a restarted
        // node answer a PREPARE before PaxosCore.start() (ROADMAP 6.1's restart promise).
        loop.submit(() -> {
            coreStarted = true;
            applyActions(replicaCore.start());
        });
        loop.submit(this::sweepClients);

        // Publish once before the admin port opens, so the first scrape never sees null.
        loop.submit(this::publishStatus);
        admin.start();

        NodeAddress addr = topology.addressOf(me);
        log.info("{} up: cluster={} grpc={} admin=http://{}:{}/health peers={}",
                me, myCluster, addr.hostPort(), addr.host(), admin.boundPort(),
                topology.nodesIn(myCluster).size() - 1);
    }

    /**
     * Called on a gRPC handler thread (or, in simulation, on the single sim thread). Does
     * nothing but hand off, so that node state stays confined to the loop.
     */
    private void onMessage(NodeId from, Payload msg) {
        //This enques a task for the while loop.
        loop.submit(() -> dispatch(from, msg));
    }

    /**
     * Runs on the loop thread. Pings go to PingService and client traffic between nodes to
     * the gateway; everything else goes to ReplicaCore.step().
     */
    private void dispatch(NodeId from, Payload msg) {
        if (!serving) return;
        if (pings.onMessage(from, msg)) return;
        if (!coreStarted) return;
        switch (msg) {
            // A follower's client, handed on: the reply goes back to that follower.
            case Payload.ForwardedRequest f -> {
                clients.onForwarded(from, f.client());
                applyActions(replicaCore.step(new Event.ClientRequest(f.client(), f.op())));
            }
            // The leader's answer for a call open here.
            case Payload.RelayedReply r -> clients.deliver(r.reply());
            default -> applyActions(replicaCore.step(new Event.MessageRecieved(from, msg)));
        }
    }

    /**
     * Called on a gRPC handler thread (ROADMAP 1.7). The call is registered before the core
     * sees the request, so an answer the core gives at once - BALANCE, or any refusal -
     * finds it waiting. A SESSION or EVENTUAL read is answered here, by this node, whether
     * it leads or not (ROADMAP 6.3, 6.4); anything else a follower forwards.
     */
    private void onClientRequest(ClientRef client, Operation op, Consistency consistency, Transport.ClientCall call) {
        loop.submit(() -> {
            if (!serving) {
                call.unavailable(me + " is shutting down");
                return;
            }
            if (!coreStarted) {
                call.unavailable(me + " is starting");
                return;
            }
            clients.onCall(client, call);
            applyActions(replicaCore.step(new Event.ClientRequest(client, op, consistency)));
        });
    }

    /** Runs on the loop, and re-arms itself while the node serves. */
    private void sweepClients() {
        if (!serving) return;
        clients.expire();
        loop.schedule(CLIENT_SWEEP_MILLIS, this::sweepClients);
    }

    /** Runs on the loop thread: the timer thread only ever enqueued this (NodeLoop). */
    private void onTimer(TimerId timer) {
        if (!serving) return;
        applyActions(replicaCore.step(new Event.TimerFired(timer)));
    }

    /**
     * The crash points (ROADMAP 5.2) are checked here because everything the step wrote is
     * already in storage by now: a halt before an action means "on disk, and from this
     * message on, nothing went out" - the actions before it in the list did.
     */
    public void applyActions(List<Action> actions){
        for(Action act : actions){
            switch (act){
                case Action.Send send -> {
                    crashPoints.beforeSend(send.msg());
                    transport.send(send.to(), send.msg());
                }
                case Action.Broadcast cast -> {
                    crashPoints.beforeSend(cast.msg());
                    transport.send(cast.to(), cast.msg());
                }
                case Action.SetTimer set -> setTimer(set);
                case Action.ReplyToClient reply -> {
                    crashPoints.beforeReply();
                    clients.deliver(reply.reply());
                }
                case Action.SendClientRequestToLeader fwd -> clients.forward(fwd);
            }
        }
    }

    /**
     * Replaces whatever timer of the same kind is still pending. Housekeeping only: the
     * core ignores a firing from an older generation anyway, which it has to, because a
     * timer that already fired sits in the loop queue where cancel() cannot reach it.
     */
    private void setTimer(Action.SetTimer set) {
        TimerId timer = set.timer();
        Scheduler.Cancellable previous = timers.put(timer.kind(),
                loop.schedule(set.delayMillis(), () -> onTimer(timer)));
        if (previous != null) previous.cancel();
    }

    // ---- status ------------------------------------------------------------

    /**
     * Called on an HTTP thread. Asks the loop for a fresh snapshot and waits a bounded time.
     *
     * <p>Going through the loop rather than just reading a periodically-published field is
     * the point: a volatile snapshot would keep reporting a cheerful 200 while the loop sat
     * deadlocked. A timeout here IS the symptom, so it degrades to the last known snapshot
     * marked {@code loopResponsive: false}, which fails {@code /health} and gets the process
     * restarted.
     */
    private NodeStatus currentStatus() {
        CompletableFuture<NodeStatus> fresh = new CompletableFuture<>();
        loop.submit(() -> {
            try {
                fresh.complete(publishStatus());
            } catch (Throwable t) {
                fresh.completeExceptionally(t);
            }
        });
        try {
            return fresh.get(STATUS_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            return staleStatus();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return staleStatus();
        } catch (ExecutionException e) {
            log.warn("{}: building status failed", me, e.getCause());
            return staleStatus();
        }
    }

    private NodeStatus staleStatus() {
        NodeStatus last = lastStatus;
        return last != null ? last.stale(clock.wallMillis()) : unknownStatus();
    }

    /** Before the loop has ever published: everything false, which is the honest answer. */
    private NodeStatus unknownStatus() {
        NodeAddress addr = topology.addressOf(me);
        return new NodeStatus(me, myCluster, role(), 0L, clock.wallMillis(),
                false, serving, false, transport.isDisconnected(), -1L, config.shardMapConfig().epoch(),
                addr.port(), addr.admin(), List.of());
    }

    /** Runs on the loop thread, and is the only writer of {@link #lastStatus}. */
    private NodeStatus publishStatus() {
        loop.assertOnLoop();
        NodeAddress addr = topology.addressOf(me);

        // A real probe, not a flag: if storage cannot answer, it is not open, whatever some
        // boolean set at construction time believes.
        boolean storageOpen;
        long lastApplied;
        try {
            lastApplied = storageEngine.lastAppliedSeq();
            storageOpen = true;
        } catch (RuntimeException e) {
            log.warn("{}: storage probe failed", me, e);
            storageOpen = false;
            lastApplied = -1L;
        }

        NodeStatus status = new NodeStatus(
                me,
                myCluster,
                role(),
                clock.elapsedMillisSince(startedAtNanos),
                clock.wallMillis(),
                true,                      // built here, so the loop is by definition alive
                serving,
                storageOpen,
                transport.isDisconnected(),
                lastApplied,
                config.shardMapConfig().epoch(),
                addr.port(),
                addr.admin(),
                pings.snapshot());
        lastStatus = status;
        return status;
    }

    /** The core's view of itself, which elections now change (ROADMAP 2.1). */
    private String role() {
        if (replicaCore.isLeader()) return "leader";
        return replicaCore.isCandidate() ? "candidate" : "backup";
    }

    // ---- admin verbs (ARCHITECTURE 21, ROADMAP 1.8) ---------------------------

    /**
     * The Print* reports read storage, which belongs to the loop, so each one runs there and
     * the HTTP thread waits for it. Fail and Recover only flip the transport's switch, which
     * is safe from any thread.
     */
    private void registerAdminRoutes() {
        Config.SystemConfig sys = config.systemConfig();
        admin.route("GET", "/print/db", q -> onLoop(() ->
                NodeReports.db(me, myCluster, storageEngine, sys.initialSavings(), sys.initialChecking())));
        admin.route("GET", "/print/log", q -> onLoop(() -> NodeReports.log(me, myCluster, storageEngine)));
        admin.route("GET", "/print/status", q -> {
            long seq = longParam(q, "seq");
            return onLoop(() -> NodeReports.status(storageEngine, seq)) + "\n";
        });
        admin.route("GET", "/print/balance", q -> {
            int account = Math.toIntExact(longParam(q, "account"));
            return onLoop(() -> NodeReports.balance(storageEngine, account)) + "\n";
        });
        admin.route("POST", "/fail", q -> {
            transport.disconnect();
            log.info("{} failed: acting disconnected until /recover", me);
            return me + " failed\n";
        });
        admin.route("POST", "/recover", q -> {
            transport.reconnect();
            log.info("{} recovered", me);
            return me + " recovered\n";
        });
        // ROADMAP 5.2: the whole-node summary crash-test.ps1 compares across replicas.
        // A scan of every account, so it gets longer than a status report to answer.
        admin.route("GET", "/check", q -> onLoop(() -> NodeReports.check(me, myCluster, role(), storageEngine,
                replicaCore.lockCount()), CHECK_TIMEOUT_MILLIS) + "\n");
        if (crashPoints.enabled()) {
            registerCrashPointRoutes();
        }
    }

    /**
     * Only on a node started with --crashpoints. Arming is a volatile write, safe from the
     * HTTP thread; the hit happens on the loop, in applyActions.
     */
    private void registerCrashPointRoutes() {
        admin.route("POST", "/crashpoint", q -> {
            String name = q.get("name");
            int nth = q.containsKey("nth") ? Math.toIntExact(longParam(q, "nth")) : 1;
            crashPoints.arm(name, nth);
            log.warn("{} armed crash point {}: hit {} more time(s) and this process halts", me, name, nth);
            return me + " armed " + name + " (" + nth + " to go)\n";
        });
        admin.route("DELETE", "/crashpoint", q -> {
            crashPoints.disarm();
            log.info("{} disarmed its crash point", me);
            return me + " disarmed\n";
        });
        admin.route("GET", "/crashpoint", q ->
                me + " " + crashPoints.describe().orElse("none armed") + "\n");
    }

    private static long longParam(Map<String, String> query, String name) {
        String value = query.get(name);
        if (value == null) throw new IllegalArgumentException("missing ?" + name + "=");
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " is not a number: " + value);
        }
    }

    /** Runs {@code work} on the loop and waits for it, as {@link #currentStatus} does. */
    private <T> T onLoop(Supplier<T> work) {
        return onLoop(work, STATUS_TIMEOUT_MILLIS);
    }

    private <T> T onLoop(Supplier<T> work, long timeoutMillis) {
        CompletableFuture<T> result = new CompletableFuture<>();
        loop.submit(() -> {
            try {
                result.complete(work.get());
            } catch (Throwable t) {
                result.completeExceptionally(t);
            }
        });
        try {
            return result.get(timeoutMillis, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            throw new AdminServer.Unavailable(me + ": the loop did not answer within " + timeoutMillis + " ms");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AdminServer.Unavailable(me + ": interrupted");
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RuntimeException re) throw re;
            throw new IllegalStateException(e.getCause());
        }
    }

    // ---- lifecycle ---------------------------------------------------------

    public void stop() {
        if (!serving) return;
        serving = false;
        // Order matters: stop answering, stop accepting work, stop generating it, then drain.
        admin.close();
        transport.close();
        loop.submit(pings::stop);
        loop.close();
        storageEngine.close();
        log.info("{} down", me);
    }

    public boolean isServing() {
        return serving;
    }

    public NodeId id() {
        return me;
    }

    public ClusterId cluster() {
        return myCluster;
    }

    /** The admin port actually bound. Tests bind port 0 and need to discover it. */
    public int adminPort() {
        return admin.boundPort();
    }
}
