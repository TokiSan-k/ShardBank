package io.shardbank.replica;

import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.Phase;
import io.shardbank.core.types.message.Payload;

import java.io.PrintStream;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

/**
 * ROADMAP 5.2: makes this process kill itself at a named moment, so a kill -9 lands
 * mid-2PC on purpose instead of by luck. A cross-shard transaction lasts tens of
 * milliseconds and the driver runs one at a time; a kill from outside almost always
 * hits a node with nothing in flight.
 *
 * <p>The points are the node's outgoing messages, checked in {@link Node#applyActions}:
 * {@code before-send:<Payload>} - with {@code :<phase>} for Accept, Accepted and Commit,
 * so {@code before-send:Accept:C} - and {@code before-reply}. They sit there because a
 * core step has already written everything it is going to write by the time its actions
 * run: halting at a point means "this step is on disk, and from this message on nothing
 * left". Only BEFORE a send: gRPC sends are asynchronous, so after {@code send()} returns
 * the bytes may or may not be on the wire, and a kill there is a coin toss.
 *
 * <p>The halt is {@code Runtime.halt}, never {@code System.exit}: exit runs ReplicaMain's
 * shutdown hook, which closes storage cleanly - a graceful stop dressed up as a crash.
 * Halt runs no hook and no finally block, which is what kill -9 does. It is injected, so
 * a test can watch a point fire without killing the JVM it runs in.
 *
 * <p>Off unless the process was started with {@code --crashpoints}: the admin port has no
 * auth (ARCHITECTURE 3), and a node that anyone can tell to halt is not one to ship.
 * Armed from an HTTP thread, hit on the loop thread, hence the volatile.
 */
public final class CrashPoints {

    /** The exit code a halted node reports: what a shell shows for a process killed by SIGKILL. */
    public static final int EXIT_CODE = 137;

    /** Printed to stderr just before the halt. crash-test.ps1 looks for it, to tell this from any other death. */
    public static final String MARKER = "CRASHPOINT";

    static final String BEFORE_REPLY = "before-reply";
    static final String BEFORE_SEND = "before-send:";

    /** Payload types carrying a phase, whose point names end in it. */
    private static final Set<String> PHASED = Set.of("Accept", "Accepted", "Commit");

    private static final Set<String> PAYLOAD_TYPES = Arrays.stream(Payload.class.getPermittedSubclasses())
            .map(Class::getSimpleName)
            .collect(Collectors.toUnmodifiableSet());

    private record Armed(String name, AtomicInteger remaining) {}

    private final boolean enabled;
    private final NodeId me;
    private final Runnable halt;
    private final PrintStream err;
    private volatile Armed armed;

    private CrashPoints(boolean enabled, NodeId me, Runnable halt, PrintStream err) {
        this.enabled = enabled;
        this.me = me;
        this.halt = halt;
        this.err = err;
    }

    /** What every node gets unless it was started with --crashpoints: nothing can be armed. */
    public static CrashPoints disabled() {
        return new CrashPoints(false, null, () -> {}, System.err);
    }

    /** The real thing: a hit halts this JVM with {@link #EXIT_CODE}. */
    public static CrashPoints halting(NodeId me) {
        return new CrashPoints(true, me, () -> Runtime.getRuntime().halt(EXIT_CODE), System.err);
    }

    /** Test seam: {@code halt} runs instead of Runtime.halt, and must not return normally in production. */
    static CrashPoints forTest(NodeId me, Runnable halt, PrintStream err) {
        return new CrashPoints(true, Objects.requireNonNull(me), Objects.requireNonNull(halt), Objects.requireNonNull(err));
    }

    public boolean enabled() {
        return enabled;
    }

    /**
     * Fires on the {@code nth} hit of {@code name} from now on. Replaces whatever was armed.
     *
     * @throws IllegalArgumentException for a name no message can ever match - a typo would
     *         otherwise arm a point that never fires, and the round would test nothing
     */
    public void arm(String name, int nth) {
        if (!enabled) throw new IllegalStateException("crash points are off: start the node with --crashpoints");
        if (nth < 1) throw new IllegalArgumentException("nth must be at least 1, was " + nth);
        validate(name);
        armed = new Armed(name, new AtomicInteger(nth));
    }

    public void disarm() {
        armed = null;
    }

    /** The armed point and how many more hits until it fires, as "before-send:Accept:C (1 to go)". */
    public Optional<String> describe() {
        Armed a = armed;
        return a == null ? Optional.empty() : Optional.of(a.name() + " (" + a.remaining().get() + " to go)");
    }

    /** On the loop thread, before {@code msg} goes to the transport. */
    void beforeSend(Payload msg) {
        if (armed == null) return;      // the common case: no name is built
        hit(nameOf(msg));
    }

    /** On the loop thread, before a client's reply is handed to the gateway. */
    void beforeReply() {
        if (armed == null) return;
        hit(BEFORE_REPLY);
    }

    private void hit(String name) {
        Armed a = armed;
        if (a == null || !a.name().equals(name) || a.remaining().decrementAndGet() > 0) return;
        armed = null;
        err.println(MARKER + " " + name + " " + me);
        err.flush();
        halt.run();
    }

    /** "before-send:TpcPrepare", "before-send:Accept:C": the name a point must have to fire on {@code msg}. */
    static String nameOf(Payload msg) {
        String type = msg.getClass().getSimpleName();
        Phase phase = switch (msg) {
            case Payload.Accept a -> a.phase();
            case Payload.Accepted a -> a.phase();
            case Payload.Commit c -> c.phase();
            default -> null;
        };
        return phase == null ? BEFORE_SEND + type : BEFORE_SEND + type + ":" + phase.code();
    }

    private static void validate(String name) {
        if (name == null || name.isBlank()) throw new IllegalArgumentException("no crash point name given");
        if (name.equals(BEFORE_REPLY)) return;
        if (!name.startsWith(BEFORE_SEND)) {
            throw new IllegalArgumentException("unknown crash point " + name
                    + ": expected " + BEFORE_REPLY + " or " + BEFORE_SEND + "<Payload>[:<phase>]");
        }
        String[] parts = name.substring(BEFORE_SEND.length()).split(":", -1);
        String type = parts[0];
        if (!PAYLOAD_TYPES.contains(type)) {
            throw new IllegalArgumentException("unknown payload type " + type + " in " + name
                    + ": one of " + PAYLOAD_TYPES.stream().sorted().collect(Collectors.joining(", ")));
        }
        if (PHASED.contains(type)) {
            if (parts.length != 2 || parts[1].length() != 1) {
                throw new IllegalArgumentException(type + " carries a phase: " + BEFORE_SEND + type + ":<N|P|C|A>");
            }
            Phase.fromCode(parts[1].charAt(0));     // throws IllegalArgumentException for a bad letter
        } else if (parts.length != 1) {
            throw new IllegalArgumentException(type + " carries no phase: " + BEFORE_SEND + type);
        }
    }
}
