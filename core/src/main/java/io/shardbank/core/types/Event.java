package io.shardbank.core.types;

import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.Operation;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.message.Consistency;
import io.shardbank.core.types.message.Payload;

import java.util.Objects;

public sealed interface Event {

    record MessageRecieved(NodeId from, Payload msg) implements Event {}

    /**
     * A client's request, with the freshness it asked for (ROADMAP 6.3, 6.4). Only a BALANCE
     * looks at {@code consistency}; a request forwarded by a follower is always LINEARIZABLE,
     * because a follower answers every weaker read itself.
     */
    record ClientRequest(ClientRef client, Operation op, Consistency consistency) implements Event {
        public ClientRequest {
            Objects.requireNonNull(consistency, "consistency");
        }

        /** A write, or a LINEARIZABLE read: what every request was before M6. */
        public ClientRequest(ClientRef client, Operation op) {
            this(client, op, Consistency.LINEARIZABLE);
        }
    }

    /**
     * A timer the core asked for with {@link Action.SetTimer} has run out. Says only
     * "time's up for this timer"; what that means is the core's decision, made against
     * state the driver cannot see.
     */
    record TimerFired(TimerId timer) implements Event {}
}
