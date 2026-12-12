package io.shardbank.driver;

import io.shardbank.core.types.id.NodeId;

/**
 * A node's admin port (ARCHITECTURE 21): the Print* reports, /health, and Fail/Recover.
 * An interface so the driver can be tested without a cluster.
 */
interface Admin {

    Reply get(NodeId node, String path);

    Reply post(NodeId node, String path);

    /** status is the HTTP code, or -1 when the node could not be reached at all. */
    record Reply(int status, String body) {

        static Reply unreachable(String why) {
            return new Reply(-1, why);
        }

        boolean ok() {
            return status >= 200 && status < 300;
        }

        /** The body if it worked, otherwise a short reason - one line either way for lists. */
        String bodyOr(String prefix) {
            if (ok()) return body.strip();
            return prefix + (status < 0 ? "unreachable (" + body.strip() + ")" : "HTTP " + status + " " + body.strip());
        }
    }
}
