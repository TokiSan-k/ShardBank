package io.shardbank.client;

import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.Operation;
import io.shardbank.core.op.OperationText;

/**
 * No answer was obtained for a request. That is not the same as "it did not happen": a
 * request the client gave up on may still be in a log and execute later. Only a reply
 * says what happened.
 */
public final class RequestFailedException extends RuntimeException {

    private final ClientRef client;
    private final Operation op;
    private final String reason;

    RequestFailedException(ClientRef client, Operation op, String why, Throwable lastError) {
        super(OperationText.format(op) + " as client " + client.clientId() + " ts " + client.timestamp()
                + ": " + why, lastError);
        this.client = client;
        this.op = op;
        this.reason = why;
    }

    public ClientRef client() {
        return client;
    }

    public Operation op() {
        return op;
    }

    /** Why, without the request: "no reply within 5000 ms". */
    public String reason() {
        return reason;
    }
}
