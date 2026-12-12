package io.shardbank.driver;

import io.shardbank.client.RequestFailedException;
import io.shardbank.client.ShardBankClient;
import io.shardbank.core.op.Operation;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.ConsistencyLevel;

import java.util.Optional;

/** What the driver needs from the client library. An interface so tests can fake it. */
interface Bank {

    /**
     * @param level what a BALANCE asks for (ARCHITECTURE 12.3); a write ignores it
     * @throws RequestFailedException when no reply came in time
     */
    ClientReply submit(Operation op, ConsistencyLevel level);

    /** @throws IllegalArgumentException if no cluster owns the account */
    ClusterId ownerOf(int account);

    /** Which node answered the last submit: a follower, for a SESSION or EVENTUAL read. */
    Optional<NodeId> lastAnsweredBy();

    static Bank of(ShardBankClient client) {
        return new Bank() {
            @Override public ClientReply submit(Operation op, ConsistencyLevel level) {
                return client.submit(op, level);
            }

            @Override public ClusterId ownerOf(int account) {
                return client.shardMap().owner(account);
            }

            @Override public Optional<NodeId> lastAnsweredBy() {
                return client.lastAnsweredBy();
            }
        };
    }
}
