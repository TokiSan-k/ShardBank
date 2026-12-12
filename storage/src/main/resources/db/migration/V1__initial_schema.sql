CREATE TABLE paxos_log (
                           seq           BIGINT      NOT NULL,
                           phase         VARCHAR(1)  NOT NULL CHECK (phase IN ('N', 'P', 'C', 'A')),
                           ballot_round  INTEGER     NOT NULL,
                           ballot_node   INTEGER     NOT NULL,
                           txn_id        BIGINT      NOT NULL,
                           txn_type      VARCHAR(32) NOT NULL,
                           op_payload    BLOB,
                           resolved      BLOB        NOT NULL,
                           client_id     INTEGER,
                           client_ts     BIGINT,
                           status        VARCHAR(16) NOT NULL CHECK (status IN ('ACCEPTED', 'COMMITTED', 'EXECUTED')),
                           PRIMARY KEY (seq, phase)
);
CREATE INDEX paxos_log_txn_id ON paxos_log (txn_id);   -- executedOutcome(txnId) looks up by this

CREATE TABLE paxos_log_keys (
                                seq        BIGINT     NOT NULL,
                                phase      VARCHAR(1) NOT NULL,
                                account_id INTEGER    NOT NULL,
                                mode       VARCHAR(1) NOT NULL,
                                PRIMARY KEY (seq, phase, account_id),
                                FOREIGN KEY (seq, phase) REFERENCES paxos_log (seq, phase) ON DELETE CASCADE
);

CREATE TABLE account (
                         account_id INTEGER PRIMARY KEY,
                         savings    BIGINT  NOT NULL,
                         checking   BIGINT  NOT NULL
);

CREATE TABLE fee_ledger (
                            cluster_id     INTEGER PRIMARY KEY,
                            fees_collected BIGINT  NOT NULL DEFAULT 0
);

CREATE TABLE client_sessions (
                                 client_id  INTEGER PRIMARY KEY,
                                 last_ts    BIGINT  NOT NULL,
                                 last_reply BLOB
);

CREATE TABLE node_state (
                            id               INTEGER PRIMARY KEY CHECK (id = 1),
                            max_ballot_round INTEGER NOT NULL,
                            max_ballot_node  INTEGER NOT NULL,
                            last_applied_seq BIGINT  NOT NULL,
                            shard_map_epoch  BIGINT  NOT NULL
);
-- The node's birth: Ballot.NONE = (0, n1), nothing applied yet.
INSERT INTO node_state (id, max_ballot_round, max_ballot_node, last_applied_seq, shard_map_epoch)
VALUES (1, 0, 1, 0, 0);