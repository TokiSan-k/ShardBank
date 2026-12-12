package io.shardbank.core.config;

import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;

import java.util.List;
import java.util.Map;
import java.util.Objects;

public record Config(SystemConfig systemConfig, TimeoutConfig timeoutConfig, StorageConfig storageConfig,
                     ConsensusConfig consensusConfig, List<NodeConfig> nodeConfigs, ShardMapConfig shardMapConfig) {
    /**
     * @param penalty               WRITE_CHECK's overdraft fee (ARCHITECTURE 7.1)
     * @param enableTransactSavings whether a leader admits TRANSACT_SAVINGS, the canonical sixth
     *                              operation (ARCHITECTURE 7.2, ROADMAP 7.2). Off in the shipped
     *                              configs, which run the five requested operations. Only
     *                              admission reads it: a TRANSACT_SAVINGS already in the log
     *                              executes on every replica whatever its own config says.
     */
    public record SystemConfig(int f, int clusters, int nodesPerCluster, int accounts, int initialSavings, int initialChecking, int penalty,
                               boolean enableTransactSavings){
        /** TRANSACT_SAVINGS off: the five-operation default. */
        public SystemConfig(int f, int clusters, int nodesPerCluster, int accounts, int initialSavings, int initialChecking, int penalty){
            this(f, clusters, nodesPerCluster, accounts, initialSavings, initialChecking, penalty, false);
        }

        public SystemConfig(int f, int clusters, int nodesPerCluster, int accounts, int initialSavings, int initialChecking, int penalty,
                            boolean enableTransactSavings){
            if(f<1){
                throw new IllegalArgumentException("f < 1");
            } else if(clusters<1){
                throw new IllegalArgumentException("cluster < 1");
            } else if(nodesPerCluster != (2*f)+1 ){
                throw new IllegalArgumentException("Nodes per cluster has to be 2f+1");
            } else if(initialSavings < 0){
                throw new IllegalArgumentException("Initial Savings Balance cannot be less than 0");
            } else if(initialChecking < 0){
                throw new IllegalArgumentException("Initial Checking Balance cannot be less than 0");
            } else if(penalty < 0) {
                throw new IllegalArgumentException("Penalty cannot be less than zero");
            }
            this.f = f;
            this.clusters = clusters;
            this.nodesPerCluster = nodesPerCluster;
            this.accounts = accounts;
            this.initialSavings = initialSavings;
            this.initialChecking = initialChecking;
            this.penalty = penalty;
            this.enableTransactSavings = enableTransactSavings;
        }
    }

    public record TimeoutConfig(long heartbeatMs, long leaderSuspicionMs, long prepareBackoffMs, long clientRequestMs, long twoPCPrepareMs, long leaseDurationMs, int clockDriftPpm){
        public TimeoutConfig {
            if (heartbeatMs < 1) {
                throw new IllegalArgumentException("heartbeatMs must be >= 1");
            }
            // A suspicion period checks "was the leader heard from at all since the last
            // check" (ROADMAP 2.1). At least two heartbeats per period is what stops one
            // lost heartbeat from starting an election against a healthy leader.
            if (leaderSuspicionMs < 2 * heartbeatMs) {
                throw new IllegalArgumentException("leaderSuspicionMs (" + leaderSuspicionMs
                        + ") must be at least 2 x heartbeatMs (" + heartbeatMs + ")");
            }
            if (prepareBackoffMs < 0) {
                throw new IllegalArgumentException("prepareBackoffMs cannot be negative");
            }

            if((heartbeatMs >= leaseDurationMs) || (leaseDurationMs >= leaderSuspicionMs)){
                throw new IllegalArgumentException("Voilation of HeartbeatMs < LeaseDurationMs < leaderSuspicionMS");
            }
        }
    }

    public record StorageConfig(String engine, String dir, String synchronous, int groupCommitMaxBatch, int groupCommitMaxDelayMicros){
    }

    /**
     * @param twoPcPrepareOrder when a cross-shard coordinator sends TPC_PREPARE (ARCHITECTURE
     *                          11.5, THE ORDERING QUESTION; ROADMAP 4.7)
     */
    public record ConsensusConfig(int maxInFlightAccepts, int batchMaxRequests, int checkpointEveryN,
                                  PrepareOrder twoPcPrepareOrder){
        public ConsensusConfig {
            Objects.requireNonNull(twoPcPrepareOrder, "twoPcPrepareOrder");
        }

        /** PARALLEL, the design's choice: what every config means unless it says otherwise. */
        public ConsensusConfig(int maxInFlightAccepts, int batchMaxRequests, int checkpointEveryN) {
            this(maxInFlightAccepts, batchMaxRequests, checkpointEveryN, PrepareOrder.PARALLEL);
        }
    }

    /**
     * ARCHITECTURE 11.5, THE ORDERING QUESTION. PARALLEL sends TPC_PREPARE in the same step
     * that proposes the coordinator's own 'P'; SERIAL waits for that 'P' to execute first.
     * Same results, by the argument in TwoPcCoordinator.begin; SERIAL costs one consensus
     * round more on every cross-shard transaction, and is the obviously-correct baseline the
     * parallel path is differential-tested against.
     */
    public enum PrepareOrder { PARALLEL, SERIAL }

    public record NodeConfig(NodeId nodeId, ClusterId clusterId, String host, int port, int admin){
    }

    public record RangeConfig(int lo, int hi, ClusterId cluster){}

    public record ShardMapConfig(long epoch, List<RangeConfig> ranges, Map<Integer, ClusterId> overrides){}
}
