package io.shardbank.replica;

import io.shardbank.consensus.PaxosCore;
import io.shardbank.core.config.*;
import io.shardbank.core.exception.ConfigException;
import io.shardbank.core.time.SystemClock;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.message.Payload;
import io.shardbank.shard.ShardMap;
import io.shardbank.storage.StorageEngine;
import io.shardbank.storage.StorageFactory;
import io.shardbank.transport.GrpcTransport;
import io.shardbank.transport.MessageTranslator;
import io.shardbank.txn.ReplicaCore;
import io.shardbank.txn.Resolver;
import io.shardbank.txn.TxnCore;

import java.nio.file.Path;
import java.util.SplittableRandom;

public class ReplicaMain {

    public static void main(String[] args){
        Config config = ConfigLoader.load(Path.of(arg(args, "--config")));
        NodeId me = new NodeId(Integer.parseInt(arg(args, "--node")));

        Topology topology = Topology.create(config);
        ClusterId myCluster = topology.clusterOf(me);
        ShardMap shardMap = ShardMap.create(config, topology);

        StorageEngine storage = StorageFactory.open(config.storageConfig(), me, myCluster);
        Config.SystemConfig sys = config.systemConfig();

        //Populate current node's DB with accounts.
        storage.seedIfEmpty(shardMap.accountsOf(myCluster), sys.initialSavings(), sys.initialChecking());

        // One PaxosCore per node. TxnCore and ReplicaCore hold references to it; neither makes its own.
        PaxosCore paxos = new PaxosCore(new Payload.MetaHeader(me.value(), myCluster.value(), config.shardMapConfig().epoch()),
                topology, storage, SystemClock.INSTANCE, config.timeoutConfig(), new SplittableRandom());
        TxnCore txn = new TxnCore(paxos, new Resolver(storage, sys.penalty()), storage, shardMap,
                config.consensusConfig().twoPcPrepareOrder(), sys.enableTransactSavings());
        ReplicaCore core = new ReplicaCore(paxos, txn);

        //only a node started with --crashpoints can be told to halt itself.
        CrashPoints crashPoints = hasFlag(args, "--crashpoints") ? CrashPoints.halting(me) : CrashPoints.disabled();

        Node node = new Node(me, config, topology, storage,
                new GrpcTransport(me, topology, ()-> config.shardMapConfig().epoch()), SystemClock.INSTANCE,
                core, crashPoints);

        Runtime.getRuntime().addShutdownHook(new Thread(node::stop));
        node.start();
    }

    private static String arg(String[] args, String flag) {
        for (int i = 0; i < args.length - 1; i++) {
            if (args[i].equals(flag)) {
                return args[i + 1];
            }
        }
        throw new ConfigException("missing required argument " + flag
                + "  (usage: --config <path> --node <id> [--crashpoints])");
    }

    private static boolean hasFlag(String[] args, String flag) {
        for (String a : args) {
            if (a.equals(flag)) return true;
        }
        return false;
    }
}