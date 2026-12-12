package io.shardbank.core.topology;

import io.shardbank.core.config.Config;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;

import java.util.*;

public final class Topology {
    private final NavigableMap<ClusterId, List<NodeId>> nodesByCluster;
    private final Map<NodeId, ClusterId> nodeOfCluster;
    private final Map<NodeId, NodeAddress> nodesAddress;

    private Topology(NavigableMap<ClusterId, List<NodeId>> _nodesByCluster, Map<NodeId, ClusterId> _nodesCluster, Map<NodeId, NodeAddress> _nodesAddress) {
        nodesByCluster = _nodesByCluster;
        nodeOfCluster = _nodesCluster;
        nodesAddress = _nodesAddress;
    }

    public static Topology create(Config config) {
        NavigableMap<ClusterId, List<NodeId>> nodesByCluster = new TreeMap<>();
        Map<NodeId, ClusterId> nodeOfCluster = new TreeMap<>();
        Map<NodeId, NodeAddress> nodesAddress = new TreeMap<>();
        Set<String> hostPorts = new HashSet<>();

        for(Config.NodeConfig n : config.nodeConfigs()){
            NodeAddress addr = new NodeAddress(n.host(), n.port(), n.admin());
            if (!hostPorts.add(addr.hostPort()))
                throw new IllegalArgumentException("duplicate address: " + addr.hostPort());
            nodesAddress.put(n.nodeId(), addr);

            if(!nodeOfCluster.containsKey(n.nodeId())) {
                nodeOfCluster.put(n.nodeId(), n.clusterId());
            }else{
                throw new IllegalArgumentException("duplicate node id: " + n.nodeId());
            }

            if(!nodesByCluster.containsKey(n.clusterId())){
                nodesByCluster.put(n.clusterId(), new ArrayList<>());
            }
            List<NodeId> tempNodes = nodesByCluster.get(n.clusterId());
            tempNodes.add(n.nodeId());
        }

        if (nodesByCluster.size() != config.systemConfig().clusters())
            throw new IllegalArgumentException("expected " + config.systemConfig().clusters()
                    + " clusters, config defines " + nodesByCluster.size());

        for(var e : nodesByCluster.entrySet()){
            List<NodeId> nodes = e.getValue();
            if(nodes.size() != config.systemConfig().nodesPerCluster()){
                throw new IllegalArgumentException(e.getKey() + " has " + nodes.size()
                        + " nodes, expected " + config.systemConfig().nodesPerCluster());
            }
            if (nodes.size() < 3 || nodes.size() % 2 == 0) {
                throw new IllegalArgumentException(e.getKey()
                        + " must have an odd size >= 3, got " + nodes.size());
            }
            Collections.sort(nodes);
            e.setValue(List.copyOf(nodes));
        }
        return new Topology(Collections.unmodifiableNavigableMap(nodesByCluster), Map.copyOf(nodeOfCluster), Map.copyOf(nodesAddress));
    }

    public List<NodeId> nodesIn(ClusterId c) {
        List<NodeId> n = nodesByCluster.get(c);
        if (n == null){
            throw new IllegalArgumentException("unknown clusterId: " + c);
        }
        return n;
    }

    public ClusterId clusterOf(NodeId node){
        ClusterId c = nodeOfCluster.get(node);
        if(c == null){
            throw new IllegalArgumentException("unknown nodeId: "+node);
        }
        return c;
    }

    public int clusterSize(ClusterId cluster){
        List<NodeId> nodes = nodesByCluster.get(cluster);
        if(nodes == null){
            throw new IllegalArgumentException("unknown clusterId: "+cluster);
        }
        return nodes.size();
    }

    public int quorumSize(ClusterId cluster){
        return ((clusterSize(cluster)-1)/2) + 1;
    }

    public int f(ClusterId cluster){
        return ((clusterSize(cluster)-1)/2);
    }
    
    public Set<ClusterId> clusters(){
        return nodesByCluster.navigableKeySet();
    }

    public NodeAddress addressOf(NodeId node){
        NodeAddress addr = nodesAddress.get(node);
        if(addr == null){
            throw new IllegalArgumentException("unknown nodeId: "+ node);
        }
        return addr;
    }
}
