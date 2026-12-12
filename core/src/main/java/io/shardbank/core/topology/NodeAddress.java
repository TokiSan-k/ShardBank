package io.shardbank.core.topology;

import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;

public record NodeAddress(String host, int port, int admin) {
    public NodeAddress(String host, int port, int admin){
        if(host==null || host.isBlank()){
            throw new IllegalArgumentException("Bad Host parameter");
        } else if(port < 1 || port > 65535){
            throw new IllegalArgumentException("Port out of range");
        } else if(admin < 1 || admin > 65535){
            throw new IllegalArgumentException("Admin port out of range");
        } else if(port == admin){
            throw new IllegalArgumentException("Port and Admin port cannot be same");
        }
        this.host = host;
        this.port = port;
        this.admin = admin;
    }

    public String hostPort() { return host + ":" + port; }
}
