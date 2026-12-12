package io.shardbank.transport.types;

import io.grpc.ManagedChannel;
import io.shardbank.proto.NodeServiceGrpc;

public record Peer(ManagedChannel channel, NodeServiceGrpc.NodeServiceStub stub) {}
