package io.shardbank.core.ballot;

import io.shardbank.core.types.id.NodeId;

public record Ballot(int round, NodeId node) implements Comparable<Ballot>{
    public static final Ballot NONE = new Ballot(0, new NodeId(1));
    public static Ballot next(Ballot current, NodeId node){
        return new Ballot(current.round() +1, node);
    }

    @Override
    public int compareTo(Ballot o){
        int val = Long.compare(round, o.round);
        return val!=0 ? val: node.compareTo(o.node);
    }

    public boolean isGreaterThan(Ballot o){
        return this.compareTo(o) > 0;
    }

    public boolean isAtleast(Ballot o){
        return this.compareTo(o) >= 0;
    }

    @Override
    public String toString() {return "("+round+", "+node.toString()+")";}
}