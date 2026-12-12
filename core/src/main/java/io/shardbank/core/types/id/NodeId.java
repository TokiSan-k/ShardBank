package io.shardbank.core.types.id;

public record NodeId(int value) implements Comparable<NodeId> {

    public NodeId(int value) {
        if(value < 1)
            throw new IllegalArgumentException("NodeId >= 1");

        this.value = value;
    }

    public static NodeId parse(String s){
        if(s==null || s.length() < 2 || s.charAt(0)!='n'){
            throw new IllegalArgumentException("Bad node id: "+ s);
        }
        return new NodeId(Integer.parseInt(s.substring(1)));
    }

    @Override
    public String toString() { return "n"+value;}

    @Override
    public int compareTo(NodeId o) {
        return Integer.compare(value, o.value);
    }
}