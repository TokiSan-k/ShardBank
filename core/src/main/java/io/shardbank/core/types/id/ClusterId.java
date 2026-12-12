package io.shardbank.core.types.id;

public record ClusterId(int value) implements Comparable<ClusterId> {
    public ClusterId(int value){
        if(value < 1){
            throw new IllegalArgumentException("ClusterId < 1");
        }
        this.value = value;
    }

    public static ClusterId parse(String s) {
        if(s==null || s.length()<2 || s.charAt(0)!='c'){
            throw new IllegalArgumentException("Bad Cluster id: "+s);
        }
        return new ClusterId(Integer.parseInt(s.substring(1)));
    }

    @Override
    public String toString() { return "c"+value;}

    @Override
    public int compareTo(ClusterId o){
        return Integer.compare(value, o.value);
    }
}
