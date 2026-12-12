package io.shardbank.storage.entity;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.types.id.NodeId;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "node_state")
public class NodeStateEntity {
    public static final int ID = 1;

    @Id
    @Column(name = "id", nullable = false)
    private int id;

    @Column(name = "max_ballot_round", nullable = false)
    private int maxBallotRound;

    @Column(name = "max_ballot_node", nullable = false)
    private int maxBallotNode;

    @Column(name = "last_applied_seq", nullable = false)
    private long lastAppliedSeq;

    @Column(name = "shard_map_epoch", nullable = false)
    private long shardMapEpoch;

    public void setBallot(Ballot ballot){
        maxBallotRound = ballot.round();
        maxBallotNode = ballot.node().value();
    }

    public Ballot getBallot(){
        return new Ballot(maxBallotRound, new NodeId(maxBallotNode));
    }

    public long getLastAppliedSeq(){ return lastAppliedSeq;}

    /**
     * Forward only. The execution cursor is what stops a restart from replaying
     * an entry that already moved money (7.3c), so it may never step back.
     */
    public void setLastAppliedSeq(long next){
        if(next < lastAppliedSeq){
            throw new IllegalStateException("last_applied_seq cannot go back from "
                    + lastAppliedSeq + " to " + next);
        }
        lastAppliedSeq = next;
    }

    public long getShardMapEpoch(){ return shardMapEpoch; }

    public NodeStateEntity() {}
}
