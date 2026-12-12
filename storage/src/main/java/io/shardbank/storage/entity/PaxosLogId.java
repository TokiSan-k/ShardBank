package io.shardbank.storage.entity;

import io.shardbank.core.types.log.Phase;
import jakarta.persistence.Column;
import jakarta.persistence.Embeddable;

import java.io.Serializable;
import java.util.Objects;

@Embeddable
public class PaxosLogId implements Serializable {

    @Column(name = "seq", nullable = false)
    private long seq;

    @Column(name = "phase", nullable = false, length = 1)
    private String phase;

    public PaxosLogId() {}
    public PaxosLogId(long seq, Phase phase) {
        this.seq = seq;
        this.phase = String.valueOf(phase.code());
    }

    public long getSeq()    { return seq; }
    public Phase getPhase() { return Phase.fromCode(phase.charAt(0)); }

    @Override
    public boolean equals(Object o) {
        return o instanceof PaxosLogId other && seq == other.seq && Objects.equals(phase, other.phase);
    }

    @Override
    public int hashCode() { return Objects.hash(seq, phase); }
}