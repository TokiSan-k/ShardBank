package io.shardbank.core.types.log;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.op.Operation;
import io.shardbank.core.op.ResolvedTxn;

public record LogEntry(long seq, Phase phase, Ballot ballot, LogValue logValue, EntryStatus status) {}
