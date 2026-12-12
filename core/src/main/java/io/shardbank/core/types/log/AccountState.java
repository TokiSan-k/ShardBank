package io.shardbank.core.types.log;

public record AccountState(int accountId, long savings, long checking) {}