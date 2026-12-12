package io.shardbank.core.op;

/**
 * One account's share of a decided state change.
 *
 * absolute = false means add the two numbers to the current balances.
 * absolute = true  means set the balances to the two numbers.
 *
 * AMALGAMATE needs the absolute form: encoding "zero N1" as "subtract what I
 * believe is there" would, on replay against a diverged replica, produce a
 * negative balance instead of a zero, turning a loud bug into a silent one
 * (architecture 11.5).
 *
 * The two apply methods are the only definition of what absolute means. The
 * execution engine, the invariant checker for I10 and the differential test at
 * milestone 4 all call them, so they cannot drift apart.
 */
public record AccountDelta(int accountId, long dSavings, long dChecking, boolean absolute) {

    public static AccountDelta add(int accountId, long dSavings, long dChecking) {
        return new AccountDelta(accountId, dSavings, dChecking, false);
    }

    public static AccountDelta set(int accountId, long savings, long checking) {
        return new AccountDelta(accountId, savings, checking, true);
    }

    public long applyToSavings(long current)  { return absolute ? dSavings  : current + dSavings; }
    public long applyToChecking(long current) { return absolute ? dChecking : current + dChecking; }
}