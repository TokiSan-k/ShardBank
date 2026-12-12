package io.shardbank.core.op;

/**
 * Stored as text in paxos_log_keys.mode. SHARED is unused by the default
 * operation set (no operation takes a shared lock, and BALANCE takes none at
 * all) but the column exists and stretch goal S4b needs the value.
 */
public enum LockMode {
    SHARED("S"),
    EXCLUSIVE("X");

    private final String code;

    LockMode(String code) { this.code = code; }

    public String code() { return code; }

    public static LockMode fromCode(String code) {
        for (LockMode m : values()) {
            if (m.code.equals(code)) return m;
        }
        throw new IllegalArgumentException("unknown lock mode code: " + code);
    }
}