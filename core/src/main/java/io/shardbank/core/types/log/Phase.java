package io.shardbank.core.types.log;

public enum Phase {
    SINGLE('N'),
    PREPARE('P'),
    COMMIT('C'),
    ABORT('A');

    private final char code;
    Phase(char code) { this.code = code; }

    public char code() { return code; }

    public static Phase fromCode(char c) {
        return switch (c) {
            case 'N' -> SINGLE;
            case 'P' -> PREPARE;
            case 'C' -> COMMIT;
            case 'A' -> ABORT;
            default -> throw new IllegalArgumentException("bad phase code: " + c);
        };
    }
}