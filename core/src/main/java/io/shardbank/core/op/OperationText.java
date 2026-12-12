package io.shardbank.core.op;

import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The CSV harness's spelling of an operation (ARCHITECTURE 21): BAL(n), DEP(n, v),
 * WC(n, v), SP(n1, n2, v), AMG(n1, n2), TS(n, v).
 *
 * <p>One class for both directions, so that what PrintLog shows can be pasted back into a
 * scenario file. The driver parses with it and the node's PrintLog formats with it.
 * F(ni) and R(ni) are harness commands, not operations, and are the driver's to parse.
 */
public final class OperationText {

    private static final Pattern SHAPE = Pattern.compile("\\s*([A-Za-z]+)\\s*\\(([^)]*)\\)\\s*");

    private OperationText() {}

    public static String format(Operation op) {
        return switch (op) {
            case Balance o         -> "BAL(" + o.n() + ")";
            case DepositChecking o -> "DEP(" + o.n() + ", " + o.v() + ")";
            case WriteCheck o      -> "WC(" + o.n() + ", " + o.v() + ")";
            case TransactSavings o -> "TS(" + o.n() + ", " + o.v() + ")";
            case SendPayment o     -> "SP(" + o.n1() + ", " + o.n2() + ", " + o.v() + ")";
            case Amalgamate o      -> "AMG(" + o.n1() + ", " + o.n2() + ")";
        };
    }

    /**
     * Case and spacing do not matter. Only the shape is checked here: whether an account
     * exists or an amount is allowed is the leader's call, and the harness must be able to
     * send it a bad one on purpose.
     *
     * @throws IllegalArgumentException if {@code text} is not one of the six shapes
     */
    public static Operation parse(String text) {
        Matcher m = SHAPE.matcher(text);
        if (!m.matches()) {
            throw new IllegalArgumentException("not an operation: '" + text + "'");
        }
        String name = m.group(1).toUpperCase(Locale.ROOT);
        long[] args = arguments(m.group(2), text);
        return switch (name) {
            case "BAL" -> new Balance(account(args, 1, text));
            case "DEP" -> new DepositChecking(account(args, 2, text), args[1]);
            case "WC"  -> new WriteCheck(account(args, 2, text), args[1]);
            case "TS"  -> new TransactSavings(account(args, 2, text), args[1]);
            case "SP"  -> new SendPayment(account(args, 3, text), toInt(args[1], text), args[2]);
            case "AMG" -> new Amalgamate(account(args, 2, text), toInt(args[1], text));
            default -> throw new IllegalArgumentException("unknown operation '" + m.group(1)
                    + "' in '" + text + "' (expected BAL, DEP, WC, TS, SP or AMG)");
        };
    }

    private static long[] arguments(String inside, String text) {
        if (inside.isBlank()) return new long[0];
        String[] parts = inside.split(",");
        long[] out = new long[parts.length];
        for (int i = 0; i < parts.length; i++) {
            try {
                out[i] = Long.parseLong(parts[i].trim());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("argument " + (i + 1) + " of '" + text.trim()
                        + "' is not a whole number: '" + parts[i].trim() + "'");
            }
        }
        return out;
    }

    /** Checks the argument count and returns the first, which is always an account. */
    private static int account(long[] args, int expected, String text) {
        if (args.length != expected) {
            throw new IllegalArgumentException("'" + text.trim() + "' takes " + expected
                    + " argument" + (expected == 1 ? "" : "s") + ", not " + args.length);
        }
        return toInt(args[0], text);
    }

    private static int toInt(long value, String text) {
        if (value < Integer.MIN_VALUE || value > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("account id out of range in '" + text.trim() + "': " + value);
        }
        return (int) value;
    }
}
