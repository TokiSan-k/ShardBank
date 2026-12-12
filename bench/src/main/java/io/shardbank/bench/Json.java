package io.shardbank.bench;

import java.util.List;
import java.util.Map;

/**
 * Just enough JSON to write a result file (ROADMAP 7.5): maps, lists, strings, whole and
 * decimal numbers, booleans and null, indented two spaces. Written by hand like
 * NodeStatus.toJson: nothing in Java reads these files back - scripts/plot.py does - so a
 * parser would be a dependency for nothing.
 *
 * <p>A map keeps its own order (pass a LinkedHashMap), so the file reads top-down in the order
 * the writer chose. A decimal that is not finite becomes null: JSON has no NaN.
 */
final class Json {

    private static final String INDENT = "  ";

    private Json() {}

    static String write(Object value) {
        StringBuilder out = new StringBuilder();
        write(out, value, 0);
        return out.append('\n').toString();
    }

    private static void write(StringBuilder out, Object value, int depth) {
        switch (value) {
            case null -> out.append("null");
            case String s -> string(out, s);
            case Boolean b -> out.append(b);
            case Integer i -> out.append(i);
            case Long l -> out.append(l);
            case Double d -> decimal(out, d);
            case Map<?, ?> map -> object(out, map, depth);
            case List<?> list -> array(out, list, depth);
            default -> throw new IllegalArgumentException("no JSON for a " + value.getClass().getName());
        }
    }

    private static void object(StringBuilder out, Map<?, ?> map, int depth) {
        if (map.isEmpty()) {
            out.append("{}");
            return;
        }
        out.append('{');
        boolean first = true;
        for (Map.Entry<?, ?> e : map.entrySet()) {
            if (!first) out.append(',');
            first = false;
            newline(out, depth + 1);
            string(out, String.valueOf(e.getKey()));
            out.append(": ");
            write(out, e.getValue(), depth + 1);
        }
        newline(out, depth);
        out.append('}');
    }

    /** A list of plain values stays on one line; a list holding maps or lists gets one per line. */
    private static void array(StringBuilder out, List<?> list, int depth) {
        boolean flat = list.stream().noneMatch(v -> v instanceof Map<?, ?> || v instanceof List<?>);
        out.append('[');
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) out.append(flat ? ", " : ",");
            if (!flat) newline(out, depth + 1);
            write(out, list.get(i), depth + 1);
        }
        if (!flat && !list.isEmpty()) newline(out, depth);
        out.append(']');
    }

    private static void decimal(StringBuilder out, double d) {
        if (!Double.isFinite(d)) {
            out.append("null");
        } else if (d == Math.rint(d) && Math.abs(d) < 1e15) {
            out.append((long) d);
        } else {
            // Double.toString is valid JSON, exponent included ("1.0E-4").
            out.append(d);
        }
    }

    private static void string(StringBuilder out, String s) {
        out.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 0x20) out.append(String.format("\\u%04x", (int) c));
                    else out.append(c);
                }
            }
        }
        out.append('"');
    }

    private static void newline(StringBuilder out, int depth) {
        out.append('\n');
        out.append(INDENT.repeat(depth));
    }
}
