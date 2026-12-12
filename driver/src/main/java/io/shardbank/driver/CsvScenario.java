package io.shardbank.driver;

import io.shardbank.core.types.id.NodeId;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.TreeSet;

/**
 * The CSV test harness format (ARCHITECTURE 21): rows of {@code setNumber, command, liveNodes}.
 *
 * <pre>
 *   # what this scenario proves                     a comment, anywhere outside ( ) [ ] " "
 *   set,command,liveNodes                           an optional header
 *   1,DEP(42, 5),[n1, n2, n3, n4, n5, n6]           a set's first row: its number and live nodes
 *    ,BAL(42)                       # C=15          the same set: no number, no live nodes
 *   2,F(n2)                                         blank live nodes: every node is live
 * </pre>
 *
 * Commas inside ( ) or [ ] do not split cells, so {@code DEP(42, 5)} needs no quotes;
 * quoted cells work too. Every command is parsed when the file is read, so a typo in set 9
 * is reported before set 1 runs.
 */
final class CsvScenario {

    /** One row's command and where it came from, for error messages. */
    record Step(int line, Command command) { }

    /** liveNodes empty means every node in the topology. */
    record TestSet(int number, Set<NodeId> liveNodes, List<Step> steps, int line) { }

    private CsvScenario() {}

    /** @throws IllegalArgumentException naming {@code source} and the line */
    static List<TestSet> parse(List<String> lines, String source) {
        List<TestSet> sets = new ArrayList<>();
        int number = 0;
        Set<NodeId> live = Set.of();
        List<Step> steps = null;
        int setLine = 0;
        boolean sawData = false;
        for (int i = 0; i < lines.size(); i++) {
            int lineNo = i + 1;
            List<String> cells = cells(lines.get(i));
            if (cells.stream().allMatch(String::isEmpty)) continue;      // blank or comment only
            try {
                if (cells.size() > 3) {
                    throw new IllegalArgumentException("expected setNumber, command, liveNodes - found "
                            + cells.size() + " cells");
                }
                String setCell = cells.get(0);
                String commandCell = cells.size() > 1 ? cells.get(1) : "";
                String liveCell = cells.size() > 2 ? cells.get(2) : "";
                if (!sawData && !setCell.isEmpty() && !Character.isDigit(setCell.charAt(0))) {
                    sawData = true;     // a header row: set,command,liveNodes
                    continue;
                }
                sawData = true;
                if (!setCell.isEmpty()) {
                    if (steps != null) sets.add(new TestSet(number, live, List.copyOf(steps), setLine));
                    number = parseSetNumber(setCell);
                    live = parseLive(liveCell);
                    steps = new ArrayList<>();
                    setLine = lineNo;
                } else {
                    if (steps == null) throw new IllegalArgumentException("a command before any set number");
                    if (!liveCell.isEmpty()) {
                        throw new IllegalArgumentException("liveNodes goes on a set's first row only");
                    }
                }
                if (!commandCell.isEmpty()) {
                    steps.add(new Step(lineNo, Command.parse(commandCell)));
                }
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException(source + " line " + lineNo + ": " + e.getMessage(), e);
            }
        }
        if (steps != null) sets.add(new TestSet(number, live, List.copyOf(steps), setLine));
        if (sets.isEmpty()) throw new IllegalArgumentException(source + ": no sets in the file");
        return List.copyOf(sets);
    }

    private static int parseSetNumber(String cell) {
        try {
            return Integer.parseInt(cell);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("set number '" + cell + "' is not a number");
        }
    }

    /** "[n1, n2, n3]", with or without the brackets. Empty means every node. */
    static Set<NodeId> parseLive(String cell) {
        String inside = cell.strip();
        if (inside.startsWith("[")) inside = inside.substring(1);
        if (inside.endsWith("]")) inside = inside.substring(0, inside.length() - 1);
        Set<NodeId> live = new TreeSet<>();
        for (String part : inside.split("[,\\s]+")) {
            if (!part.isEmpty()) live.add(NodeId.parse(part.toLowerCase(Locale.ROOT)));
        }
        return Collections.unmodifiableSet(live);
    }

    /**
     * Splits one row into trimmed cells. A comma splits only outside quotes, parentheses and
     * brackets; a # in the same places starts a comment that runs to the end of the line.
     */
    static List<String> cells(String line) {
        List<String> cells = new ArrayList<>();
        StringBuilder cell = new StringBuilder();
        boolean quoted = false;
        int depth = 0;
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (quoted) {
                if (c == '"' && i + 1 < line.length() && line.charAt(i + 1) == '"') {
                    cell.append('"');
                    i++;
                } else if (c == '"') {
                    quoted = false;
                } else {
                    cell.append(c);
                }
                continue;
            }
            switch (c) {
                case '"' -> quoted = true;
                case '(', '[' -> {
                    depth++;
                    cell.append(c);
                }
                case ')', ']' -> {
                    depth = Math.max(0, depth - 1);
                    cell.append(c);
                }
                case ',' -> {
                    if (depth > 0) {
                        cell.append(c);
                    } else {
                        cells.add(cell.toString().strip());
                        cell.setLength(0);
                    }
                }
                case '#' -> {
                    if (depth > 0) {
                        cell.append(c);
                    } else {
                        i = line.length();      // the rest is a comment
                    }
                }
                default -> cell.append(c);
            }
        }
        cells.add(cell.toString().strip());
        // Trailing empty cells (a row like "1,BAL(1),") say nothing.
        while (cells.size() > 1 && cells.getLast().isEmpty()) cells.removeLast();
        return cells;
    }
}
