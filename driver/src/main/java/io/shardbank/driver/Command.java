package io.shardbank.driver;

import io.shardbank.core.op.Operation;
import io.shardbank.core.op.OperationText;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.message.ConsistencyLevel;

import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Everything the driver understands (ARCHITECTURE 21), from the prompt or a CSV row.
 * Case does not matter anywhere.
 *
 * <pre>
 *   BAL(n)  DEP(n, v)  WC(n, v)  SP(n1, n2, v)  AMG(n1, n2)  TS(n, v)   an operation
 *   F(n2)  R(n2)                                                    fail / recover a node
 *   level [linearizable|session|eventual]                           how fresh BAL must be
 *   PrintBalance 42   PrintDB [c1|all]   PrintLog n4   PrintStatus 7   PrintNodes
 *   help   quit
 * </pre>
 */
sealed interface Command {

    record Submit(Operation op) implements Command { }

    /** ROADMAP 6.4: the level every BAL from here on asks for. {@code level} null means "show it". */
    record Level(ConsistencyLevel level) implements Command { }

    record Fail(NodeId node) implements Command { }

    record Recover(NodeId node) implements Command { }

    record PrintBalance(int account) implements Command { }

    /** {@code cluster} null means every cluster. */
    record PrintDb(ClusterId cluster) implements Command { }

    record PrintLog(NodeId node) implements Command { }

    record PrintStatus(long seq) implements Command { }

    record PrintNodes() implements Command { }

    record Help() implements Command { }

    record Quit() implements Command { }

    Pattern FAIL_OR_RECOVER = Pattern.compile("\\s*([FfRr])\\s*\\(\\s*([Nn]\\d+)\\s*\\)\\s*");

    /** @throws IllegalArgumentException with a message fit to show the person who typed it */
    static Command parse(String text) {
        String trimmed = text.trim();
        if (trimmed.isEmpty()) throw new IllegalArgumentException("empty command");
        String[] words = trimmed.split("\\s+");
        String head = words[0].toLowerCase(Locale.ROOT);
        switch (head) {
            case "printbalance" -> {
                return new PrintBalance(Math.toIntExact(number(words, "PrintBalance <account>")));
            }
            case "printdb" -> {
                if (words.length == 1 || words[1].equalsIgnoreCase("all")) return new PrintDb(null);
                return new PrintDb(ClusterId.parse(words[1].toLowerCase(Locale.ROOT)));
            }
            case "printlog" -> {
                if (words.length != 2) throw new IllegalArgumentException("usage: PrintLog <node>, e.g. PrintLog n4");
                return new PrintLog(NodeId.parse(words[1].toLowerCase(Locale.ROOT)));
            }
            case "printstatus" -> {
                return new PrintStatus(number(words, "PrintStatus <seq>"));
            }
            case "printnodes" -> {
                return new PrintNodes();
            }
            case "level" -> {
                return level(words);
            }
            case "help", "?" -> {
                return new Help();
            }
            case "quit", "exit", "q" -> {
                return new Quit();
            }
            default -> { }
        }
        Matcher fr = FAIL_OR_RECOVER.matcher(trimmed);
        if (fr.matches()) {
            NodeId node = NodeId.parse(fr.group(2).toLowerCase(Locale.ROOT));
            return fr.group(1).equalsIgnoreCase("F") ? new Fail(node) : new Recover(node);
        }
        return new Submit(OperationText.parse(trimmed));
    }

    private static Level level(String[] words) {
        String usage = "usage: level [linearizable|session|eventual]";
        if (words.length == 1) return new Level(null);
        if (words.length != 2) throw new IllegalArgumentException(usage);
        try {
            return new Level(ConsistencyLevel.valueOf(words[1].toUpperCase(Locale.ROOT)));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(usage + " - '" + words[1] + "' is not a level");
        }
    }

    private static long number(String[] words, String usage) {
        if (words.length != 2) throw new IllegalArgumentException("usage: " + usage);
        try {
            return Long.parseLong(words[1]);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("usage: " + usage + " - '" + words[1] + "' is not a number");
        }
    }

    String HELP = """
              Operations (sent to the owning cluster; the reply is printed):
                BAL(n)  DEP(n, v)  WC(n, v)  SP(n1, n2, v)  AMG(n1, n2)
                TS(n, v)              savings += v (v may be negative); refused unless the
                                      cluster's config sets system.enableTransactSavings
              Reads:
                level                 show the level BAL asks for
                level session         set it: linearizable (the leader, the default),
                                      session (any replica that has your writes) or
                                      eventual (any replica, at once, maybe stale)
              Nodes:
                F(n2)  R(n2)          fail (act disconnected) / recover a node
                PrintNodes            role, lastApplied and failed flag of every node
              Database (read from every node's admin port):
                PrintBalance 42       both balances of account 42 on every node of its cluster
                PrintDB [c1|all]      accounts that differ from their seed, and the fee ledger
                PrintLog n4           one node's Paxos log
                PrintStatus 7         seq 7 on every node: A(ccepted) C(ommitted) E(xecuted) X(none)
              help, quit
            """;
}
