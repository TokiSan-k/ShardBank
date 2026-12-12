package io.shardbank.driver;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * Runs a CSV scenario one set at a time (ARCHITECTURE 21): before each set it can stop and
 * let you run it, skip it, quit, or look around with any command first. Then it makes the
 * set's live nodes the only live ones and runs its commands in order, each waiting for its
 * reply before the next.
 *
 * <p>Sets are not flushed in between: state carries over from one set to the next, and from
 * one run to the next. Restart the cluster for a clean start.
 */
final class ScenarioRunner {

    private enum Choice { RUN, SKIP, QUIT }

    private final Driver driver;
    private final BufferedReader in;
    private final PrintStream out;
    private final boolean pause;

    ScenarioRunner(Driver driver, BufferedReader in, PrintStream out, boolean pause) {
        this.driver = Objects.requireNonNull(driver, "driver");
        this.in = Objects.requireNonNull(in, "in");
        this.out = Objects.requireNonNull(out, "out");
        this.pause = pause;
    }

    /** @return false if it stopped because of a quit */
    boolean run(List<CsvScenario.TestSet> sets) {
        for (CsvScenario.TestSet set : sets) {
            out.println();
            out.println("=== Set " + set.number() + " (line " + set.line() + "): " + set.steps().size()
                    + " command(s), live " + (set.liveNodes().isEmpty() ? "all"
                    : set.liveNodes().stream().map(Object::toString).collect(Collectors.joining(" "))));
            if (pause) {
                Choice choice = ask();
                if (choice == Choice.QUIT) return false;
                if (choice == Choice.SKIP) {
                    out.println("  skipped");
                    continue;
                }
            }
            driver.setLiveNodes(set.liveNodes());
            for (CsvScenario.Step step : set.steps()) {
                if (!driver.execute(step.command())) return false;
            }
        }
        out.println();
        out.println("=== Done: " + sets.size() + " set(s). Nothing was flushed - restart the cluster for a clean state.");
        return true;
    }

    private Choice ask() {
        while (true) {
            out.print("Enter = run, s = skip, q = quit, or any command (PrintDB, PrintNodes, help): ");
            out.flush();
            String line = readLine();
            if (line == null) return Choice.QUIT;
            line = line.strip();
            if (line.isEmpty()) return Choice.RUN;
            if (line.equalsIgnoreCase("s")) return Choice.SKIP;
            try {
                if (!driver.execute(Command.parse(line))) return Choice.QUIT;
            } catch (IllegalArgumentException e) {
                out.println("  " + e.getMessage());
            }
        }
    }

    private String readLine() {
        try {
            return in.readLine();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
