package io.shardbank.driver;

import io.shardbank.core.op.Balance;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.SendPayment;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** ROADMAP 1.8: the CSV harness format of ARCHITECTURE 21, and every command the driver takes. */
class CsvScenarioTest {

    private static final NodeId N1 = new NodeId(1);
    private static final NodeId N2 = new NodeId(2);

    @Test
    @DisplayName("a set's first row carries its number and live nodes; the rows after it continue the set")
    void setsAndContinuations() {
        List<CsvScenario.TestSet> sets = CsvScenario.parse(List.of(
                "# a comment line",
                "set,command,liveNodes",
                "1,DEP(42, 5),[n1, n2]   # C=15",
                " ,BAL(42)",
                "",
                "2,\"SP(42, 4001, 3)\""), "t.csv");

        assertThat(sets).hasSize(2);
        assertThat(sets.get(0).number()).isEqualTo(1);
        assertThat(sets.get(0).liveNodes()).containsExactly(N1, N2);
        assertThat(sets.get(0).steps()).extracting(CsvScenario.Step::command).containsExactly(
                new Command.Submit(new DepositChecking(42, 5)), new Command.Submit(new Balance(42)));
        assertThat(sets.get(0).steps()).extracting(CsvScenario.Step::line).containsExactly(3, 4);
        assertThat(sets.get(1).liveNodes()).as("blank: every node").isEmpty();
        assertThat(sets.get(1).steps().getFirst().command()).isEqualTo(new Command.Submit(new SendPayment(42, 4001, 3)));
    }

    @Test
    @DisplayName("commas inside ( ) and [ ] do not split cells, and # inside them is not a comment")
    void cellsRespectBrackets() {
        assertThat(CsvScenario.cells("1,SP(1, 2, 3),[n1, n2] # trailing")).containsExactly("1", "SP(1, 2, 3)", "[n1, n2]");
        assertThat(CsvScenario.cells(" ,\"a,b\"")).containsExactly("", "a,b");
        assertThat(CsvScenario.cells("1,BAL(1),")).containsExactly("1", "BAL(1)");
    }

    @Test
    @DisplayName("a mistake is reported with its file and line before anything runs")
    void errorsNameTheLine() {
        assertThatThrownBy(() -> CsvScenario.parse(List.of("1,BAL(1)", " ,XFER(1, 2)"), "bad.csv"))
                .hasMessageContaining("bad.csv line 2").hasMessageContaining("XFER");
        assertThatThrownBy(() -> CsvScenario.parse(List.of(" ,BAL(1)"), "bad.csv"))
                .hasMessageContaining("line 1").hasMessageContaining("before any set number");
        assertThatThrownBy(() -> CsvScenario.parse(List.of("1,BAL(1)", " ,BAL(2),[n1]"), "bad.csv"))
                .hasMessageContaining("line 2").hasMessageContaining("first row only");
        assertThatThrownBy(() -> CsvScenario.parse(List.of("# nothing"), "empty.csv"))
                .hasMessageContaining("no sets");
    }

    @Test
    @DisplayName("every shipped scenario file parses")
    void shippedScenariosParse() throws IOException {
        List<Path> files;
        try (Stream<Path> list = Files.list(Path.of("scenarios"))) {
            files = list.filter(p -> p.toString().endsWith(".csv")).sorted().toList();
        }
        assertThat(files).isNotEmpty();
        for (Path file : files) {
            assertThat(CsvScenario.parse(Files.readAllLines(file), file.toString())).as(file.toString()).isNotEmpty();
        }
    }

    @Test
    @DisplayName("the driver's own commands parse, in any case, and operations fall through to OperationText")
    void commands() {
        assertThat(Command.parse("printbalance 42")).isEqualTo(new Command.PrintBalance(42));
        assertThat(Command.parse("PrintDB")).isEqualTo(new Command.PrintDb(null));
        assertThat(Command.parse("PrintDB all")).isEqualTo(new Command.PrintDb(null));
        assertThat(Command.parse("PrintDB c2")).isEqualTo(new Command.PrintDb(new ClusterId(2)));
        assertThat(Command.parse("PrintLog N4")).isEqualTo(new Command.PrintLog(new NodeId(4)));
        assertThat(Command.parse("PrintStatus 7")).isEqualTo(new Command.PrintStatus(7));
        assertThat(Command.parse("F(n2)")).isEqualTo(new Command.Fail(N2));
        assertThat(Command.parse(" r( N2 ) ")).isEqualTo(new Command.Recover(N2));
        assertThat(Command.parse("quit")).isEqualTo(new Command.Quit());
        assertThat(Command.parse("dep(1, 2)")).isEqualTo(new Command.Submit(new DepositChecking(1, 2)));
        assertThatThrownBy(() -> Command.parse("PrintBalance")).hasMessageContaining("usage");
        assertThatThrownBy(() -> Command.parse("PrintStatus x")).hasMessageContaining("not a number");
    }

    @Test
    @DisplayName("live nodes parse with or without brackets")
    void liveNodes() {
        assertThat(CsvScenario.parseLive("[n1, n2]")).isEqualTo(Set.of(N1, N2));
        assertThat(CsvScenario.parseLive("n2 n1")).isEqualTo(Set.of(N1, N2));
        assertThat(CsvScenario.parseLive("")).isEmpty();
    }
}
