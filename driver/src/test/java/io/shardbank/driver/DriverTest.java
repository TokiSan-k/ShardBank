package io.shardbank.driver;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.config.Config;
import io.shardbank.core.op.Balance;
import io.shardbank.core.op.ClientRef;
import io.shardbank.core.op.DepositChecking;
import io.shardbank.core.op.Operation;
import io.shardbank.core.op.WriteCheck;
import io.shardbank.core.topology.Topology;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.AccountState;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.ConsistencyLevel;
import io.shardbank.core.types.message.Outcome;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * ROADMAP 1.8 without a cluster: what the driver sends where, and what it prints. Two
 * clusters - c1 = n1..n3 owning 1..50, c2 = n4..n6 owning 51..100 - behind a fake bank
 * and fake admin ports.
 */
class DriverTest {

    private static final NodeId N1 = new NodeId(1);
    private static final ClusterId C1 = new ClusterId(1);
    private static final ClusterId C2 = new ClusterId(2);

    private final Topology topology = Topology.create(config());
    private final ByteArrayOutputStream printed = new ByteArrayOutputStream();
    private final PrintStream out = new PrintStream(printed, true, StandardCharsets.UTF_8);
    private final List<String> adminCalls = Collections.synchronizedList(new ArrayList<>());
    private Function<String, Admin.Reply> adminAnswers = path -> new Admin.Reply(200, "ok\n");
    private Function<Operation, ClientReply> bankAnswers = op ->
            new ClientReply(new ClientRef(1, 1), Outcome.COMMITTED, new Ballot(1, N1), N1, false);
    private final List<ConsistencyLevel> levelsAsked = new ArrayList<>();

    private final Driver driver = new Driver(topology, new FakeBank(), new FakeAdmin(), out);

    @Test
    @DisplayName("an operation prints its outcome, the balance or penalty, and the leader that answered")
    void submitPrintsTheReply() {
        bankAnswers = op -> op instanceof Balance
                ? new ClientReply(new ClientRef(1, 1), Outcome.COMMITTED, new Ballot(1, N1), N1, false, new AccountState(42, 8, 12))
                : new ClientReply(new ClientRef(1, 2), Outcome.COMMITTED, new Ballot(1, N1), N1, true);

        driver.execute(new Command.Submit(new Balance(42)));
        driver.execute(new Command.Submit(new WriteCheck(42, 25)));

        assertThat(printed()).contains("BAL(42)").contains("S=8 C=12 (20)").contains("leader n1");
        assertThat(printed()).contains("WC(42, 25)").contains("penalty applied");
    }

    @Test
    @DisplayName("6.4: 'level session' makes every BAL after it a SESSION read, printed with the replica that answered and what it had seen")
    void levelSetsTheReadLevel() {
        bankAnswers = op -> new ClientReply(new ClientRef(1, 1), Outcome.COMMITTED, new Ballot(1, N1), N1, false,
                new AccountState(42, 8, 12)).withSeen(ClientReply.seenAt(C1, 17));

        driver.execute(Command.parse("level session"));
        driver.execute(new Command.Submit(new Balance(42)));

        assertThat(levelsAsked).containsExactly(ConsistencyLevel.SESSION);
        assertThat(printed()).contains("BAL reads at SESSION").contains("SESSION read by n2").contains("seen c1@17");
    }

    @Test
    @DisplayName("'level' alone shows the level; an unknown one is refused with the usage")
    void levelParsing() {
        assertThat(Command.parse("level")).isEqualTo(new Command.Level(null));
        assertThat(Command.parse("LEVEL Eventual")).isEqualTo(new Command.Level(ConsistencyLevel.EVENTUAL));
        assertThatThrownBy(() -> Command.parse("level strong")).hasMessageContaining("linearizable|session|eventual");

        driver.execute(Command.parse("level"));
        assertThat(printed()).contains("BAL reads at LINEARIZABLE");
    }

    @Test
    @DisplayName("live nodes: the listed ones are recovered, every other node is failed")
    void liveNodesFailTheRest() {
        driver.setLiveNodes(Set.of(new NodeId(1), new NodeId(2), new NodeId(4), new NodeId(5), new NodeId(6)));

        assertThat(adminCalls).contains("POST n3 /fail", "POST n1 /recover", "POST n6 /recover")
                .hasSize(6).filteredOn(c -> c.endsWith("/fail")).hasSize(1);
        assertThat(printed()).contains("failed: n3");
    }

    @Test
    @DisplayName("empty live nodes means every node is recovered")
    void emptyLiveMeansAll() {
        driver.setLiveNodes(Set.of());

        assertThat(adminCalls).hasSize(6).allMatch(c -> c.endsWith("/recover"));
    }

    @Test
    @DisplayName("PrintBalance asks only the owning cluster's nodes, and shows one that cannot be reached")
    void printBalanceAsksTheOwners() {
        adminAnswers = path -> new Admin.Reply(200, "S=10 C=10 (20)\n");
        driver.execute(new Command.PrintBalance(60));

        assertThat(adminCalls).containsExactlyInAnyOrder(
                "GET n4 /print/balance?account=60", "GET n5 /print/balance?account=60", "GET n6 /print/balance?account=60");
        assertThat(printed()).contains("account 60 (c2)").contains("n4: S=10 C=10 (20)");
    }

    @Test
    @DisplayName("PrintStatus prints one line per cluster: seq numbers are per cluster")
    void printStatusPerCluster() {
        adminAnswers = path -> new Admin.Reply(200, "E\n");
        driver.execute(new Command.PrintStatus(3));

        assertThat(printed()).contains("c1: n1=E  n2=E  n3=E").contains("c2: n4=E  n5=E  n6=E");
    }

    @Test
    @DisplayName("PrintNodes reads role, lastApplied and the failed flag out of /health")
    void printNodesReadsHealth() {
        adminAnswers = path -> new Admin.Reply(200,
                "{\"node\":\"n1\",\"role\":\"leader\",\"failed\":true,\"lastAppliedSeq\":12}");
        driver.execute(new Command.PrintNodes());

        assertThat(printed()).contains("leader").contains("lastApplied=12").contains("FAILED");
    }

    @Test
    @DisplayName("between sets: Enter runs, s skips, a command runs and asks again, q stops")
    void runnerPrompts() {
        List<CsvScenario.TestSet> sets = CsvScenario.parse(List.of(
                "1,DEP(1, 1)", "2,DEP(2, 2)", "3,DEP(3, 3)"), "t.csv");
        List<Operation> sent = new ArrayList<>();
        bankAnswers = op -> {
            sent.add(op);
            return new ClientReply(new ClientRef(1, 1), Outcome.COMMITTED, new Ballot(1, N1), N1, false);
        };
        BufferedReader typed = new BufferedReader(new StringReader("s\nPrintNodes\n\nq\n"));

        boolean finished = new ScenarioRunner(driver, typed, out, true).run(sets);

        assertThat(finished).isFalse();
        assertThat(sent).containsExactly(new DepositChecking(2, 2));
        assertThat(adminCalls).anyMatch(c -> c.endsWith("/health"));
    }

    @Test
    @DisplayName("--no-pause runs every set, each after setting its live nodes")
    void runnerWithoutPause() {
        List<CsvScenario.TestSet> sets = CsvScenario.parse(List.of("1,DEP(1, 1),[n1, n2, n4, n5]", "2,DEP(2, 2)"), "t.csv");

        boolean finished = new ScenarioRunner(driver, new BufferedReader(new StringReader("")), out, false).run(sets);

        assertThat(finished).isTrue();
        assertThat(adminCalls).contains("POST n3 /fail", "POST n6 /fail", "POST n3 /recover");
        assertThat(printed()).contains("DEP(1, 1)").contains("DEP(2, 2)");
    }

    // ---- harness ----------------------------------------------------------------

    private String printed() {
        return printed.toString(StandardCharsets.UTF_8);
    }

    private final class FakeBank implements Bank {
        @Override public ClientReply submit(Operation op, ConsistencyLevel level) {
            levelsAsked.add(level);
            return bankAnswers.apply(op);
        }

        @Override public ClusterId ownerOf(int account) {
            if (account < 1 || account > 100) throw new IllegalArgumentException("no account " + account);
            return account <= 50 ? C1 : C2;
        }

        @Override public Optional<NodeId> lastAnsweredBy() {
            return Optional.of(new NodeId(2));
        }
    }

    private final class FakeAdmin implements Admin {
        @Override public Reply get(NodeId node, String path) {
            adminCalls.add("GET " + node + " " + path);
            return adminAnswers.apply(path);
        }

        @Override public Reply post(NodeId node, String path) {
            adminCalls.add("POST " + node + " " + path);
            return adminAnswers.apply(path);
        }
    }

    private static Config config() {
        List<Config.NodeConfig> nodes = new ArrayList<>();
        for (int i = 1; i <= 6; i++) {
            nodes.add(new Config.NodeConfig(new NodeId(i), new ClusterId((i - 1) / 3 + 1), "127.0.0.1", 9000 + i, 9100 + i));
        }
        return new Config(
                new Config.SystemConfig(1, 2, 3, 100, 10, 10, 1),
                new Config.TimeoutConfig(250, 1000, 150, 5000, 2000, 500, 200),
                new Config.StorageConfig("memory", "./data", "NORMAL", 64, 500),
                new Config.ConsensusConfig(256, 32, 100),
                nodes,
                new Config.ShardMapConfig(1L, List.of(new Config.RangeConfig(1, 50, C1),
                        new Config.RangeConfig(51, 100, C2)), Map.of()));
    }
}
