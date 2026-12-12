package io.shardbank.driver;

import io.shardbank.client.ShardBankClient;
import io.shardbank.core.config.Config;
import io.shardbank.core.config.ConfigLoader;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/**
 * The CSV harness and admin CLI (ROADMAP 1.8, ARCHITECTURE 21).
 *
 * <pre>
 *   java -jar driver/target/driver.jar --config config/cluster-3x3.yaml
 *        [--csv driver/scenarios/02-cross-shard.csv] [--no-pause] [--client 1]
 * </pre>
 *
 * With --csv it runs the scenario set by set, then stays at a prompt; --no-pause runs every
 * set without stopping and exits. Without --csv it is just the prompt.
 *
 * <p>--client is the client id, 1 by default. Only one driver may use an id at a time:
 * a node keeps one exactly-once session per id.
 */
public final class DriverMain {

    private DriverMain() {}

    public static void main(String[] args) throws IOException {
        String configPath = null;
        String csv = null;
        boolean pause = true;
        int clientId = 1;
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--config" -> configPath = value(args, ++i);
                case "--csv" -> csv = value(args, ++i);
                case "--no-pause" -> pause = false;
                case "--client" -> clientId = Integer.parseInt(value(args, ++i));
                default -> usage("unknown argument " + args[i]);
            }
        }
        if (configPath == null) usage("--config is required");

        PrintStream out = new PrintStream(System.out, true, StandardCharsets.UTF_8);
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        Config config = ConfigLoader.load(Path.of(configPath));
        // Read before connecting anything, so a typo is reported before a single request goes out.
        List<CsvScenario.TestSet> sets = csv == null ? null : CsvScenario.parse(Files.readAllLines(Path.of(csv)), csv);

        out.println("Connecting to " + configPath + " ...");
        long started = System.nanoTime();
        try (ShardBankClient client = new ShardBankClient(config, clientId)) {
            out.printf("Connected in %d ms.%n", (System.nanoTime() - started) / 1_000_000);
            Driver driver = new Driver(client.topology(), Bank.of(client), new HttpAdmin(client.topology()), out);
            out.println("ShardBank driver, client " + clientId + ". Type help for commands.");
            if (sets != null) {
                boolean carryOn = new ScenarioRunner(driver, in, out, pause).run(sets);
                if (!carryOn || !pause) return;
            }
            prompt(driver, in, out);
        } finally {
            out.flush();
            // gRPC's threads must not keep a finished driver alive.
            System.exit(0);
        }
    }

    private static void prompt(Driver driver, BufferedReader in, PrintStream out) throws IOException {
        while (true) {
            out.print("shardbank> ");
            out.flush();
            String line = in.readLine();
            if (line == null) return;
            if (line.isBlank()) continue;
            try {
                if (!driver.execute(Command.parse(line))) return;
            } catch (IllegalArgumentException e) {
                out.println("  " + e.getMessage());
            }
        }
    }

    private static String value(String[] args, int i) {
        if (i >= args.length) usage(args[i - 1] + " needs a value");
        return args[i];
    }

    private static void usage(String problem) {
        System.err.println(problem);
        System.err.println("usage: java -jar driver.jar --config <cluster.yaml> [--csv <scenario.csv>] [--no-pause] [--client <id>]");
        System.exit(2);
    }
}
