package io.shardbank.bench;

import io.shardbank.core.op.TxnType;
import org.yaml.snakeyaml.Yaml;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.SplittableRandom;
import java.util.StringJoiner;

/**
 * A named operation mix (ARCHITECTURE 20, config/mixes.yaml): what share of the requests
 * is each of the six operations, in percent. Decides only WHICH operation comes next -
 * which accounts it touches is {@link AccountPicker}'s job, and whether a two-account one
 * crosses shards is {@link Workload}'s.
 *
 * @param weights every client operation, in percent, summing to 100
 */
public record MixProfile(String name, Map<TxnType, Integer> weights) {

    /**
     * The six client operations in the order of ARCHITECTURE 20's table, with the spelling
     * the CSV harness uses (OperationText). Also the order {@link #pick} walks, so a seed
     * means the same stream on every machine.
     */
    static final List<TxnType> OPERATIONS = List.of(TxnType.BALANCE, TxnType.DEPOSIT_CHECKING,
            TxnType.WRITE_CHECK, TxnType.SEND_PAYMENT, TxnType.AMALGAMATE, TxnType.TRANSACT_SAVINGS);
    private static final List<String> CODES = List.of("BAL", "DEP", "WC", "SP", "AMG", "TS");

    public MixProfile {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(weights, "weights");
        if (name.isBlank()) throw new IllegalArgumentException("a mix needs a name");
        EnumMap<TxnType, Integer> copy = new EnumMap<>(TxnType.class);
        int sum = 0;
        for (TxnType type : OPERATIONS) {
            Integer w = weights.get(type);
            if (w == null) {
                throw new IllegalArgumentException(name + ": no share for " + code(type)
                        + " - give every operation one, 0 included");
            }
            if (w < 0) throw new IllegalArgumentException(name + ": " + code(type) + " is negative: " + w);
            copy.put(type, w);
            sum += w;
        }
        for (TxnType type : weights.keySet()) {
            if (!OPERATIONS.contains(type)) {
                throw new IllegalArgumentException(name + ": " + type + " is not a client operation");
            }
        }
        if (sum != 100) throw new IllegalArgumentException(name + ": shares sum to " + sum + ", not 100");
        weights = Collections.unmodifiableMap(copy);
    }

    /** The next operation type: one draw, {@code type} with probability weight(type) / 100. */
    public TxnType pick(SplittableRandom random) {
        int roll = random.nextInt(100);
        for (TxnType type : OPERATIONS) {
            roll -= weights.get(type);
            if (roll < 0) return type;
        }
        throw new AssertionError("shares of " + name + " sum to 100");
    }

    public int weight(TxnType type) {
        return weights.getOrDefault(type, 0);
    }

    /** Whether this mix ever sends {@code type}. */
    public boolean sends(TxnType type) {
        return weight(type) > 0;
    }

    /**
     * P(an operation has two accounts), in percent: the FIRST factor of the cross-shard
     * fraction (ARCHITECTURE 16). The second is remotePartnerProbability.
     */
    public int twoAccountPercent() {
        return weight(TxnType.SEND_PAYMENT) + weight(TxnType.AMALGAMATE);
    }

    /** "BAL 20 DEP 20 WC 20 SP 20 AMG 20 TS 0": the six numbers a result must carry. */
    public String shares() {
        StringJoiner out = new StringJoiner(" ");
        for (TxnType type : OPERATIONS) out.add(code(type) + " " + weight(type));
        return out.toString();
    }

    static String code(TxnType type) {
        int i = OPERATIONS.indexOf(type);
        return i < 0 ? type.name() : CODES.get(i);
    }

    // ---- config/mixes.yaml ------------------------------------------------------------

    /** Every profile in {@code file}, in file order. */
    public static Map<String, MixProfile> load(Path file) {
        try {
            return parse(Files.readString(file), file.toString());
        } catch (IOException e) {
            throw new IllegalArgumentException("cannot read mixes from " + file, e);
        }
    }

    /**
     * A mapping of profile name to {BAL: n, DEP: n, WC: n, SP: n, AMG: n, TS: n}. Every share
     * is a whole number, and all six are required: like system.enableTransactSavings, a
     * profile that never mentions an operation is one nobody has decided about.
     */
    static Map<String, MixProfile> parse(String yaml, String source) {
        Object raw = new Yaml().load(yaml);
        if (!(raw instanceof Map<?, ?> root) || root.isEmpty()) {
            throw new IllegalArgumentException(source + ": no profiles");
        }
        Map<String, MixProfile> out = new LinkedHashMap<>();
        for (Map.Entry<?, ?> e : root.entrySet()) {
            String name = String.valueOf(e.getKey());
            if (!(e.getValue() instanceof Map<?, ?> shares)) {
                throw new IllegalArgumentException(source + ": " + name + " must map BAL, DEP, WC, SP, AMG, TS to shares");
            }
            Map<TxnType, Integer> weights = new EnumMap<>(TxnType.class);
            for (Map.Entry<?, ?> s : shares.entrySet()) {
                String code = String.valueOf(s.getKey());
                int i = CODES.indexOf(code);
                if (i < 0) {
                    throw new IllegalArgumentException(source + ": " + name + ": unknown operation " + code
                            + " (expected BAL, DEP, WC, SP, AMG or TS)");
                }
                if (!(s.getValue() instanceof Integer share)) {
                    throw new IllegalArgumentException(source + ": " + name + ": " + code
                            + " must be a whole percent, got " + s.getValue());
                }
                weights.put(OPERATIONS.get(i), share);
            }
            try {
                out.put(name, new MixProfile(name, weights));
            } catch (IllegalArgumentException bad) {
                throw new IllegalArgumentException(source + ": " + bad.getMessage(), bad);
            }
        }
        return Collections.unmodifiableMap(out);
    }
}
