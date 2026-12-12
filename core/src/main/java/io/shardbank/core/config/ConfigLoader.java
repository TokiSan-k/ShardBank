package io.shardbank.core.config;

import io.shardbank.core.exception.ConfigException;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import org.yaml.snakeyaml.Yaml;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

public final class ConfigLoader {
    private ConfigLoader(){}

    public static Config load(Path path){
        try(InputStream in = Files.newInputStream(path)){
            Object raw = new Yaml().load(in);
            if(!(raw instanceof Map<?,?> m)){
                throw new ConfigException("No mapping in file");
            }
            return parse(asMap(m), path.toString());
        } catch (IOException ex){
            throw new ConfigException("Cannot read config at path: "+ path, ex);
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object o) {
        if (!(o instanceof Map<?, ?> m)) throw new ConfigException("expected a mapping, got: " + o);
        return (Map<String, Object>) m;
    }

    private static Map<String, Object> section(Map<String, Object> parent, String key) {
        Object v = parent.get(key);
        if (v == null) throw new ConfigException("missing section: " + key);
        return asMap(v);
    }

    private static List<Object> list(Map<String, Object> parent, String key) {
        Object v = parent.get(key);
        if (v == null) throw new ConfigException("missing list: " + key);
        if (!(v instanceof List<?> l)) throw new ConfigException(key + " must be a list");
        return (List<Object>) l;
    }

    private static int reqInt(Map<String, Object> m, String key) {
        Object v = m.get(key);
        if (v == null) throw new ConfigException("missing key: " + key);
        if (!(v instanceof Number n)) throw new ConfigException(key + " must be a number, got: " + v);
        return n.intValue();
    }

    private static long reqLong(Map<String, Object> m, String key) {
        Object v = m.get(key);
        if (v == null) throw new ConfigException("missing key: " + key);
        if (!(v instanceof Number n)) throw new ConfigException(key + " must be a number, got: " + v);
        return n.longValue();
    }

    /** A YAML boolean only: a quoted "true" or a 1 is refused, not guessed at. */
    private static boolean reqBool(Map<String, Object> m, String key) {
        Object v = m.get(key);
        if (v == null) throw new ConfigException("missing key: " + key);
        if (!(v instanceof Boolean b)) throw new ConfigException(key + " must be true or false, got: " + v);
        return b;
    }

    private static String reqString(Map<String, Object> m, String key) {
        Object v = m.get(key);
        if (v == null) throw new ConfigException("missing key: " + key);
        return v.toString();
    }

    private static NodeId reqNodeId(Map<String, Object> m, String key) {
        return NodeId.parse(reqString(m, key));
    }

    private static ClusterId reqClusterId(Map<String, Object> m, String key) {
        return ClusterId.parse(reqString(m, key));
    }

    private static Config parse(Map<String, Object> root, String source) {
        return new Config(
                system(section(root, "system")),
                timeouts(section(root, "timeouts")),
                storage(section(root, "storage")),
                consensus(section(root, "consensus")),
                nodes(list(root, "nodes")),
                shardMap(section(root, "shardMap")));
    }

    private static Config.SystemConfig system(Map<String, Object> m) {
        return new Config.SystemConfig(
                reqInt(m,"f"),
                reqInt(m, "clusters"),
                reqInt(m, "nodesPerCluster"),
                reqInt(m, "accounts"),
                reqInt(m, "initialSavings"),
                reqInt(m, "initialChecking"),
                reqInt(m, "penalty"),
                // Required, like twoPcPrepareOrder: a config that never mentions the sixth
                // operation is a config nobody has decided about.
                reqBool(m, "enableTransactSavings"));
    }

    private static Config.TimeoutConfig timeouts(Map<String, Object> m) {
        return new Config.TimeoutConfig(
                reqLong(m, "heartbeatMs"),
                reqLong(m, "leaderSuspicionMs"),
                reqLong(m, "prepareBackoffMs"),
                reqLong(m, "clientRequestMs"),
                reqLong(m, "twoPcPrepareMs"),
                reqLong(m, "leaseDurationMs"),
                reqInt(m, "clockDriftPpm"));
    }

    private static Config.StorageConfig storage(Map<String, Object> m){
        return new Config.StorageConfig(
                reqString(m, "engine"),
                reqString(m, "dir"),
                reqString(m, "synchronous"),
                reqInt(m, "groupCommitMaxBatch"),
                reqInt(m, "groupCommitMaxDelayMicros"));
    }

    private static Config.ConsensusConfig consensus(Map<String, Object> m){
        return new Config.ConsensusConfig(
                reqInt(m, "maxInFlightAccepts"),
                reqInt(m, "batchMaxRequests"),
                reqInt(m, "checkpointEveryN"),
                prepareOrder(reqString(m, "twoPcPrepareOrder")));
    }

    private static Config.PrepareOrder prepareOrder(String raw) {
        return switch (raw.toLowerCase()) {
            case "parallel" -> Config.PrepareOrder.PARALLEL;
            case "serial" -> Config.PrepareOrder.SERIAL;
            default -> throw new ConfigException("twoPcPrepareOrder must be parallel or serial, got: " + raw);
        };
    }

    private static List<Config.NodeConfig> nodes(List<Object> raw) {
        List<Config.NodeConfig> out = new ArrayList<>();
        for (Object o : raw) {
            Map<String, Object> m = asMap(o);
            out.add(new Config.NodeConfig(
                    reqNodeId(m, "id"),
                    reqClusterId(m, "cluster"),
                    reqString(m, "host"),
                    reqInt(m, "port"),
                    reqInt(m, "admin")));
        }
        return List.copyOf(out);
    }

    private static Config.ShardMapConfig shardMap(Map<String, Object> m) {
        List<Config.RangeConfig> ranges = new ArrayList<>();
        for (Object o : list(m, "ranges")) {
            Map<String, Object> r = asMap(o);
            ranges.add(new Config.RangeConfig(
                    reqInt(r, "lo"), reqInt(r, "hi"), reqClusterId(r, "cluster")));
        }

        Map<Integer, ClusterId> overrides = new TreeMap<>();
        Object ov = m.get("overrides");
        if (ov != null) {
            for (var e : asMap(ov).entrySet())
                overrides.put(Integer.parseInt(e.getKey()),
                        ClusterId.parse(e.getValue().toString()));
        }

        return new Config.ShardMapConfig(reqLong(m, "epoch"), List.copyOf(ranges),
                Map.copyOf(overrides));
    }
}
