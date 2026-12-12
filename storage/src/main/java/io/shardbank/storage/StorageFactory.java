package io.shardbank.storage;

import io.shardbank.core.ballot.Ballot;
import io.shardbank.core.config.Config.StorageConfig;
import io.shardbank.core.exception.ConfigException;
import io.shardbank.core.op.LogValue;
import io.shardbank.core.types.id.ClusterId;
import io.shardbank.core.types.id.NodeId;
import io.shardbank.core.types.log.AccountState;
import io.shardbank.core.types.log.ClientSession;
import io.shardbank.core.types.log.LogEntry;
import io.shardbank.core.types.log.Phase;
import io.shardbank.storage.entity.AccountEntity;
import io.shardbank.storage.entity.ClientSessionEntity;
import io.shardbank.storage.entity.FeeLedgerEntity;
import io.shardbank.storage.entity.NodeStateEntity;
import io.shardbank.storage.entity.PaxosLogEntity;
import io.shardbank.storage.entity.PaxosLogId;
import io.shardbank.storage.entity.PaxosLogKeyEntity;
import io.shardbank.storage.entity.PaxosLogKeyId;
import io.shardbank.storage.exception.StorageException;
import io.shardbank.storage.jpa.JpaStorage;
import io.shardbank.storage.memory.MemoryStorage;
import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;
import jakarta.persistence.FlushModeType;
import org.flywaydb.core.Flyway;
import org.hibernate.cfg.Configuration;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * This module's front door: turns a StorageConfig into an open StorageEngine.
 *
 * It exists so that ReplicaMain is the only place that CHOOSES an engine and
 * this is the only place that KNOWS HOW to build one. Everything below the
 * composition root sees the StorageEngine interface and never learns whether
 * there is a SQLite file behind it - which is what lets the simulator run the
 * same Node class against MemoryStorage (architecture section 6).
 *
 * The simulator does not call this. It writes `new MemoryStorage(clusterId)`
 * directly, because reading a config string to decide something a test already
 * knows is a way to make a deterministic run depend on a YAML file.
 */
public final class StorageFactory {

    private static final List<Class<?>> MAPPED_CLASSES = List.of(
            AccountEntity.class,
            ClientSessionEntity.class,
            FeeLedgerEntity.class,
            NodeStateEntity.class,
            PaxosLogEntity.class,
            PaxosLogKeyEntity.class,
            PaxosLogId.class,
            PaxosLogKeyId.class);

    private StorageFactory() {}

    /**
     * @param node    which node's database file to open; one SQLite file per
     *                node, data/n&lt;i&gt;.db, nothing shared (7.3)
     * @param cluster whose fee_ledger row this store owns
     */
    public static StorageEngine open(StorageConfig cfg, NodeId node, ClusterId cluster) {
        String engine = cfg.engine() == null ? "" : cfg.engine().trim().toLowerCase(Locale.ROOT);
        return switch (engine) {
            case "memory" -> new MemoryStorage(cluster.value());
            case "sqlite" -> openJpa(cfg, node, cluster, hibernate -> { }, JpaStorage.LOG_PAGE_ROWS);
            default -> throw new ConfigException("unknown storage engine: '" + cfg.engine()
                    + "' (expected 'memory' or 'sqlite')");
        };
    }

    /**
     * The SQLite store exactly as {@link #open} builds it, with {@code extra} applied to the
     * Hibernate configuration last - for tests in this package, which need to watch the SQL
     * leave (ROADMAP 5.4: an interceptor, a statement inspector). Package-private so that
     * nothing outside storage/ can tune the production persistence unit.
     */
    static StorageEngine openSqlite(StorageConfig cfg, NodeId node, ClusterId cluster, Consumer<Configuration> extra) {
        return openJpa(cfg, node, cluster, extra, JpaStorage.LOG_PAGE_ROWS);
    }

    /** As above, reading log ranges {@code logPageRows} rows at a time (ROADMAP 5.1's paging test). */
    static StorageEngine openSqlite(StorageConfig cfg, NodeId node, ClusterId cluster, Consumer<Configuration> extra,
                                    int logPageRows) {
        return openJpa(cfg, node, cluster, extra, logPageRows);
    }

    /**
     * Builds the persistence unit programmatically rather than from a
     * persistence.xml. 15.2 is long precisely because an ORM's failure mode is
     * a plausible-looking method that emits an unexpected number of
     * statements; every setting below is there to keep the generated SQL
     * predictable, and having them in reviewable Java beats having them in XML
     * that nobody diffs.
     *
     * MIGRATIONS RUN FIRST. Flyway owns the DDL and Hibernate only validates it
     * (15.2): Flyway brings this node's file up to the newest db/migration
     * script, then the validate setting below checks the entities against the
     * result - and fails startup, loudly, at open(), if they disagree. That is
     * the correct behaviour for a node about to replay a Paxos log.
     */
    private static StorageEngine openJpa(StorageConfig cfg, NodeId node, ClusterId cluster, Consumer<Configuration> extra,
                                         int logPageRows) {
        Path dbFile = databaseFile(cfg, node);

        // Same URL as Hibernate's below, so Flyway's connection gets the same 15.1
        // pragmas - foreign_keys included, which the paxos_log_keys FK needs.
        try {
            Flyway.configure()
                    .dataSource(jdbcUrl(dbFile, cfg), "", "")
                    .locations("classpath:db/migration")
                    .load()
                    .migrate();
        } catch (RuntimeException ex) {
            throw new StorageException("Flyway could not migrate " + dbFile, ex);
        }

        Configuration hibernate = new Configuration();
        MAPPED_CLASSES.forEach(hibernate::addAnnotatedClass);

        hibernate.setProperty("hibernate.dialect", "org.hibernate.community.dialect.SQLiteDialect");
        hibernate.setProperty("hibernate.connection.driver_class", "org.sqlite.JDBC");
        hibernate.setProperty("hibernate.connection.url", jdbcUrl(dbFile, cfg));

        // Flyway migrates, Hibernate validates. NEVER create/update/create-drop:
        // hbm2ddl.update on a node about to replay a log is a way to silently
        // alter the format of durable state (15.2).
        hibernate.setProperty("hibernate.hbm2ddl.auto", "validate");

        // Group commit is driven by hand at M9, but the batch settings belong
        // here now so that turning it on is a config change and not a rewrite
        // of the write path (roadmap 0.5d). order_inserts matters because of
        // the paxos_log -> paxos_log_keys association: without it, JDBC
        // batching breaks at every table switch.
        hibernate.setProperty("hibernate.jdbc.batch_size", String.valueOf(Math.max(1, cfg.groupCommitMaxBatch())));
        hibernate.setProperty("hibernate.order_inserts", "true");
        hibernate.setProperty("hibernate.order_updates", "true");

        // Off, both, permanently. One process reads this state and one thread
        // writes it, so a second-level cache would add an invalidation problem
        // to a system that does not have one - and a stale cached balance read
        // during resolution is a correctness bug, not a performance one (15.2).
        hibernate.setProperty("hibernate.cache.use_second_level_cache", "false");
        hibernate.setProperty("hibernate.cache.use_query_cache", "false");

        // NOT SET: hibernate.connection.provider_disables_autocommit. It is
        // correct only alongside a pool with autocommit already off (15.2), and
        // there is no pool here yet. Setting it true against Hibernate's own
        // connection handling would have Hibernate assume a state that is not
        // true. It belongs with the HikariCP work, together with
        // connectionInitSql for the 15.1 pragmas.

        extra.accept(hibernate);

        EntityManagerFactory emf;
        try {
            emf = hibernate.buildSessionFactory();
        } catch (RuntimeException ex) {
            throw new StorageException("Could not open persistence unit for " + dbFile
                    + " - have the Flyway migrations run?", ex);
        }

        EntityManager em;
        try {
            // ONE long-lived EntityManager on the single writer thread, owning
            // one connection (15.1, 15.2). Not one session per request.
            em = emf.createEntityManager();
            // AUTO flushes before any query overlapping dirty state, which
            // breaks the JDBC batch early and makes the statement sequence
            // depend on read timing. COMMIT means the SQL leaves when we say.
            em.setFlushMode(FlushModeType.COMMIT);
            return new ManagedJpaStorage(new JpaStorage(em, cluster, logPageRows), emf);
        } catch (RuntimeException ex) {
            emf.close();
            throw ex instanceof StorageException se ? se
                    : new StorageException("Could not open storage at " + dbFile, ex);
        }
    }

    /** One SQLite file per node: data/n&lt;i&gt;.db. Nothing is shared (7.3). */
    private static Path databaseFile(StorageConfig cfg, NodeId node) {
        Path dir = Path.of(cfg.dir());
        try {
            Files.createDirectories(dir);
        } catch (IOException ex) {
            throw new StorageException("Could not create storage directory " + dir, ex);
        }
        return dir.resolve("n" + node.value() + ".db");
    }

    /**
     * The 15.1 pragmas ride on the JDBC url, which is how they reach EVERY
     * connection the driver opens without a pool to hang connectionInitSql on.
     * When a read-only pool arrives for milestone 6, both pools must still set
     * these - a pool does not necessarily hand back the connection you
     * configured.
     */
    private static String jdbcUrl(Path dbFile, StorageConfig cfg) {
        String synchronous = cfg.synchronous() == null || cfg.synchronous().isBlank()
                ? "NORMAL"
                : cfg.synchronous().trim().toUpperCase(Locale.ROOT);
        return "jdbc:sqlite:" + dbFile
                + "?journal_mode=WAL"
                + "&synchronous=" + synchronous   // NORMAL survives kill -9, not power loss (15.1)
                + "&busy_timeout=5000"
                + "&foreign_keys=true"            // the paxos_log_keys FK is enforced, not decorative
                + "&cache_size=-64000";
    }
}
