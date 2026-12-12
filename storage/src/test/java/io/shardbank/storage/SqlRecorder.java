package io.shardbank.storage;

import org.hibernate.Interceptor;
import org.hibernate.Transaction;
import org.hibernate.resource.jdbc.spi.StatementInspector;
import org.hibernate.type.Type;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.StringJoiner;

/**
 * What ARCHITECTURE 15.2 calls STATEMENT VISIBILITY, as a test fixture: installed on the
 * persistence unit (StorageFactory.openSqlite), it writes down, in order, every transaction
 * boundary, every SQL statement as it is prepared, and every entity a flush found dirty with
 * the properties that changed. ROADMAP 5.4 reads the sequence once by hand; the tests then
 * pin it.
 *
 * <p>Events, one string each:
 * <pre>
 *   BEGIN
 *   SQL update account set checking=?,savings=? where account_id=?
 *   DIRTY AccountEntity#4 checking
 *   BEFORE COMMIT                      every statement has been sent; the COMMIT has not
 *   END COMMITTED | END ROLLED_BACK
 * </pre>
 * {@link #atBeforeCommit} runs at BEFORE COMMIT - where a test can kill the process.
 */
final class SqlRecorder implements Interceptor, StatementInspector {

    private final List<String> events = new ArrayList<>();
    private Runnable atBeforeCommit = () -> { };

    @Override
    public String inspect(String sql) {
        events.add("SQL " + sql.trim().replaceAll("\\s+", " ").toLowerCase(Locale.ROOT));
        return sql;
    }

    @Override
    public void afterTransactionBegin(Transaction tx) {
        events.add("BEGIN");
    }

    @Override
    public boolean onFlushDirty(Object entity, Object id, Object[] current, Object[] previous,
                                String[] properties, Type[] types) {
        StringJoiner changed = new StringJoiner(",");
        for (int i = 0; i < properties.length; i++) {
            if (previous == null || !Objects.deepEquals(current[i], previous[i])) {
                changed.add(properties[i]);
            }
        }
        events.add("DIRTY " + entity.getClass().getSimpleName() + "#" + id + " " + changed);
        return false;
    }

    @Override
    public void beforeTransactionCompletion(Transaction tx) {
        events.add("BEFORE COMMIT");
        atBeforeCommit.run();
    }

    @Override
    public void afterTransactionCompletion(Transaction tx) {
        events.add("END " + tx.getStatus());
    }

    /** Runs at the next BEFORE COMMIT and every one after it. */
    void atBeforeCommit(Runnable action) {
        this.atBeforeCommit = action;
    }

    void clear() {
        events.clear();
    }

    List<String> events() {
        return List.copyOf(events);
    }

    /** The INSERT, UPDATE and DELETE statements, in the order they were prepared. */
    List<String> writes() {
        return events.stream()
                .filter(e -> e.startsWith("SQL insert") || e.startsWith("SQL update") || e.startsWith("SQL delete"))
                .toList();
    }
}
