package lab.deadlock.db;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import lab.deadlock.config.AppConfig;
import lab.deadlock.config.AppConfig.TransactionMode;

import java.sql.*;

/** Пул для N исполнителей, монитора и управляющего соединения. */
public final class Db implements AutoCloseable {
    private final HikariDataSource pool;

    public Db(AppConfig cfg) { this(cfg, "deadlock_lab"); }

    /** Тесты выбирают отдельную временную схему. */
    public Db(AppConfig cfg, String schema) {
        var hc = new HikariConfig();
        hc.setJdbcUrl(cfg.database().jdbcUrl());
        hc.setUsername(cfg.database().user());
        hc.setPassword(cfg.database().password());
        hc.setSchema(schema);
        hc.setMaximumPoolSize(cfg.threadCount() + 2);
        hc.setMinimumIdle(cfg.threadCount() + 2);
        hc.setConnectionTimeout(30000);
        hc.setTransactionIsolation("TRANSACTION_READ_COMMITTED");
        hc.addDataSourceProperty("ApplicationName", "deadlock-stand");
        hc.addDataSourceProperty("connectTimeout", "5");
        hc.addDataSourceProperty("socketTimeout", "45");
        hc.addDataSourceProperty("options", "-c statement_timeout=30000");
        pool = new HikariDataSource(hc);
    }

    public Connection open() throws SQLException { return pool.getConnection(); }
    @Override public void close() { pool.close(); }

    /** Один ведущий на БД. Сеансовая блокировка не пересекается с ключами счетов. */
    public static void reserve(Connection control) throws SQLException {
        try (Statement s = control.createStatement()) {
            try (ResultSet r = s.executeQuery("SELECT 1")) {
                if (!r.next() || r.getInt(1) != 1) throw new SQLException("Нет ответа от PostgreSQL");
            }
            try (ResultSet r = s.executeQuery("SELECT pg_try_advisory_lock(91362, 16)")) {
                r.next();
                if (!r.getBoolean(1)) throw new SQLException("В этой БД уже запущен эксперимент");
            }
        }
    }

    /** Атомарный возврат всех четырёх таблиц и их последовательностей к исходному состоянию. */
    public static void reset(Connection c) throws SQLException {
        c.setAutoCommit(false);
        try (Statement s = c.createStatement()) {
            s.execute("TRUNCATE audit_log, transfers, hotspot_accounts, accounts RESTART IDENTITY");
            s.execute("SELECT seed_accounts()");
            verify(c, 0, TransactionMode.SIMPLE);
            c.commit();
        } catch (SQLException | RuntimeException e) {
            c.rollback();
            throw e;
        } finally {
            c.setAutoCommit(true);
        }
    }

    /** Сверяет каждую версию и остаток с фактическим журналом, а журнал — со счётчиком COMMIT. */
    public static void verify(Connection c, long successes, TransactionMode mode) throws SQLException {
        String sql = """
                WITH movements AS (
                    SELECT from_account_id AS account_id, -amount AS delta FROM transfers
                    UNION ALL SELECT to_account_id, amount FROM transfers
                ), totals AS (
                    SELECT account_id, sum(delta) AS delta, count(*) AS changes
                    FROM movements GROUP BY account_id
                )
                SELECT count(*) = 2000 AND sum(balance) = 20000000.00 AND min(balance) >= 0
                    AND bool_and(a.account_id BETWEEN 1 AND 2000
                        AND a.owner_name = 'owner_' || a.account_id
                        AND a.is_hotspot = (a.account_id <= 30)
                        AND a.is_hotspot = (h.account_id IS NOT NULL)
                        AND a.balance = 10000.00 + coalesce(t.delta, 0)
                        AND a.version = coalesce(t.changes, 0))
                    AND (SELECT count(*) FROM transfers) = ?
                    AND NOT EXISTS (SELECT 1 FROM transfers WHERE status <> 'SUCCESS')
                    AND (SELECT count(*) FROM audit_log) = ?
                    AND (SELECT count(DISTINCT transfer_id) FROM audit_log WHERE event_type = 'TRANSFER') = ?
                FROM accounts a LEFT JOIN totals t USING (account_id)
                                LEFT JOIN hotspot_accounts h USING (account_id)
                """;
        try (PreparedStatement p = c.prepareStatement(sql)) {
            long audits = mode == TransactionMode.COMPLEX ? successes : 0;
            p.setLong(1, successes);
            p.setLong(2, audits);
            p.setLong(3, audits);
            try (ResultSet r = p.executeQuery()) {
                if (!r.next() || !r.getBoolean(1)) throw new SQLException("Нарушена целостность стенда");
            }
        }
    }
}
