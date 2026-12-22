package lab.deadlock.strategy;

import lab.deadlock.config.AppConfig;
import lab.deadlock.config.AppConfig.TransactionMode;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.*;
import java.util.ArrayList;
import java.util.SplittableRandom;

/** Общие границы транзакции. Наследники определяют порядок доступа и политику отказа. */
abstract class TransferStrategy implements Strategy {
    private final AppConfig cfg;
    private final SplittableRandom random;

    TransferStrategy(AppConfig cfg, SplittableRandom random) {
        this.cfg = cfg;
        this.random = random;
    }

    abstract void move(Connection c, long from, long to, BigDecimal amount)
            throws SQLException, InterruptedException;

    boolean retryable(String state) { return "40P01".equals(state); }
    int maxAttempts() { return 1; }
    Status conflictStatus() { return Status.ERROR; }

    /** Внутри повторов направление, сумма и задержка COMPLEX сохраняются. */
    @Override public final Result execute(Connection c, long from, long to, BigDecimal amount)
            throws SQLException, InterruptedException {
        if (from == to || amount.signum() <= 0) throw new IllegalArgumentException("Недопустимый перевод");
        amount = amount.setScale(2, RoundingMode.UNNECESSARY);
        if (!c.getAutoCommit()) throw new SQLException("Соединение занято другой транзакцией");
        long start = System.nanoTime();
        var events = new ArrayList<Long>();
        int extra = cfg.transactionMode() == TransactionMode.COMPLEX ? random.nextInt(5, 11) : 0;
        String state = null;
        int attempt = 0;
        int conflicts55p03 = 0;
        Status status;
        c.setAutoCommit(false);
        try {
            while (true) {
                attempt++;
                try {
                    move(c, from, to, amount);
                    writeLog(c, from, to, amount, extra > 0);
                    if (extra > 0) Thread.sleep(extra);
                    c.commit();
                    status = Status.SUCCESS;
                    break;
                } catch (SQLException e) {
                    state = e.getSQLState();
                    if ("55P03".equals(state)) conflicts55p03++;
                    boolean deadlock = "40P01".equals(state);
                    if (deadlock) events.add(System.nanoTime());
                    rollback(c, e);
                    if (retryable(state) && attempt < maxAttempts()) {
                        Thread.sleep(5L << (attempt - 1));
                        continue;
                    }
                    if (deadlock) status = Status.DEADLOCK_FAILED;
                    else if ("55P03".equals(state)) status = conflictStatus();
                    else if ("P1001".equals(state)) status = Status.INSUFFICIENT;
                    else status = Status.ERROR;
                    break;
                } catch (InterruptedException | RuntimeException e) {
                    rollback(c, e);
                    throw e;
                }
            }
        } finally {
            if (!c.isClosed()) c.setAutoCommit(true);
        }
        return new Result(status, attempt, state, System.nanoTime() - start, events, conflicts55p03);
    }

    /** Если откат невозможен, соединение нельзя отдавать следующей операции. */
    private static void rollback(Connection c, Exception cause) throws SQLException {
        try {
            c.rollback();
        } catch (SQLException failure) {
            failure.addSuppressed(cause);
            c.close();
            throw failure;
        }
    }

    void pause() throws InterruptedException {
        if (cfg.accountDelayMs() > 0) Thread.sleep(cfg.accountDelayMs());
    }

    /** После захвата обеих блокировок списание всё равно идёт с исходного счёта. */
    static void applyBalances(Connection c, long from, long to, BigDecimal amount) throws SQLException {
        debit(c, from, amount);
        credit(c, to, amount);
    }

    static void debit(Connection c, long id, BigDecimal amount) throws SQLException {
        try (PreparedStatement p = c.prepareStatement("""
                UPDATE accounts SET balance = balance - ?, version = version + 1
                WHERE account_id = ? AND balance >= ?
                """)) {
            p.setBigDecimal(1, amount);
            p.setLong(2, id);
            p.setBigDecimal(3, amount);
            if (p.executeUpdate() == 0) {
                lock(c, id, "SELECT 1 FROM accounts WHERE account_id = ?");
                throw new SQLException("Недостаточный баланс", "P1001");
            }
        }
    }

    static void credit(Connection c, long id, BigDecimal amount) throws SQLException {
        try (PreparedStatement p = c.prepareStatement(
                "UPDATE accounts SET balance = balance + ?, version = version + 1 WHERE account_id = ?")) {
            p.setBigDecimal(1, amount);
            p.setLong(2, id);
            if (p.executeUpdate() != 1) throw new SQLException("Не найден счёт получателя", "02000");
        }
    }

    static void lock(Connection c, long id, String sql) throws SQLException {
        try (PreparedStatement p = c.prepareStatement(sql)) {
            p.setLong(1, id);
            try (ResultSet r = p.executeQuery()) {
                if (!r.next()) throw new SQLException("Не найден счёт " + id, "02000");
            }
        }
    }

    /** Обе вставки откатываются вместе с изменениями счетов. */
    private static void writeLog(Connection c, long from, long to, BigDecimal amount, boolean complex)
            throws SQLException {
        try (PreparedStatement p = c.prepareStatement("""
                INSERT INTO transfers(from_account_id, to_account_id, amount, status)
                VALUES (?, ?, ?, 'SUCCESS') RETURNING transfer_id
                """)) {
            p.setLong(1, from);
            p.setLong(2, to);
            p.setBigDecimal(3, amount);
            try (ResultSet r = p.executeQuery()) {
                r.next();
                if (complex) {
                    try (PreparedStatement audit = c.prepareStatement(
                            "INSERT INTO audit_log(transfer_id, event_type) VALUES (?, 'TRANSFER')")) {
                        audit.setLong(1, r.getLong(1));
                        audit.executeUpdate();
                    }
                }
            }
        }
    }
}
