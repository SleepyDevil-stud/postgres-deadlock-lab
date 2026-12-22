package lab.deadlock.strategy;

import lab.deadlock.config.AppConfig;
import java.math.BigDecimal;
import java.sql.*;
import java.util.SplittableRandom;

/** Транзакционные ключи освобождаются сервером при COMMIT или ROLLBACK. */
public final class AdvisoryStrategy extends TransferStrategy {
    private static final String LOCK = "SELECT pg_advisory_xact_lock(?)";

    public AdvisoryStrategy(AppConfig cfg, SplittableRandom random) { super(cfg, random); }

    @Override void move(Connection c, long from, long to, BigDecimal amount)
            throws SQLException, InterruptedException {
        lock(c, Math.min(from, to), LOCK);
        pause();
        lock(c, Math.max(from, to), LOCK);
        applyBalances(c, from, to, amount);
    }
}
