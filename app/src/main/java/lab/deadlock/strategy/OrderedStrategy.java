package lab.deadlock.strategy;

import lab.deadlock.config.AppConfig;
import java.math.BigDecimal;
import java.sql.*;
import java.util.SplittableRandom;

/** Блокирует строки от меньшего ключа к большему. */
public final class OrderedStrategy extends TransferStrategy {
    private static final String LOCK = "SELECT 1 FROM accounts WHERE account_id = ? FOR UPDATE";

    public OrderedStrategy(AppConfig cfg, SplittableRandom random) { super(cfg, random); }

    @Override void move(Connection c, long from, long to, BigDecimal amount)
            throws SQLException, InterruptedException {
        lock(c, Math.min(from, to), LOCK);
        pause();
        lock(c, Math.max(from, to), LOCK);
        applyBalances(c, from, to, amount);
    }
}
