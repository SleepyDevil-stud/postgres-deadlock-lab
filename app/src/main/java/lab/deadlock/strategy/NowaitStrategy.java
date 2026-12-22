package lab.deadlock.strategy;

import lab.deadlock.config.AppConfig;
import java.math.BigDecimal;
import java.sql.*;
import java.util.SplittableRandom;

/** Пропускает перевод при занятой строке, в том числе при конфликте на втором счёте. */
public final class NowaitStrategy extends TransferStrategy {
    private static final String LOCK = "SELECT 1 FROM accounts WHERE account_id = ? FOR UPDATE NOWAIT";

    public NowaitStrategy(AppConfig cfg, SplittableRandom random) { super(cfg, random); }
    @Override Status conflictStatus() { return Status.SKIPPED; }

    @Override void move(Connection c, long from, long to, BigDecimal amount)
            throws SQLException, InterruptedException {
        lock(c, from, LOCK);
        pause();
        lock(c, to, LOCK);
        applyBalances(c, from, to, amount);
    }
}
