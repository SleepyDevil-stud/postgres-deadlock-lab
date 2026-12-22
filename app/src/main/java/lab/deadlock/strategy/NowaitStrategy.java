package lab.deadlock.strategy;

import lab.deadlock.config.AppConfig;
import java.math.BigDecimal;
import java.sql.*;
import java.util.SplittableRandom;

/** NOWAIT пропускает занятый перевод сразу, NOWAIT_RETRY даёт до пяти попыток. */
public final class NowaitStrategy extends TransferStrategy {
    private static final String LOCK = "SELECT 1 FROM accounts WHERE account_id = ? FOR UPDATE NOWAIT";

    private final boolean retry;

    public NowaitStrategy(AppConfig cfg, SplittableRandom random) {
        super(cfg, random);
        retry = cfg.strategy() == AppConfig.Kind.NOWAIT_RETRY;
    }

    @Override int maxAttempts() { return retry ? 5 : 1; }
    @Override boolean retryable(String state) { return retry && "55P03".equals(state); }
    @Override Status conflictStatus() { return Status.SKIPPED; }

    @Override void move(Connection c, long from, long to, BigDecimal amount)
            throws SQLException, InterruptedException {
        lock(c, from, LOCK);
        pause();
        lock(c, to, LOCK);
        applyBalances(c, from, to, amount);
    }
}
