package lab.deadlock.strategy;

import lab.deadlock.config.AppConfig;
import java.math.BigDecimal;
import java.sql.*;
import java.util.SplittableRandom;

/** Намеренно оставляет конфликт серверу. Только 40P01 допускает до четырёх повторов. */
public class PassiveStrategy extends TransferStrategy {
    public PassiveStrategy(AppConfig cfg, SplittableRandom random) { super(cfg, random); }
    @Override int maxAttempts() { return 5; }

    @Override void move(Connection c, long from, long to, BigDecimal amount)
            throws SQLException, InterruptedException {
        debit(c, from, amount);
        pause();
        credit(c, to, amount);
    }
}
