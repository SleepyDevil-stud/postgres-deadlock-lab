package lab.deadlock.strategy;

import lab.deadlock.config.AppConfig;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.SplittableRandom;

/** Один экземпляр на рабочий поток. Один вызов — один логический перевод. */
public interface Strategy {
    enum Status { SUCCESS, SKIPPED, DEADLOCK_FAILED, INSUFFICIENT, ERROR }

    /** Метки 40P01 сохраняются и после успеха. elapsedNs включает откаты и паузы. */
    record Result(Status status, int attempts, String sqlState, long elapsedNs, List<Long> deadlocksNs, int conflicts55p03) {
        public Result { deadlocksNs = List.copyOf(deadlocksNs); }
        public int retries() { return attempts - 1; }
    }

    Result execute(Connection c, long fromId, long toId, BigDecimal amount)
            throws SQLException, InterruptedException;

    static Strategy create(AppConfig cfg, int worker) {
        var random = new SplittableRandom(cfg.randomSeed() + 1000003L * worker);
        return switch (cfg.strategy()) {
            case PASSIVE -> new PassiveStrategy(cfg, random);
            case ORDERED -> new OrderedStrategy(cfg, random);
            case NOWAIT, NOWAIT_RETRY -> new NowaitStrategy(cfg, random);
            case ADVISORY -> new AdvisoryStrategy(cfg, random);
        };
    }
}
