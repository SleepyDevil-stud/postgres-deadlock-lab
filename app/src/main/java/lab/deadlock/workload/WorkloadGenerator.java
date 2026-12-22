package lab.deadlock.workload;

import lab.deadlock.config.AppConfig;
import lab.deadlock.config.AppConfig.AccessOrder;
import lab.deadlock.db.Db;
import lab.deadlock.metrics.MetricsCollector;
import lab.deadlock.monitor.LockMonitor;
import lab.deadlock.monitor.Observations;
import lab.deadlock.strategy.Strategy;
import org.postgresql.PGConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.sql.Connection;
import java.util.*;
import java.util.concurrent.*;

/** Отдельные исполнители, генераторы и метрики для каждого запуска фазы. */
public final class WorkloadGenerator {
    public record Phase(MetricsCollector.Summary metrics, Observations.Report monitor) {}
    private static final Logger LOG = LoggerFactory.getLogger(WorkloadGenerator.class);
    private static final BigDecimal AMOUNT = new BigDecimal("0.01");
    private final AppConfig cfg;
    private final Db db;

    public WorkloadGenerator(AppConfig cfg, Db db) {
        this.cfg = cfg;
        this.db = db;
    }

    /** Все соединения открываются до начала отсчёта. Последний запрос завершается полностью. */
    public Phase run(int seconds) throws Exception {
        var metrics = new MetricsCollector();
        var monitor = new LockMonitor();
        Set<Integer> pids = ConcurrentHashMap.newKeySet();
        var ready = new CountDownLatch(cfg.threadCount() + 1);
        var start = new CompletableFuture<Long>();
        var done = new CountDownLatch(1);
        var pool = Executors.newFixedThreadPool(cfg.threadCount() + 1);
        List<Future<Long>> workers = new ArrayList<>();
        try {
            var monitoring = pool.submit(() -> {
                try (Connection c = db.open()) {
                    ready.countDown();
                    start.get();
                    monitor.run(c, pids, cfg.monitorIntervalMs(), done);
                }
                return true;
            });
            for (int i = 0; i < cfg.threadCount(); i++) {
                int index = i;
                workers.add(pool.submit(() -> {
                    try (Connection c = db.open()) {
                        int pid = c.unwrap(PGConnection.class).getBackendPID();
                        pids.add(pid);
                        Strategy strategy = Strategy.create(cfg, index);
                        ready.countDown();
                        return work(c, pid, strategy, index, seconds, start.get(), metrics);
                    }
                }));
            }
            if (!ready.await(35, TimeUnit.SECONDS)) {
                if (monitoring.isDone()) monitoring.get();
                for (Future<Long> f : workers) if (f.isDone()) f.get();
                throw new TimeoutException("Не все соединения готовы");
            }
            long begin = System.nanoTime();
            start.complete(begin);
            long last = begin + TimeUnit.SECONDS.toNanos(seconds);
            long limit = last + TimeUnit.SECONDS.toNanos(240);
            for (var worker : workers) {
                last = Math.max(last, worker.get(Math.max(0, limit - System.nanoTime()), TimeUnit.NANOSECONDS));
            }
            done.countDown();
            monitoring.get(50, TimeUnit.SECONDS);
            return new Phase(metrics.summary(last - begin), monitor.observations().report(metrics.events(), last));
        } finally {
            done.countDown();
            start.cancel(true);
            pool.shutdownNow();
            if (!pool.awaitTermination(55, TimeUnit.SECONDS)) throw new TimeoutException("Потоки не завершились");
        }
    }

    /** Лимит в копейках исключает истощение источника даже при односторонней нагрузке. */
    private long work(Connection c, int pid, Strategy strategy, int index, int seconds,
                      long begin, MetricsCollector metrics) throws Exception {
        boolean reverse = cfg.accessOrder() == AccessOrder.CROSSED && index % 2 == 1;
        long from = reverse ? 2 : 1;
        long to = reverse ? 1 : 2;
        long span = TimeUnit.SECONDS.toNanos(seconds);
        int budget = 1_000_000 / cfg.threadCount();
        long interval = Math.ceilDiv(span, budget);
        long next = begin;
        long last = begin;
        boolean reported = false;
        for (int n = 0; n < budget; n++) {
            long remaining = next - System.nanoTime();
            if (remaining > 0) TimeUnit.NANOSECONDS.sleep(remaining);
            long now = System.nanoTime();
            if (now - begin >= span || Thread.currentThread().isInterrupted()) break;
            next = now + interval;
            metrics.begin();
            var result = strategy.execute(c, from, to, AMOUNT);
            last = System.nanoTime();
            metrics.finish(pid, result);
            if (!reported && result.status() == Strategy.Status.ERROR) {
                LOG.warn("Ошибка перевода, PID {}, SQLState {}", pid, result.sqlState());
                reported = true;
            }
        }
        return last;
    }
}
