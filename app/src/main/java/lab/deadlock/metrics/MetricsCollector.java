package lab.deadlock.metrics;

import lab.deadlock.monitor.Observations.Deadlock;
import lab.deadlock.strategy.Strategy.Result;
import java.util.*;

/** Метрики одной фазы. Накопление выполняется вне транзакции. */
public final class MetricsCollector {
    public record Summary(int started, int successful, int attempts, int retries, int deadlocks, int conflicts55p03,
                          int failed, int skipped, int insufficient, int errors, int exhausted,
                          double elapsedSec, double tps, Double meanMs, Double p50Ms, Double p95Ms, Double p99Ms) {}

    private final List<Deadlock> deadlocks = new ArrayList<>();
    private long[] latency = new long[1024];
    private long sumNs;
    private int conflicts55p03, started, completed, successful, attempts, skipped, insufficient, errors, exhausted;

    public synchronized void begin() { started++; }

    /** Каждый результат учитывается один раз, включая все внутренние ретраи. */
    public synchronized void finish(int pid, Result result) {
        if (completed == started) throw new IllegalStateException("Нет начатого перевода");
        if (completed == latency.length) latency = Arrays.copyOf(latency, latency.length * 2);
        latency[completed++] = result.elapsedNs();
        sumNs += result.elapsedNs();
        attempts += result.attempts();
        conflicts55p03 += result.conflicts55p03();
        for (long time : result.deadlocksNs()) deadlocks.add(new Deadlock(pid, time));
        switch (result.status()) {
            case SUCCESS -> successful++;
            case SKIPPED -> skipped++;
            case INSUFFICIENT -> insufficient++;
            case ERROR -> errors++;
            case DEADLOCK_FAILED -> exhausted++;
        }
    }

    public synchronized List<Deadlock> events() { return List.copyOf(deadlocks); }

    /** Ближайший верхний ранг. Для пустой выборки задержка не определена. */
    private Double percentile(long[] sorted, double p) {
        if (sorted.length == 0) return null;
        return sorted[(int) Math.ceil(p * sorted.length) - 1] / 1e6;
    }

    public synchronized Summary summary(long elapsedNs) {
        if (started != completed || elapsedNs <= 0) throw new IllegalStateException("Фаза не завершена");
        long[] sorted = Arrays.copyOf(latency, completed);
        Arrays.sort(sorted);
        double seconds = elapsedNs / 1e9;
        return new Summary(started, successful, attempts, attempts - started, deadlocks.size(), conflicts55p03,
                insufficient + errors + exhausted, skipped, insufficient, errors, exhausted,
                seconds, successful / seconds, completed == 0 ? null : sumNs / 1e6 / completed,
                percentile(sorted, .50), percentile(sorted, .95), percentile(sorted, .99));
    }
}
