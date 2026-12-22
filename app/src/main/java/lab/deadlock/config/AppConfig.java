package lab.deadlock.config;

import java.nio.file.Path;
import java.util.*;

/** Проверенные параметры одного запуска. Аргументы имеют приоритет над окружением. */
public record AppConfig(int threadCount, int durationSec, int warmupSec, AccessOrder accessOrder,
                        TransactionMode transactionMode, Kind strategy, Path outputPath,
                        int monitorIntervalMs, long randomSeed, int accountDelayMs,
                        boolean matrix, int repetitions, Database database) {
    public enum AccessOrder { SAME, CROSSED }
    public enum TransactionMode { SIMPLE, COMPLEX }
    public enum Kind { PASSIVE, ORDERED, NOWAIT, ADVISORY, NOWAIT_RETRY }

    /** Параметры подключения. Пароль никогда не входит в текстовое представление. */
    public record Database(String host, int port, String name, String user, String password) {
        public Database {
            range("DB_PORT", port, 1, 65535);
            if (!host.matches("[A-Za-z0-9._-]+") || !name.matches("[A-Za-z0-9_-]+")
                    || user.isBlank() || password.isBlank()) {
                throw new IllegalArgumentException("Проверь DB_HOST, DB_NAME, DB_USER и DB_PASSWORD");
            }
        }
        public String jdbcUrl() { return "jdbc:postgresql://" + host + ":" + port + "/" + name; }
        @Override public String toString() { return jdbcUrl(); }
    }

    public AppConfig {
        range("THREAD_COUNT", threadCount, 1, 64);
        range("DURATION_SEC", durationSec, 1, 3600);
        range("WARMUP_SEC", warmupSec, 0, 3600);
        range("MONITOR_INTERVAL_MS", monitorIntervalMs, 1, 60000);
        range("ACCOUNT_DELAY_MS", accountDelayMs, 0, 100);
        range("REPETITIONS", repetitions, 1, 1000);
        if (outputPath.toString().isBlank()) throw new IllegalArgumentException("Пустой OUTPUT_PATH");
    }

    private static void range(String key, int value, int min, int max) {
        if (value < min || value > max) throw new IllegalArgumentException(key + " вне диапазона " + min + "…" + max);
    }

    /** Например, --thread-count=4 или --threadCount=4. Неизвестные опции запрещены. */
    public static AppConfig parse(Map<String, String> env, String... args) {
        var p = new HashMap<>(Map.ofEntries(
                Map.entry("THREAD_COUNT", "8"), Map.entry("DURATION_SEC", "30"),
                Map.entry("WARMUP_SEC", "5"), Map.entry("ACCESS_ORDER", "CROSSED"),
                Map.entry("TRANSACTION_MODE", "SIMPLE"), Map.entry("STRATEGY", "PASSIVE"),
                Map.entry("OUTPUT_PATH", "results"), Map.entry("MONITOR_INTERVAL_MS", "50"),
                Map.entry("RANDOM_SEED", "42"), Map.entry("ACCOUNT_DELAY_MS", "2"),
                Map.entry("MATRIX", "false"), Map.entry("REPETITIONS", "1"),
                Map.entry("DB_HOST", "127.0.0.1"), Map.entry("DB_PORT", "5432"),
                Map.entry("DB_NAME", "deadlock"), Map.entry("DB_USER", "lab"),
                Map.entry("DB_PASSWORD", "lab_demo_only")));
        p.replaceAll((key, initial) -> env.getOrDefault(key, initial));
        for (String arg : args) {
            int eq = arg.indexOf('=');
            if (!arg.startsWith("--") || eq < 3) throw new IllegalArgumentException("Нужен формат --имя=значение");
            String key = arg.substring(2, eq).replaceAll("([a-z])([A-Z])", "$1_$2")
                    .replace('-', '_').toUpperCase(Locale.ROOT);
            if (!p.containsKey(key)) throw new IllegalArgumentException("Неизвестный параметр " + key);
            p.put(key, arg.substring(eq + 1));
        }
        if (!Set.of("true", "false").contains(p.get("MATRIX").toLowerCase(Locale.ROOT)))
            throw new IllegalArgumentException("MATRIX допускает true или false");
        return new AppConfig(integer(p, "THREAD_COUNT"), integer(p, "DURATION_SEC"), integer(p, "WARMUP_SEC"),
                AccessOrder.valueOf(p.get("ACCESS_ORDER").toUpperCase(Locale.ROOT)),
                TransactionMode.valueOf(p.get("TRANSACTION_MODE").toUpperCase(Locale.ROOT)),
                Kind.valueOf(p.get("STRATEGY").toUpperCase(Locale.ROOT)), Path.of(p.get("OUTPUT_PATH")),
                integer(p, "MONITOR_INTERVAL_MS"), Long.parseLong(p.get("RANDOM_SEED")),
                integer(p, "ACCOUNT_DELAY_MS"), Boolean.parseBoolean(p.get("MATRIX")), integer(p, "REPETITIONS"),
                new Database(p.get("DB_HOST"), integer(p, "DB_PORT"), p.get("DB_NAME"),
                        p.get("DB_USER"), p.get("DB_PASSWORD")));
    }

    private static int integer(Map<String, String> p, String key) {
        try { return Integer.parseInt(p.get(key)); }
        catch (NumberFormatException e) { throw new IllegalArgumentException("Нужно целое число для " + key, e); }
    }

    /** Повтор меняет seed одинаково для всех сравниваемых стратегий. */
    public AppConfig single(int threads, AccessOrder order, TransactionMode mode, Kind kind, int repeat) {
        return new AppConfig(threads, durationSec, warmupSec, order, mode, kind, outputPath,
                monitorIntervalMs, randomSeed + repeat - 1, accountDelayMs, false, 1, database);
    }
}
