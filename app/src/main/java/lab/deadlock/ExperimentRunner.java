package lab.deadlock;

import lab.deadlock.config.AppConfig;
import lab.deadlock.config.AppConfig.*;
import lab.deadlock.db.Db;
import lab.deadlock.metrics.CsvExport;
import lab.deadlock.workload.WorkloadGenerator;
import org.slf4j.*;

import java.nio.file.Files;
import java.time.Instant;
import java.util.*;

/** Последовательная серия. Пул подбирается точно под размер очередной комбинации. */
public final class ExperimentRunner {
    private static final Logger LOG = LoggerFactory.getLogger(ExperimentRunner.class);
    private final CsvExport csv = new CsvExport();

    public static List<AppConfig> plan(AppConfig c, int repeat) {
        if (!c.matrix()) return List.of(c.single(c.threadCount(), c.accessOrder(), c.transactionMode(), c.strategy(), repeat));
        List<AppConfig> runs = new ArrayList<>();
        for (int threads : new int[]{4, 8, 16})
            for (AccessOrder order : AccessOrder.values())
                for (TransactionMode mode : TransactionMode.values())
                    for (Kind kind : Kind.values()) runs.add(c.single(threads, order, mode, kind, repeat));
        return runs;
    }

    /** Проверка целостности предшествует публикации строки с результатами. */
    public void run(AppConfig base) throws Exception {
        Files.createDirectories(base.outputPath());
        int count = 0;
        for (int repeat = 1; repeat <= base.repetitions(); repeat++) {
            var runs = plan(base, repeat);
            int current = 0;
            while (current < runs.size()) {
                var first = runs.get(current);
                // При одинаковом числе потоков пул можно использовать повторно.
                try (Db db = new Db(first); var control = db.open()) {
                    Db.reserve(control);
                    while (current < runs.size() && runs.get(current).threadCount() == first.threadCount()) {
                        runSingle(runs.get(current++), repeat, db, control);
                        count++;
                    }
                }
            }
        }
        LOG.info("Завершено запусков {}. Сводка {}", count, base.outputPath().resolve("summary.csv"));
    }

    private void runSingle(AppConfig c, int repeat, Db db, java.sql.Connection control) throws Exception {
        UUID id = UUID.randomUUID();
        LOG.info("Запуск {}. Повтор {}, потоки {}, {} {} {}", id, repeat, c.threadCount(),
                c.accessOrder(), c.transactionMode(), c.strategy());
        Db.reset(control);
        var load = new WorkloadGenerator(c, db);
        if (c.warmupSec() > 0) {
            var warm = load.run(c.warmupSec());
            Db.verify(control, warm.metrics().successful(), c.transactionMode());
            Db.reset(control);
        }
        Instant start = Instant.now();
        var phase = load.run(c.durationSec());
        var m = phase.metrics();
        Db.verify(control, m.successful(), c.transactionMode());
        var file = csv.save(c, repeat, id, start, phase);
        LOG.info("Начато {}, успешно {}, пропусков {}, отказов {}, 40P01 {}, 55P03 {}, повторных попыток {}, "
                        + "циклов {}, TPS {}, p95 (мс) {}. Целостность проверена. Файл {}",
                m.started(), m.successful(), m.skipped(), m.failed(), m.deadlocks(), m.conflicts55p03(), m.retries(),
                phase.monitor().cycles(), String.format(Locale.ROOT, "%.2f", m.tps()), m.p95Ms(), file);
    }
}
