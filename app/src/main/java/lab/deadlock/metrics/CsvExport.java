package lab.deadlock.metrics;

import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import com.fasterxml.jackson.dataformat.csv.CsvSchema;
import lab.deadlock.config.AppConfig;
import lab.deadlock.workload.WorkloadGenerator.Phase;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;

/** UTF-8, запятая, десятичная точка. null означает отсутствие наблюдения. */
public final class CsvExport {
    private final CsvMapper mapper = new CsvMapper();

    /** Сначала независимый файл, затем журнал событий и общая таблица. */
    public Path save(AppConfig c, int repeat, UUID id, Instant start, Phase phase) throws IOException {
        var m = phase.metrics();
        var r = phase.monitor();
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("run_id", id.toString());
        row.put("start_utc", start.toString());
        row.put("repeat", repeat);
        row.put("threads", c.threadCount());
        row.put("access_order", c.accessOrder().name());
        row.put("transaction_mode", c.transactionMode().name());
        row.put("strategy", c.strategy().name());
        row.put("seed", c.randomSeed());
        row.put("account_delay_ms", c.accountDelayMs());
        row.put("monitor_interval_ms", c.monitorIntervalMs());
        row.put("warmup_sec", c.warmupSec());
        row.put("duration_sec", c.durationSec());
        row.put("elapsed_sec", m.elapsedSec());
        row.put("started", m.started());
        row.put("successful", m.successful());
        row.put("attempts", m.attempts());
        row.put("retries", m.retries());
        row.put("deadlocks_40p01", m.deadlocks());
        row.put("conflicts_55p03", m.conflicts55p03());
        row.put("failed", m.failed());
        row.put("deadlock_failed", m.exhausted());
        row.put("skipped", m.skipped());
        row.put("insufficient", m.insufficient());
        row.put("other_errors", m.errors());
        row.put("tps", m.tps());
        row.put("mean_ms", m.meanMs());
        row.put("p50_ms", m.p50Ms());
        row.put("p95_ms", m.p95Ms());
        row.put("p99_ms", m.p99Ms());
        row.put("cycles", r.cycles());
        row.put("matched", r.matched());
        row.put("first_seen_to_40p01_ms", r.detectionMs());
        row.put("polls", r.polls());
        row.put("poll_ms", r.pollMs());
        row.put("lock_samples", r.lockSamples());
        row.put("observed_hold_ms", r.holdMs());

        Path dir = Files.createDirectories(c.outputPath());
        Path file = dir.resolve("run_" + c.threadCount() + "_" + c.accessOrder() + "_" +
                c.transactionMode() + "_" + c.strategy() + "_" + id + ".csv");
        var builder = CsvSchema.builder();
        row.keySet().forEach(builder::addColumn);
        var schema = builder.build();
        String full = mapper.writer(schema.withHeader()).writeValueAsString(row);
        Files.writeString(file, full, StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW);
        if (!r.events().isEmpty()) {
            var eventSchema = CsvSchema.builder().addColumn("type").addColumn("first_seen_utc")
                    .addColumn("dependencies").addColumn("queries").addColumn("victim_pid")
                    .addColumn("error_utc").addColumn("delay_ms").build().withHeader();
            try (var writer = mapper.writer(eventSchema).writeValues(dir.resolve("events_" + id + ".csv").toFile())) {
                for (var event : r.events()) {
                    Map<String, Object> fields = new LinkedHashMap<>();
                    fields.put("type", event.type());
                    fields.put("first_seen_utc", Objects.toString(event.observedUtc(), ""));
                    fields.put("dependencies", event.dependencies());
                    fields.put("queries", event.queries());
                    fields.put("victim_pid", event.victimPid());
                    fields.put("error_utc", Objects.toString(event.errorUtc(), ""));
                    fields.put("delay_ms", event.delayMs());
                    writer.write(fields);
                }
            }
        }
        Path summary = dir.resolve("summary.csv");
        boolean header = !Files.exists(summary) || Files.size(summary) == 0;
        Files.writeString(summary, header ? full : mapper.writer(schema).writeValueAsString(row),
                StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        return file;
    }
}
