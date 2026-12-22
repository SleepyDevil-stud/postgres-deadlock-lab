package lab.deadlock.strategy;

import lab.deadlock.config.AppConfig;
import lab.deadlock.config.AppConfig.TransactionMode;
import lab.deadlock.db.Db;
import lab.deadlock.metrics.CsvExport;
import lab.deadlock.strategy.Strategy.Status;
import lab.deadlock.workload.WorkloadGenerator;

import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.postgresql.PGConnection;

import java.math.BigDecimal;
import java.nio.file.*;
import java.sql.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;

/** Реальные конфликты PostgreSQL. Отдельная схема создаётся на время тестового класса. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Timeout(30)
class PostgresIT {
    private final String schema = "it_" + UUID.randomUUID().toString().replace("-", "");
    private final AppConfig base = config("PASSIVE");
    private String init;
    private Db db;

    private AppConfig config(String kind) {
        return AppConfig.parse(System.getenv(), "--strategy=" + kind, "--thread-count=2",
                "--transaction-mode=SIMPLE", "--account-delay-ms=2", "--monitor-interval-ms=10",
                "--access-order=CROSSED", "--duration-sec=1", "--warmup-sec=1");
    }

    private Connection admin() throws SQLException {
        var d = base.database();
        return DriverManager.getConnection(d.jdbcUrl(), d.user(), d.password());
    }

    @BeforeAll void create() throws Exception {
        init = Files.readString(Path.of("../db/init.sql")).replace("deadlock_lab", schema);
        try (var c = admin(); var s = c.createStatement()) {
            s.execute(init);
        }
        db = new Db(base, schema);
    }

    @BeforeEach void reset() throws Exception {
        try (var c = db.open()) {
            assertEquals(Connection.TRANSACTION_READ_COMMITTED, c.getTransactionIsolation());
            assertEquals(schema, c.getSchema());
            Db.reset(c);
        }
    }

    @AfterAll void drop() throws SQLException {
        if (db != null) {
            db.close();
            try (var c = admin(); var s = c.createStatement()) {
                s.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    private long number(Connection c, String sql) throws SQLException {
        try (var s = c.createStatement(); var r = s.executeQuery(sql)) {
            assertTrue(r.next());
            return r.getLong(1);
        }
    }

    /** После барьера каждая сессия уже владеет одной строкой. Одна из них станет жертвой. */
    private String conflict(int first, int second, CyclicBarrier barrier) throws Exception {
        try (var c = db.open(); var s = c.createStatement()) {
            c.setAutoCommit(false);
            try {
                s.execute("SELECT * FROM accounts WHERE account_id=" + first + " FOR UPDATE");
                barrier.await(5, SECONDS);
                s.execute("SELECT * FROM accounts WHERE account_id=" + second + " FOR UPDATE");
                c.commit();
                return "OK";
            } catch (SQLException e) {
                c.rollback();
                return e.getSQLState();
            }
        }
    }

    @Test void deterministicDeadlock40P01() throws Exception {
        var gate = new CyclicBarrier(2);
        try (var executor = Executors.newFixedThreadPool(2)) {
            var a = executor.submit(() -> conflict(1, 2, gate));
            var b = executor.submit(() -> conflict(2, 1, gate));
            var states = List.of(a.get(10, SECONDS), b.get(10, SECONDS));
            assertTrue(states.contains("40P01") && states.contains("OK"), states.toString());
        }
    }

    /** В первой попытке синхронизируем фактическое списание, затем даём повтору пройти свободно. */
    private Strategy.Result passive(int from, int to, CyclicBarrier gate) throws Exception {
        var strategy = new PassiveStrategy(base, new SplittableRandom(1)) {
            boolean first = true;
            @Override void pause() throws InterruptedException {
                if (!first) return;
                first = false;
                try { gate.await(5, SECONDS); }
                catch (BrokenBarrierException | TimeoutException e) { throw new IllegalStateException(e); }
            }
        };
        try (var c = db.open()) {
            var result = strategy.execute(c, from, to, BigDecimal.ONE);
            assertTrue(c.getAutoCommit());
            return result;
        }
    }

    @Test void passiveRetriesOnlyVictimAndDoesNotDuplicate() throws Exception {
        var gate = new CyclicBarrier(2);
        try (var executor = Executors.newFixedThreadPool(2); var c = db.open()) {
            var a = executor.submit(() -> passive(1, 2, gate));
            var b = executor.submit(() -> passive(2, 1, gate));
            var results = List.of(a.get(10, SECONDS), b.get(10, SECONDS));
            assertTrue(results.stream().allMatch(r -> r.status() == Status.SUCCESS));
            assertEquals(1, results.stream().mapToInt(Strategy.Result::retries).sum());
            assertEquals(1, results.stream().filter(r -> "40P01".equals(r.sqlState())).count());
            assertEquals(2, number(c, "SELECT count(DISTINCT from_account_id) FROM transfers"));
            Db.verify(c, 2, TransactionMode.SIMPLE);
        }
    }

    @Test void passiveStopsAtFiveAttempts() throws Exception {
        // Принудительный ответ сервера проверяет только предел повторов, а не факт конфликта.
        var strategy = new PassiveStrategy(base, new SplittableRandom(1)) {
            @Override void move(Connection c, long from, long to, BigDecimal sum) throws SQLException {
                try (var s = c.createStatement()) {
                    s.execute("DO $$ BEGIN RAISE EXCEPTION 'test' USING ERRCODE = '40P01'; END $$");
                }
            }
        };
        try (var c = db.open()) {
            var result = strategy.execute(c, 1, 2, BigDecimal.ONE);
            assertEquals(Status.DEADLOCK_FAILED, result.status());
            assertEquals(5, result.attempts());
            assertEquals(5, result.deadlocksNs().size());
            assertTrue(c.getAutoCommit());
            Db.verify(c, 0, TransactionMode.SIMPLE);
        }
    }

    @Test void nowaitSkipsAndReleasesFirstRow() throws Exception {
        try (var owner = db.open(); var other = db.open(); var s = owner.createStatement()) {
            owner.setAutoCommit(false);
            s.execute("SELECT 1 FROM accounts WHERE account_id=2 FOR UPDATE");
            var result = Strategy.create(config("NOWAIT"), 0).execute(other, 1, 2, BigDecimal.ONE);
            assertEquals("55P03", result.sqlState());
            assertEquals(1, result.conflicts55p03());
            assertEquals(Status.SKIPPED, result.status());
            assertEquals(1, result.attempts());
            assertTrue(other.getAutoCommit());
            s.execute("SELECT 1 FROM accounts WHERE account_id=1 FOR UPDATE NOWAIT");
            owner.rollback();
            Db.verify(other, 0, TransactionMode.SIMPLE);
        }
    }

    @Test void nowaitRetryExhaustsAndReleasesBothRows() throws Exception {
        try (var owner = db.open(); var c = db.open(); var s = owner.createStatement()) {
            owner.setAutoCommit(false);
            s.execute("SELECT 1 FROM accounts WHERE account_id=2 FOR UPDATE");
            var r = Strategy.create(config("NOWAIT_RETRY"), 0).execute(c, 1, 2, BigDecimal.ONE);
            assertEquals(Status.SKIPPED, r.status());
            assertEquals(5, r.conflicts55p03());
            assertEquals(4, r.retries());
            assertTrue(r.deadlocksNs().isEmpty());
            assertTrue(c.getAutoCommit());
            s.execute("SELECT 1 FROM accounts WHERE account_id=1 FOR UPDATE NOWAIT");
            owner.rollback();
            Db.verify(c, 0, TransactionMode.SIMPLE);
        }
    }

    @Test void orderedOppositeDirectionsBothCommit() throws Exception {
        var gate = new CyclicBarrier(2);
        try (var executor = Executors.newFixedThreadPool(2); var c = db.open()) {
            var results = new ArrayList<Future<Strategy.Result>>();
            for (int i = 1; i <= 2; i++) {
                int from = i;
                results.add(executor.submit(() -> {
                    try (var worker = db.open()) {
                        var strategy = Strategy.create(config("ORDERED"), from);
                        gate.await(5, SECONDS);
                        return strategy.execute(worker, from, 3 - from, BigDecimal.valueOf(from));
                    }
                }));
            }
            for (var f : results) {
                var r = f.get(8, SECONDS);
                assertEquals(Status.SUCCESS, r.status());
                assertEquals(0, r.retries());
            }
            assertEquals(10001, number(c, "SELECT balance FROM accounts WHERE account_id=1"));
            Db.verify(c, 2, TransactionMode.SIMPLE);
        }
    }

    @Test void advisoryWaitsForSmallerKeyAndIsReleasedAtCommit() throws Exception {
        try (var executor = Executors.newSingleThreadExecutor(); var a = db.open(); var b = db.open();
             var s = a.createStatement()) {
            a.setAutoCommit(false);
            s.execute("SELECT pg_advisory_xact_lock(1)");
            int pid = b.unwrap(PGConnection.class).getBackendPID();
            var future = executor.submit(() -> Strategy.create(config("ADVISORY"), 0)
                    .execute(b, 2, 1, BigDecimal.ONE));
            try {
                long deadline = System.nanoTime() + SECONDS.toNanos(5);
                while (number(a, "SELECT cardinality(pg_blocking_pids(" + pid + "))") == 0) {
                    if (System.nanoTime() > deadline) fail("Нет ожидания первого ключа");
                    Thread.sleep(5);
                }
                assertFalse(future.isDone());
                assertEquals(1, number(a, "SELECT pg_try_advisory_xact_lock(2)::int"));
            } finally { a.commit(); }
            assertEquals(Status.SUCCESS, future.get(5, SECONDS).status());
            assertEquals(1, number(a, "SELECT pg_try_advisory_xact_lock(1)::int"));
            a.commit();
            Db.verify(a, 1, TransactionMode.SIMPLE);
        }
    }

    @Test void insufficientAndMissingAccountRollback() throws Exception {
        try (var c = db.open()) {
            var s = Strategy.create(base, 0);
            assertEquals(Status.INSUFFICIENT, s.execute(c, 1, 2, new BigDecimal("10000.01")).status());
            assertEquals(Status.ERROR, s.execute(c, 1, 3000, BigDecimal.ONE).status());
            assertTrue(c.getAutoCommit());
            Db.verify(c, 0, TransactionMode.SIMPLE);
        }
    }

    @Test void seedIsIdempotentAndResetRestoresEverything() throws Exception {
        try (var c = db.open(); var s = c.createStatement()) {
            var cfg = AppConfig.parse(System.getenv(), "--transaction-mode=COMPLEX", "--strategy=ORDERED");
            assertEquals(Status.SUCCESS, Strategy.create(cfg, 0).execute(c, 2, 1, BigDecimal.TEN).status());
            s.execute(init);
            Db.verify(c, 1, TransactionMode.COMPLEX);
            assertEquals(2001, number(c, "SELECT nextval('accounts_account_id_seq')"));
            s.execute("DELETE FROM hotspot_accounts");
            s.execute("UPDATE accounts SET is_hotspot=false, version=9, balance=0");
            assertThrows(SQLException.class, () -> Db.verify(c, 1, TransactionMode.COMPLEX));
            Db.reset(c);
            assertEquals(30, number(c, "SELECT count(*) FROM hotspot_accounts"));
            assertEquals(2001, number(c, "SELECT nextval('accounts_account_id_seq')"));
            assertEquals(1, number(c, "SELECT nextval('transfers_transfer_id_seq')"));
            Db.verify(c, 0, TransactionMode.SIMPLE);
        }
    }

    @Test void warmupIsExcludedAndCsvAppends(@TempDir Path temp) throws Exception {
        var cfg = AppConfig.parse(System.getenv(), "--thread-count=2", "--strategy=ORDERED",
                "--access-order=SAME", "--transaction-mode=COMPLEX", "--output-path=" + temp);
        try (var c = db.open()) {
            var generator = new WorkloadGenerator(cfg, db);
            var warm = generator.run(1);
            assertTrue(warm.metrics().successful() > 0);
            Db.reset(c);
            var csv = new CsvExport();
            for (int i = 1; i <= 2; i++) {
                var start = Instant.now();
                var phase = generator.run(1);
                var m = phase.metrics();
                assertEquals(m.started(), m.successful());
                assertTrue(m.successful() > 0);
                assertTrue(phase.monitor().polls() > 0);
                assertEquals(0, phase.monitor().cycles());
                assertEquals(m.successful(), number(c, "SELECT count(*) FROM transfers WHERE from_account_id=1"));
                Db.verify(c, m.successful(), TransactionMode.COMPLEX);
                Path file = csv.save(cfg, i, UUID.randomUUID(), start, phase);
                assertEquals(2, Files.readAllLines(file).size());
                Db.reset(c);
            }
            assertEquals(3, Files.readAllLines(temp.resolve("summary.csv")).size());
        }
    }
}
