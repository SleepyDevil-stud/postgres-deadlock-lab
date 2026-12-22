package lab.deadlock.monitor;

import java.sql.*;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** Опрос только PID текущего запуска. Наблюдаемые XID-блокировки не равны блокировкам строк. */
public final class LockMonitor {
    private static final String SNAPSHOT = """
            SELECT a.pid, a.query, pg_blocking_pids(a.pid) AS blockers, l.transactionid::text AS xid
            FROM pg_stat_activity a
            LEFT JOIN pg_locks l ON l.pid = a.pid AND l.granted
                AND l.locktype = 'transactionid' AND l.mode = 'ExclusiveLock'
            WHERE a.datname = current_database() AND a.pid = ANY (?::int[])
            """;
    private final Observations observations = new Observations();

    public Observations observations() { return observations; }

    /** Отсчёт интервала от начала опроса. Завершение фазы прерывает ожидание сразу. */
    public void run(Connection c, Set<Integer> workers, int intervalMs, CountDownLatch done)
            throws SQLException, InterruptedException {
        try (PreparedStatement p = c.prepareStatement(SNAPSHOT)) {
            p.setObject(1, workers.toArray(Integer[]::new));
            do {
                long start = System.nanoTime();
                WaitGraph graph = new WaitGraph();
                Map<Integer, String> queries = new HashMap<>();
                Set<String> granted = new HashSet<>();
                try (ResultSet r = p.executeQuery()) {
                    while (r.next()) {
                        int pid = r.getInt("pid");
                        queries.put(pid, r.getString("query"));
                        for (int blocker : (Integer[]) r.getArray("blockers").getArray()) {
                            if (workers.contains(blocker)) graph.add(pid, blocker);
                        }
                        String xid = r.getString("xid");
                        if (xid != null) granted.add(pid + "/" + xid);
                    }
                }
                var cycles = graph.cycles();
                long firstSeen = System.nanoTime();
                // pg_blocking_pids вызывается для разных PID по очереди. Подтверждаем рёбра
                // вторым чтением, чтобы смена владельца не склеивала две очереди в цикл.
                if (!cycles.isEmpty()) {
                    var check = new WaitGraph();
                    try (ResultSet r = p.executeQuery()) {
                        while (r.next()) {
                            for (int blocker : (Integer[]) r.getArray("blockers").getArray()) {
                                if (workers.contains(blocker)) check.add(r.getInt("pid"), blocker);
                            }
                        }
                    }
                    cycles.retainAll(check.cycles());
                }
                observations.sample(firstSeen, cycles, queries, granted);
                long elapsed = System.nanoTime() - start;
                observations.pollCompleted(elapsed);
                if (done.await(Math.max(0, intervalMs * 1_000_000L - elapsed), TimeUnit.NANOSECONDS)) break;
            } while (done.getCount() > 0);
        }
    }
}
