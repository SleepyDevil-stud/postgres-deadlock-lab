package lab.deadlock;

import lab.deadlock.config.AppConfig;
import lab.deadlock.metrics.MetricsCollector;
import lab.deadlock.monitor.Observations;
import lab.deadlock.monitor.WaitGraph;
import lab.deadlock.strategy.Strategy.*;
import org.junit.jupiter.api.Test;

import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

/** Проверки без сервера БД. */
class StandTest {
    @Test void defaultsOverridesAndLimits() {
        var c = AppConfig.parse(Map.of());
        assertEquals(8, c.threadCount());
        assertEquals(30, c.durationSec());
        assertEquals(5, c.warmupSec());
        assertEquals(50, c.monitorIntervalMs());
        assertEquals(AppConfig.Kind.PASSIVE, c.strategy());
        var changed = AppConfig.parse(Map.of("THREAD_COUNT", "2"), "--thread-count=12", "--warmupSec=0");
        assertEquals(12, changed.threadCount());
        assertEquals(0, changed.warmupSec());
        assertFalse(changed.toString().contains(changed.database().password()));
        for (String bad : List.of("--thread-count=0", "--duration-sec=0", "--warmup-sec=-1", "--strategy=bad",
                "--matrix=maybe", "--unknown=3", "--account-delay-ms=-2", "--monitor-interval-ms=0"))
            assertThrows(IllegalArgumentException.class, () -> AppConfig.parse(Map.of(), bad));
    }

    @Test void matrixIsCompleteAndRepeatable() {
        var c = AppConfig.parse(Map.of("MATRIX", "true", "REPETITIONS", "3"));
        var plan = ExperimentRunner.plan(c, 1);
        assertEquals(60, plan.size());
        assertEquals(60, new HashSet<>(plan).size());
        assertEquals(plan, ExperimentRunner.plan(c, 1));
        assertTrue(ExperimentRunner.plan(c, 2).stream().allMatch(item -> item.randomSeed() == 43));
    }

    @Test void dfsHandlesChainsAndOverlappingCycles() {
        var graph = new WaitGraph();
        graph.add(12, 8);
        graph.add(8, 5);
        graph.add(5, 3);
        graph.add(12, 3);
        assertTrue(graph.cycles().isEmpty());
        graph.add(5, 12);
        assertEquals(Set.of(List.of(5, 12, 8)), graph.cycles());
        graph.add(3, 5);
        graph.add(3, 5);
        // 3 -> 5 -> 12 -> 3 содержит более короткое замыкание 5 -> 3.
        assertEquals(Set.of(List.of(5, 12, 8), List.of(3, 5)), graph.cycles());
    }

    @Test void longQueueKeepsOnlyDirectConflict() {
        var graph = new WaitGraph();
        for (int pid = 2; pid <= 64; pid++) {
            for (int ahead = 1; ahead < pid; ahead++) graph.add(pid, ahead);
        }
        graph.add(1, 64);
        assertEquals(Set.of(List.of(1, 64)), graph.cycles());
    }

    @Test void continuousCycleIsOneEpisodeAndUnknownDurationIsBlank() {
        var o = new Observations();
        var cycle = Set.of(List.of(2, 4));
        long t = System.nanoTime();
        o.sample(t, cycle, Map.of(2, "query"), Set.of("a"));
        o.sample(t + 2_000_000, cycle, Map.of(), Set.of("a"));
        o.sample(t + 4_000_000, Set.of(), Map.of(), Set.of());
        o.sample(t + 5_000_000, cycle, Map.of(), Set.of("b"));
        var r = o.report(List.of(new Observations.Deadlock(4, t + 3_000_000),
                new Observations.Deadlock(8, t + 6_000_000)), t + 9_000_000);
        assertEquals(2, r.cycles());
        assertEquals(1, r.matched());
        assertEquals(3.0, r.detectionMs());
        assertEquals(2.0, r.holdMs());
        assertEquals(1, r.lockSamples());
        assertEquals(3, r.events().size());
        var empty = new Observations().report(List.of(), t);
        assertNull(empty.holdMs());
        assertNull(empty.detectionMs());
    }

    @Test void ambiguousPidIsNotAssignedToEitherCycle() {
        var o = new Observations();
        long t = System.nanoTime();
        o.sample(t, Set.of(List.of(2, 3), List.of(2, 4)), Map.of(), Set.of());
        var r = o.report(List.of(new Observations.Deadlock(2, t + 1)), t + 2);
        assertEquals(0, r.matched());
        assertNull(r.detectionMs());
    }

    @Test void metricsCountLogicalOperationsAndAllAttempts() {
        var m = new MetricsCollector();
        assertNull(m.summary(1000).p50Ms());
        for (int i = 1; i <= 100; i++) {
            m.begin();
            Status status = switch (i) {
                case 1 -> Status.SKIPPED;
                case 2 -> Status.INSUFFICIENT;
                case 3 -> Status.ERROR;
                case 4 -> Status.DEADLOCK_FAILED;
                default -> Status.SUCCESS;
            };
            m.finish(10, new Result(status, i == 5 ? 2 : 1, null, i * 1_000_000L,
                    i == 4 || i == 5 ? List.of(123L) : List.of(), i == 1 ? 1 : 0));
        }
        var s = m.summary(2_000_000_000L);
        assertEquals(100, s.started());
        assertEquals(96, s.successful());
        assertEquals(101, s.attempts());
        assertEquals(1, s.retries());
        assertEquals(2, s.deadlocks());
        assertEquals(1, s.skipped());
        assertEquals(1, s.conflicts55p03());
        assertEquals(3, s.failed());
        assertEquals(48, s.tps());
        assertEquals(50.5, s.meanMs());
        assertEquals(50.0, s.p50Ms());
        assertEquals(95.0, s.p95Ms());
        assertEquals(99.0, s.p99Ms());
    }
}
