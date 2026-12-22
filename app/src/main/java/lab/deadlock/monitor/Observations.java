package lab.deadlock.monitor;

import java.time.Instant;
import java.util.*;
import java.util.stream.Collectors;

/** История снимков одной фазы. До завершения опроса её изменяет только монитор. */
public final class Observations {
    public record Deadlock(int pid, long nanos) {}
    public record Event(String type, Instant observedUtc, String dependencies, String queries,
                        Integer victimPid, Instant errorUtc, Double delayMs) {}
    public record Report(int cycles, int matched, Double detectionMs, int polls, Double pollMs,
                         long lockSamples, Double holdMs, List<Event> events) {}
    private record Cycle(long first, List<Integer> pids, String queries) {}
    private record Interval(Cycle cycle, long until) {}
    private record Lock(long first, long last) {}

    private final long origin = System.nanoTime();
    private final Instant utc = Instant.now();
    private final Map<List<Integer>, Cycle> active = new LinkedHashMap<>();
    private final List<Interval> finished = new ArrayList<>();
    private final Map<String, Lock> locks = new HashMap<>();
    private long holdNs, lockSamples, pollNs;
    private int polls;

    /** Повторный снимок того же пути продлевает интервал, исчезновение завершает его. */
    public void sample(long time, Set<List<Integer>> cycles, Map<Integer, String> queries, Set<String> granted) {
        active.entrySet().removeIf(entry -> {
            if (cycles.contains(entry.getKey())) return false;
            finished.add(new Interval(entry.getValue(), time));
            return true;
        });
        for (var path : cycles) {
            active.computeIfAbsent(path, ids -> new Cycle(time, ids, ids.stream()
                    .map(pid -> pid + " " + queries.getOrDefault(pid, "?").replaceAll("\\s+", " "))
                    .collect(Collectors.joining(" / "))));
        }

        // Для одного снимка длина интервала неизвестна. Незавершённые серии тоже исключаем.
        locks.entrySet().removeIf(entry -> {
            if (granted.contains(entry.getKey())) return false;
            var lock = entry.getValue();
            if (lock.last > lock.first) {
                holdNs += lock.last - lock.first;
                lockSamples++;
            }
            return true;
        });
        for (var key : granted) locks.compute(key, (k, old) -> new Lock(old == null ? time : old.first, time));
    }

    public void pollCompleted(long nanos) {
        polls++;
        pollNs += nanos;
    }

    private Instant instant(long nano) { return utc.plusNanos(nano - origin); }

    /** Одно событие связывается максимум с одним эпизодом, только по PID и окну наблюдения. */
    public Report report(List<Deadlock> errors, long end) {
        var intervals = new ArrayList<>(finished);
        active.values().forEach(c -> intervals.add(new Interval(c, end)));
        var matches = new HashMap<Cycle, Deadlock>();
        var events = new ArrayList<Event>();
        double total = 0;
        var ordered = errors.stream().sorted(Comparator.comparingLong(Deadlock::nanos)).toList();
        var pending = new ArrayList<Interval>();
        var byStart = intervals.stream().sorted(Comparator.comparingLong(i -> i.cycle.first)).iterator();
        Interval next = byStart.hasNext() ? byStart.next() : null;
        for (Deadlock e : ordered) {
            while (next != null && next.cycle.first <= e.nanos) {
                pending.add(next);
                next = byStart.hasNext() ? byStart.next() : null;
            }
            pending.removeIf(i -> i.until < e.nanos);
            var candidates = pending.stream().filter(i -> i.cycle.pids.contains(e.pid)).toList();
            if (candidates.size() == 1 && !matches.containsKey(candidates.getFirst().cycle)) {
                Cycle c = candidates.getFirst().cycle;
                matches.put(c, e);
                total += (e.nanos - c.first) / 1e6;
            } else {
                events.add(new Event("40P01", null, null, null, e.pid, instant(e.nanos), null));
            }
        }
        for (var i : intervals) {
            Cycle c = i.cycle;
            Deadlock e = matches.get(c);
            String path = c.pids.stream().map(String::valueOf).collect(Collectors.joining(" -> "))
                    + " -> " + c.pids.getFirst();
            events.add(new Event("CYCLE", instant(c.first), path, c.queries, e == null ? null : e.pid,
                    e == null ? null : instant(e.nanos), e == null ? null : (e.nanos - c.first) / 1e6));
        }
        return new Report(intervals.size(), matches.size(), matches.isEmpty() ? null : total / matches.size(),
                polls, polls == 0 ? null : pollNs / 1e6 / polls,
                lockSamples, lockSamples == 0 ? null : holdNs / 1e6 / lockSamples, List.copyOf(events));
    }
}
