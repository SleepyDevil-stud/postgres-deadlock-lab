package lab.deadlock.monitor;

import java.util.*;

/** Ориентированный граф ожидания. Первый PID цикла всегда минимальный. */
public final class WaitGraph {
    private final Map<Integer, Set<Integer>> edges = new TreeMap<>();

    public void add(int waiter, int blocker) {
        edges.computeIfAbsent(waiter, k -> new TreeSet<>()).add(blocker);
    }

    /** DFS ищет минимальные циклы без хорд. Цепочки через лишних участников очереди исключаются. */
    public Set<List<Integer>> cycles() {
        var found = new LinkedHashSet<List<Integer>>();
        var reverse = new HashMap<Integer, Set<Integer>>();
        edges.forEach((pid, targets) -> targets.forEach(target ->
                reverse.computeIfAbsent(target, k -> new HashSet<>()).add(pid)));
        for (int root : edges.keySet()) {
            // Отсекаем ветви, по которым нельзя вернуться в начало.
            Set<Integer> reachable = new HashSet<>();
            collect(root, root, reverse, reachable);
            dfs(root, root, reachable, new LinkedHashSet<>(), found);
        }
        return found;
    }

    private void collect(int root, int vertex, Map<Integer, Set<Integer>> reverse, Set<Integer> seen) {
        if (vertex < root || !seen.add(vertex)) return;
        for (int next : reverse.getOrDefault(vertex, Set.of())) collect(root, next, reverse, seen);
    }

    private void dfs(int root, int current, Set<Integer> reachable,
                     LinkedHashSet<Integer> path, Set<List<Integer>> found) {
        path.add(current);
        Set<Integer> targets = edges.getOrDefault(current, Set.of());
        if (targets.contains(root)) {
            found.add(List.copyOf(path));
        } else {
            for (int next : targets) {
                if (!reachable.contains(next) || path.contains(next)) continue;
                // Любая дополнительная дуга между вершинами этого пути образует более короткий цикл.
                boolean chord = false;
                for (int previous : path) {
                    if ((previous != current && edges.get(previous).contains(next))
                            || (previous != root && edges.get(next).contains(previous))) {
                        chord = true;
                        break;
                    }
                }
                if (!chord) dfs(root, next, reachable, path, found);
            }
        }
        path.remove(current);
    }
}
