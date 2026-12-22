"""Сводные графики по журналам PostgreSQL-стенда. Python 3.10+."""

import argparse
import csv
import math
from pathlib import Path
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

BASE = Path(__file__).resolve().parent
COLORS = ["#145c95", "#b64c25"]
VERSIONS = ["v1", "v2"]


def read_series(folder, summary, version):
    if not folder.is_dir():
        raise ValueError(f"Нет папки {folder}")
    if summary is None:
        summary = folder / "summary.csv"
        if not summary.is_file():
            summary = BASE / "data" / f"summary_{version}.csv"
    if summary.suffix.lower() != ".csv" or not summary.is_file():
        raise ValueError(f"Нужна сводка {summary}. Задай --summary-{version}")
    df = pd.read_csv(summary, compression=None, dtype={"run_id": str})
    if df.run_id.duplicated().any() or df.run_id.isna().any():
        raise ValueError(f"{summary}: пустой или повторный run_id")
    expected = df.loc[(df.cycles + df.deadlocks_40p01) > 0].set_index("run_id")
    files = {f.stem[7:]: f for f in folder.glob("events_*.csv") if f.is_file()}
    extra = set(files) - set(expected.index)
    missing = set(expected.index) - set(files)
    if extra or missing:
        raise ValueError(
            f"{version}: проверь пару папки и сводки. Лишние ({len(extra)}): {sorted(extra)[:4]}. Отсутствуют ({len(missing)}): {sorted(missing)[:4]}"
        )
    if not files:
        raise ValueError(f"{version}: нет событий для анализа")
    runs, episodes = [], []
    for rid, row in expected.iterrows():
        file = files[rid]
        meta = dict(
            version=version,
            run_id=rid,
            threads=int(row.threads),
            mode=row.transaction_mode,
            direction=row.access_order,
            strategy=row.strategy,
            repeat=int(row["repeat"]),
        )
        delays = []
        cycles = errors = 0
        with file.open(encoding="utf-8-sig", newline="") as src:
            reader = csv.DictReader(src)
            for e in reader:
                location = f"{file.name}, строка {reader.line_num}"
                if e["type"] == "40P01":
                    if not e["victim_pid"] or not e["error_utc"] or e["delay_ms"]:
                        raise ValueError(location + ": неполная запись 40P01")
                    errors += 1
                    continue
                if e["type"] != "CYCLE":
                    raise ValueError(location + ": неизвестный тип события")
                path = [p.strip() for p in e["dependencies"].split("->")]
                if (
                    len(path) < 3
                    or path[0] != path[-1]
                    or len(set(path[:-1])) != len(path) - 1
                    or not all(p.isdigit() for p in path)
                ):
                    raise ValueError(location + ": некорректный путь PID")
                cycles += 1
                linked = bool(e["victim_pid"])
                if linked != bool(e["delay_ms"]) or linked != bool(e["error_utc"]):
                    raise ValueError(location + ": неполное сопоставление")
                delay = np.nan
                if linked:
                    errors += 1
                    delay = float(e["delay_ms"])
                    delta = (
                        pd.Timestamp(e["error_utc"]) - pd.Timestamp(e["first_seen_utc"])
                    ).value / 1e6
                    if (
                        e["victim_pid"] not in path
                        or delay < 0
                        or not math.isclose(delay, delta, abs_tol=1e-6)
                    ):
                        raise ValueError(location + ": проверь время или PID жертвы")
                    delays.append(delay)
                episodes.append(
                    dict(
                        **meta,
                        participants=len(path) - 1,
                        matched=int(linked),
                        delay_ms=delay,
                    )
                )
        if (cycles, errors, len(delays)) != (
            row.cycles,
            row.deadlocks_40p01,
            row.matched,
        ):
            raise ValueError(f"{file}: счётчики не совпадают со сводкой")
        if delays and not math.isclose(
            np.mean(delays), row.first_seen_to_40p01_ms, abs_tol=1e-6
        ):
            raise ValueError(f"{file}: среднее delay_ms не совпадает со сводкой")
        runs.append(
            dict(
                **meta,
                cycles=cycles,
                errors=errors,
                matched=len(delays),
                unpaired_errors=errors - len(delays),
                unpaired_cycles=cycles - len(delays),
            )
        )
    print(f"{version}: {len(runs)} журналов проверено по {summary}")
    return pd.DataFrame(runs), pd.DataFrame(episodes)


def counts(frame, keys):
    t = frame.groupby(keys)[
        ["cycles", "errors", "matched", "unpaired_errors", "unpaired_cycles"]
    ].sum()
    for col in ["errors", "cycles"]:
        t["matched_" + col + "_pct"] = 100 * t.matched / t[col].replace(0, np.nan)
    return t.reset_index()


def plot(out, runs, episodes):
    plt.rcParams.update(
        {
            "font.family": "DejaVu Sans",
            "font.size": 11,
            "axes.spines.top": False,
            "axes.spines.right": False,
            "axes.spines.left": False,
            "axes.spines.bottom": False,
            "axes.axisbelow": True,
            "text.color": "#17314a",
            "svg.fonttype": "none",
        }
    )

    def chart(title, note):
        fig, ax = plt.subplots(figsize=(10.5, 5.6))
        fig.subplots_adjust(left=0.1, right=0.96, bottom=0.15, top=0.72)
        fig.text(0.055, 0.91, title, fontsize=16, weight="bold")
        fig.text(0.055, 0.845, note, fontsize=10.5)
        ax.grid(axis="y", alpha=0.22)
        return fig, ax

    def finish(fig, ax, name):
        ax.legend(
            loc="lower center", bbox_to_anchor=(0.5, 1.015), ncol=5, frameon=False
        )
        for ext in ["png", "svg"]:
            fig.savefig(out / f"{name}.{ext}", dpi=250)
        plt.close(fig)

    # Сравниваем только один тип нагрузки. Остальные события остаются в таблице по запускам.
    r = runs.query("strategy == 'PASSIVE' and direction == 'CROSSED'")
    e = episodes[episodes.run_id.isin(r.run_id)]
    if e.empty:
        raise ValueError("Нет циклов PASSIVE CROSSED")
    idx = ["version", "threads"]
    lengths = e.groupby(idx + ["participants"]).size().unstack(fill_value=0)
    share = lengths.div(lengths.sum(axis=1), axis=0) * 100
    long = lengths.stack().rename("cycles").to_frame()
    long["pct"] = share.stack()
    save(out, long.reset_index(), "03_lengths")
    groups = counts(r, idx)
    save(out, groups, "04_threads")
    delay = e.dropna(subset=["delay_ms"])
    if delay.empty:
        raise ValueError("Нет сопоставленных циклов для графика задержки")

    def rank(p):
        return lambda x: np.sort(x)[math.ceil(len(x) * p) - 1]

    stats = delay.groupby(idx + ["mode"]).delay_ms.agg(
        n="size",
        mean_ms="mean",
        p05_ms=rank(0.05),
        p50_ms=rank(0.5),
        p95_ms=rank(0.95),
        p99_ms=rank(0.99),
    )
    save(out, stats.reset_index(), "05_delay")
    fig, ax = chart(
        "Сколько процессов участвует в наблюдаемом цикле",
        "PASSIVE · CROSSED. Доли всех эпизодов внутри группы. Под столбцом указано число циклов.",
    )
    share = share.sort_index(level=["threads", "version"])
    x = np.arange(len(share))
    bottom = np.zeros(len(share))
    palette = ["#145c95", "#087866", "#ac4624", "#6a4198", "#555768"]
    for i, k in enumerate(share.columns):
        vals = share[k].to_numpy()
        ax.bar(x, vals, 0.72, bottom=bottom, label=f"{k} PID", color=palette[i % 5])
        for j, y in enumerate(vals):
            if y >= 6:
                ax.text(
                    j,
                    bottom[j] + y / 2,
                    f"{y:.1f}%".replace(".", ","),
                    ha="center",
                    va="center",
                    color="white",
                    weight="bold",
                )
        bottom += vals
    ax.set_xticks(
        x, [f"{n} пот. · {v}\nn = {lengths.loc[(v, n)].sum()}" for v, n in share.index]
    )
    ax.set(ylim=(0, 100), ylabel="Доля циклов, %")
    finish(fig, ax, "fig1_lengths")
    fig, ax = chart(
        "Доля ошибок 40P01, сопоставленных с циклами",
        "PASSIVE · CROSSED. Столбцы показывают отношение сумм. Точки показывают долю в каждом запуске.",
    )
    levels = sorted(r.threads.unique())
    for i, v in enumerate(VERSIONS):
        t = groups[groups.version == v].set_index("threads").reindex(levels)
        pos = np.arange(len(levels)) + (i - 0.5) * 0.39
        ax.bar(pos, t.matched_errors_pct, 0.34, label=v, color=COLORS[i], alpha=0.85)
        for j, n in enumerate(levels):
            d = r[(r.version == v) & (r.threads == n) & (r.errors > 0)]
            y = 100 * d.matched / d.errors
            ax.scatter(
                pos[j] + np.linspace(-0.11, 0.11, len(y)),
                y,
                color="#152439",
                edgecolors="white",
                zorder=4,
                s=28,
            )
            if len(y):
                ax.text(
                    pos[j],
                    max(y.max(), t.loc[n, "matched_errors_pct"]) + 2,
                    f"{t.loc[n, 'matched_errors_pct']:.1f}%".replace(".", ","),
                    ha="center",
                    weight="bold",
                )
    ax.set_xticks(range(len(levels)), levels)
    ax.set(ylim=(0, 110), ylabel="Доля от всех 40P01, %", xlabel="Рабочих потоков")
    finish(fig, ax, "fig2_matching")
    fig, ax = chart(
        "От первого наблюдения цикла до регистрации 40P01",
        "PASSIVE · CROSSED. Только сопоставленные пары. Отрезок от p05 до p95, точка показывает p50.",
    )
    labels = []
    for j, (n, m) in enumerate(sorted(set(zip(delay.threads, delay["mode"])))):
        labels.append(f"{n} пот.\n{m}")
        for i, v in enumerate(VERSIONS):
            if (v, n, m) not in stats.index:
                continue
            t = stats.loc[(v, n, m)]
            ax.errorbar(
                j + (i - 0.5) * 0.24,
                t.p50_ms,
                yerr=[[t.p50_ms - t.p05_ms], [t.p95_ms - t.p50_ms]],
                fmt="o",
                capsize=6,
                lw=2.3,
                color=COLORS[i],
                label=v if j == 0 else None,
            )
    ax.set_xticks(range(len(labels)), labels)
    ax.set_ylabel("Интервал, мс")
    ax.margins(x=0.08, y=0.12)
    finish(fig, ax, "fig3_delay")


def save(out, frame, name):
    frame.to_csv(
        out / (name + ".csv"),
        sep=";",
        decimal=",",
        encoding="utf-8-sig",
        index=False,
        float_format="%.8f",
    )


def main():
    parser = argparse.ArgumentParser(
        description="Анализ папок с events_*.csv двух серий"
    )
    for v in VERSIONS:
        parser.add_argument(
            "--" + v,
            type=Path,
            default=BASE / "data" / ("events_" + v),
            help=f"Папка журналов {v}",
        )
        parser.add_argument("--summary-" + v, type=Path, help=f"Путь к сводке {v}")
    parser.add_argument(
        "--out", type=Path, default=BASE / "report_events", help="Папка результатов"
    )
    args = parser.parse_args()
    try:
        pairs = [
            read_series(getattr(args, v), getattr(args, "summary_" + v), v)
            for v in VERSIONS
        ]
        runs, episodes = [pd.concat(items, ignore_index=True) for items in zip(*pairs)]
        if runs.run_id.duplicated().any():
            raise ValueError("Один запуск включён в обе серии")
        args.out.mkdir(exist_ok=True, parents=True)
        save(args.out, runs, "01_runs")
        save(args.out, counts(runs, ["version"]), "02_versions")
        plot(args.out, runs, episodes)
        print("OK:", args.out.resolve())
    except (ValueError, OSError, KeyError, AttributeError) as ex:
        parser.error(str(ex))


if __name__ == "__main__":
    main()
