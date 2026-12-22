"""Run from any directory: python analyze.py [--v1 FILE --v2 FILE --out DIR]."""

from pathlib import Path
import argparse
import itertools
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
import numpy as np
import pandas as pd

base = Path(__file__).resolve().parent
ap = argparse.ArgumentParser(description="Две полные матрицы стенда PostgreSQL")
for v in ["v1", "v2"]:
    ap.add_argument(
        "--" + v,
        type=Path,
        default=base / "data" / f"summary_{v}.csv",
        help=f"Сводка {v} в формате CSV (по умолчанию data/summary_{v}.csv)",
    )
ap.add_argument(
    "--out",
    type=Path,
    default=base / "report",
    help="Папка для таблиц и графиков (по умолчанию report рядом со скриптом)",
)
args = ap.parse_args()
out = args.out
out.mkdir(exist_ok=True, parents=True)
S = ["PASSIVE", "ORDERED", "ADVISORY", "NOWAIT", "NOWAIT_RETRY"]
C = ["#b44032", "#155ba0", "#087866", "#ac6500", "#703bb0"]
orders = ["SAME", "CROSSED"]
modes = ["SIMPLE", "COMPLEX"]
threads = [4, 8, 16]
keys = ["access_order", "transaction_mode", "threads", "strategy"]


def save(d, name):
    target = out / (name + ".csv")
    if target.resolve() in (args.v1.resolve(), args.v2.resolve()):
        ap.error("Выходной файл совпадает с исходным CSV")
    d.to_csv(
        target,
        encoding="utf-8-sig",
        index=False,
        sep=";",
        decimal=",",
        float_format="%.8f",
    )


def read(path, v):
    if path.suffix.lower() != ".csv" or not path.is_file():
        ap.error(f"--v{v}: нужен существующий файл CSV. Указано {path.resolve()}")
    d = pd.read_csv(path, compression=None)
    required = set(
        keys
        + [
            "run_id",
            "repeat",
            "seed",
            "duration_sec",
            "warmup_sec",
            "monitor_interval_ms",
            "account_delay_ms",
            "elapsed_sec",
            "started",
            "successful",
            "attempts",
            "retries",
            "skipped",
            "failed",
            "other_errors",
            "insufficient",
            "deadlock_failed",
            "deadlocks_40p01",
            "cycles",
            "matched",
            "tps",
            "mean_ms",
            "p50_ms",
            "p95_ms",
            "p99_ms",
            "first_seen_to_40p01_ms",
            "polls",
            "poll_ms",
            "lock_samples",
            "observed_hold_ms",
        ]
    )
    if v == 2:
        required.add("conflicts_55p03")
    if required.difference(d.columns):
        ap.error(
            f"--v{v}: отсутствуют столбцы {sorted(required.difference(d.columns))}. Нужна исходная сводка стенда с разделителем запятая."
        )

    def check(x, msg):
        if not np.all(x):
            ap.error(f"v{v}: проверка не пройдена — {msg}")

    plan = set(itertools.product(orders, modes, threads, S[: 3 + v], [1, 2, 3]))
    check(
        len(d) == len(plan)
        and set(d[keys + ["repeat"]].itertuples(index=False, name=None)) == plan,
        f"ожидается {len(plan)} строк, одна на каждое сочетание параметров и номер повтора. Получено {len(d)}",
    )
    check(d.run_id.is_unique, "run_id")
    check(
        (d.seed == 41 + d.repeat)
        & (d.duration_sec == 30)
        & (d.warmup_sec == 5)
        & (d.monitor_interval_ms == 50)
        & (d.account_delay_ms == 2),
        "параметры",
    )
    check(d.started == d.successful + d.failed + d.skipped, "исходы")
    check(d.failed == d.other_errors + d.insufficient + d.deadlock_failed, "отказы")
    check(d.attempts == d.started + d.retries, "попытки")
    check(np.isclose(d.tps, d.successful / d.elapsed_sec, rtol=1e-8), "TPS")
    check((d.p50_ms <= d.p95_ms) & (d.p95_ms <= d.p99_ms), "перцентили")
    check((d.matched <= d.cycles) & (d.matched <= d.deadlocks_40p01), "сопоставления")
    check(
        d.deadlocks_40p01
        == d.deadlock_failed + d.retries.where(d.strategy == "PASSIVE", 0),
        "40P01",
    )
    if v == 2:
        check(
            d.conflicts_55p03
            == d.skipped + d.retries.where(d.strategy == "NOWAIT_RETRY", 0),
            "55P03",
        )
    d["version"] = "v" + str(v)
    for col, name in [
        ("successful", "success"),
        ("skipped", "skip"),
        ("failed", "failure"),
    ]:
        d[name + "_pct"] = 100 * d[col] / d.started
    d["attempts_per_op"] = d.attempts / d.started
    d["attempts_per_success"] = d.attempts / d.successful.replace(0, np.nan)
    d["deadlock_pct"] = 100 * d.deadlocks_40p01 / d.attempts
    if v == 2:
        d["conflict_pct"] = 100 * d.conflicts_55p03 / d.attempts
    return d


a, b = read(args.v1, 1), read(args.v2, 2)
allruns = pd.concat([a, b], ignore_index=True)
save(allruns, "01_runs")
metrics = [
    "tps",
    "success_pct",
    "skip_pct",
    "failure_pct",
    "mean_ms",
    "p50_ms",
    "p95_ms",
    "p99_ms",
    "attempts_per_op",
    "attempts_per_success",
    "deadlock_pct",
    "conflict_pct",
]
group = allruns.groupby(["version"] + keys)
g = (
    group[metrics]
    .mean()
    .join(group.tps.agg(["std", "min", "max", "median"]).add_prefix("tps_"))
    .join(group.p95_ms.std().rename("p95_sd"))
)
save(g.reset_index(), "02_conditions")
save(
    allruns.groupby(["version", "access_order", "strategy"])[metrics]
    .mean()
    .reset_index(),
    "03_direction",
)
save(allruns[allruns.other_errors > 0], "04_other_errors")
counts = [
    "started",
    "successful",
    "attempts",
    "retries",
    "skipped",
    "failed",
    "other_errors",
    "deadlock_failed",
    "deadlocks_40p01",
    "conflicts_55p03",
    "cycles",
    "matched",
]
tot = allruns.groupby(["version", "strategy"])[counts].sum(min_count=1)
tot["pooled_success_pct"] = 100 * tot.successful / tot.started
save(tot.reset_index(), "05_totals")
mon = allruns[(allruns.deadlocks_40p01 > 0) | (allruns.cycles > 0)].copy()
mon["matched_errors_pct"] = 100 * mon.matched / mon.deadlocks_40p01.replace(0, np.nan)
mon["matched_cycles_pct"] = 100 * mon.matched / mon.cycles.replace(0, np.nan)
save(
    mon[
        ["version", "run_id"]
        + keys
        + [
            "repeat",
            "cycles",
            "matched",
            "deadlocks_40p01",
            "matched_errors_pct",
            "matched_cycles_pct",
            "first_seen_to_40p01_ms",
            "polls",
            "poll_ms",
            "lock_samples",
            "observed_hold_ms",
        ]
    ],
    "06_monitor",
)
w = g.loc["v2"].reset_index()


def compare(x, y):
    z = x[["tps", "success_pct", "p95_ms"]].join(
        y[["tps", "success_pct", "p95_ms"]],
        how="inner",
        lsuffix="_before",
        rsuffix="_after",
    )
    z["tps_change_pct"] = 100 * (z.tps_after / z.tps_before - 1)
    z["success_change_pp"] = z.success_pct_after - z.success_pct_before
    return z.reset_index()


save(compare(g.loc["v1"], g.loc["v2"]), "07_versions")
save(
    compare(
        g.loc["v1"].groupby("strategy").mean(), g.loc["v2"].groupby("strategy").mean()
    ),
    "08_versions_overall",
)
pair = b.pivot(index=keys[:3] + ["repeat"], columns="strategy", values="tps")
retry = compare(
    g.loc["v2"].xs("NOWAIT", level="strategy"),
    g.loc["v2"].xs("NOWAIT_RETRY", level="strategy"),
)
retry["wins_of_3"] = (
    (pair.NOWAIT_RETRY > pair.NOWAIT).groupby(level=[0, 1, 2]).sum().to_numpy()
)
save(retry, "09_retry")
save(
    allruns.groupby(
        ["version", "repeat", "transaction_mode", "access_order", "strategy"]
    )[metrics]
    .mean()
    .reset_index(),
    "10_repeats",
)
save(
    b.groupby(["transaction_mode", "repeat"]).tps.mean().unstack().reset_index(),
    "11_drift",
)
save(
    allruns.groupby(["version", "transaction_mode", "strategy"])[metrics]
    .mean()
    .reset_index(),
    "12_complexity",
)

plt.rcParams.update(
    {
        "font.size": 10,
        "font.family": "DejaVu Sans",
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.spines.left": False,
        "axes.spines.bottom": False,
        "axes.axisbelow": True,
        "text.color": "#152b43",
        "axes.labelcolor": "#152b43",
        "xtick.color": "#32475a",
        "ytick.color": "#32475a",
        "svg.fonttype": "none",
    }
)


def canvas(title, note, size=(12, 6.6)):
    fig = plt.figure(figsize=size)
    fig.text(0.04, 0.925, title, weight="bold", size=17)
    fig.text(0.04, 0.865, note, size=10.5)
    return fig


def finish(fig, name):
    for ext in ["png", "svg"]:
        fig.savefig(out / (name + "." + ext), dpi=250, facecolor="white")
    plt.close(fig)


def legend(fig, ids=range(5)):
    fig.legend(
        handles=[Line2D([], [], color=C[i], lw=3, label=S[i]) for i in ids],
        loc="lower center",
        ncol=5,
        frameon=False,
        bbox_to_anchor=(0.5, 0.008),
    )


def fmt(x):
    return (f"{x:.2f}" if abs(x) < 10 else f"{x:.1f}").replace(".", ",")


def heat(data, k, title, note, name):
    fig = canvas(title, note, (11, 7.3))
    ax = fig.add_axes([0.21, 0.08, 0.75, 0.70])
    m = data.pivot(index=keys[:3], columns="strategy", values=k).reindex(
        index=list(itertools.product(orders, modes, threads)), columns=S
    )
    vals = m.to_numpy()
    norm = matplotlib.colors.Normalize(0, vals.max())
    ax.imshow(vals, cmap="Blues", aspect="auto", norm=norm)
    ax.set_xticks(range(5), S, fontsize=10, weight="bold")
    ax.xaxis.tick_top()
    ax.set_yticks(
        range(12),
        [f"{o}   {t}   {n:2}" for o, t, n in m.index],
        fontfamily="DejaVu Sans Mono",
        fontsize=9,
    )
    ax.tick_params(length=0, pad=8)
    for (r, c), v in np.ndenumerate(vals):
        ax.text(
            c,
            r,
            fmt(v),
            ha="center",
            va="center",
            color="white" if norm(v) > 0.58 else "#102d48",
            weight="bold" if v == max(vals[r]) else "normal",
        )
    for r in [2.5, 5.5, 8.5]:
        ax.axhline(r, color="white", lw=3)
    finish(fig, name)


heat(
    w,
    "tps",
    "Пропускная способность пяти стратегий",
    "Серия v2. Среднее за три повтора, успешных переводов в секунду. Справа от режима указано число потоков.",
    "fig1_tps",
)
heat(
    w,
    "success_pct",
    "Доля успешных переводов, %",
    "Серия v2. Среднее трёх долей. Доля рассчитана от числа начатых переводов.",
    "fig2_success",
)
fig = canvas(
    "Как меняется TPS при увеличении числа потоков",
    "Серия v2. Точки показывают среднее трёх повторов. Шкала TPS общая для всех панелей.",
    (11, 8),
)
axes = fig.subplots(2, 2, sharey=True)
fig.subplots_adjust(left=0.09, right=0.96, top=0.78, bottom=0.14, hspace=0.48)
for ax, (o, m) in zip(axes.flat, itertools.product(orders, modes)):
    t = w[(w.access_order == o) & (w.transaction_mode == m)]
    for i, s in enumerate(S):
        ax.plot(
            range(3),
            t[t.strategy == s].sort_values("threads").tps,
            marker="os^DX"[i],
            color=C[i],
            lw=2,
        )
    ax.set(
        xticks=range(3),
        xticklabels=threads,
        ylim=(0, max(1, w.tps.max() * 1.1)),
        xlabel="Рабочих потоков",
        ylabel="TPS",
    )
    ax.set_title(o + " / " + m, weight="bold")
    ax.grid(axis="y", alpha=0.3)
legend(fig)
finish(fig, "fig3_threads")
fig = canvas(
    "Время обработки операций и доля успешных переводов",
    "Серия v2. Средние по 18 запускам на точку. В p95 входят пропуски и отказы. Вертикальная шкала логарифмическая.",
)
axes = fig.subplots(1, 2, sharey=True)
fig.subplots_adjust(left=0.09, right=0.97, top=0.77, bottom=0.2)
for ax, o in zip(axes, orders):
    t = b[b.access_order == o].groupby("strategy")[["success_pct", "p95_ms"]].mean()
    for i, s in enumerate(S):
        ax.scatter(
            *t.loc[s], marker="os^DX"[i], s=90, c=C[i], edgecolor="white", lw=0.8
        )
    ax.set(yscale="log", xlim=(-5, 105), xlabel="Успешные переводы, %")
    ax.set_title(o, weight="bold")
    ax.grid(alpha=0.3)
axes[0].set_ylabel("Среднее значение p95, мс")
legend(fig)
finish(fig, "fig4_latency")


def bars(frame, title, note, name):
    fig = canvas(title, note, (10.6, 5.6))
    ax = fig.add_axes([0.16, 0.13, 0.79, 0.60])
    for j, col in enumerate(frame.columns):
        y = np.arange(len(frame)) + (j - (len(frame.columns) - 1) / 2) * 0.24
        r = ax.barh(
            y,
            frame[col],
            height=0.21,
            label=str(col),
            color=["#89a5bb", "#105884", "#ae5128"][j],
        )
        ax.bar_label(r, labels=[fmt(x) for x in frame[col]], padding=4)
    ax.set_yticks(range(len(frame)), frame.index)
    ax.invert_yaxis()
    ax.grid(axis="x", alpha=0.3)
    ax.set_xlim(0, frame.max().max() * 1.14)
    ax.set_xlabel("Успешных переводов в секунду")
    ax.legend(loc="lower right", bbox_to_anchor=(1, 1), ncol=3, frameon=False)
    finish(fig, name)


bars(
    allruns[allruns.strategy != "NOWAIT_RETRY"]
    .groupby(["strategy", "version"])
    .tps.mean()
    .unstack()
    .loc[S[:4]],
    "Сравнение двух серий по общим стратегиям",
    "По 36 запусков на столбец. В расчёт входят четыре стратегии, общие для обеих серий.",
    "fig5_versions",
)
bars(
    b.groupby(["transaction_mode", "repeat"])
    .tps.mean()
    .unstack()
    .rename(columns=lambda x: f"Повтор {x}"),
    "Разброс TPS между повторами",
    "Серия v2. В каждом столбце усреднены одни и те же 30 конфигураций заданной сложности.",
    "fig6_repeats",
)
bars(
    b[b.strategy.str.startswith("NOWAIT")]
    .groupby(["access_order", "strategy"])
    .tps.mean()
    .unstack(),
    "Повторы при 55P03 и направление перевода",
    "Серия v2. Средний TPS по 18 запускам для каждой стратегии и направления.",
    "fig7_retry",
)
fig = canvas(
    "Дедлоки PASSIVE при встречных переводах",
    "Серия v2. Суммы по шести запускам на каждое число потоков. Эпизоды циклов и ошибки имеют разные единицы учёта.",
)
ax = fig.add_axes([0.1, 0.14, 0.86, 0.58])
tab = (
    b[(b.strategy == "PASSIVE") & (b.access_order == "CROSSED")]
    .groupby("threads")[["deadlocks_40p01", "cycles", "matched"]]
    .sum()
)
for j, l in enumerate(["Ошибки 40P01", "Эпизоды циклов", "Сопоставленные пары"]):
    ax.bar_label(
        ax.bar(
            np.arange(3) + (j - 1) * 0.25,
            tab.iloc[:, j],
            0.24,
            color=["#a94332", "#155ba0", "#087866"][j],
            label=l,
        ),
        padding=3,
    )
ax.set_ylim(0, max(1, tab.max().max() * 1.15))
ax.set_xticks(range(3), threads)
ax.set_xlabel("Рабочих потоков")
ax.grid(axis="y", alpha=0.25)
ax.legend(loc="lower center", bbox_to_anchor=(0.5, 1.04), ncol=3, frameon=False)
finish(fig, "fig8_monitor")
print("OK:", out)
