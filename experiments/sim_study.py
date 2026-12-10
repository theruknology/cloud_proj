"""The simulation study: conditions the laptop testbed cannot host.

    python -m experiments.sim_study              run what is missing, then draw
    python -m experiments.sim_study --plot-only  redraw from saved numbers

Five parts, all in results/sim/:

  validation  the simulator against the real Q2 measurements, same seeds
  map         every strategy over a grid of step lengths and failure rates, 50 workers
  shift       a failure rate that swings between calm and storm, and how much
              failure history the adaptive policy should look at
  ablation    the adaptive policy with parts removed, with enough runs for tight intervals
  scale       3 to 1000 workers at the same failure rate per machine
"""
from __future__ import annotations

import argparse
import json
import math
import os
import statistics
from multiprocessing import Pool
from pathlib import Path

from sim.simulator import SimConfig, Timing, simulate

from .common import (GRID, INK, NEUTRAL, STRATEGY_COLORS, aggregate, bar_color, label_bars, load_results, markdown_table,
                     new_figure, save_figure, strategy_color, strategy_label)
from .q2_interval import SHAPES
from .q2_interval import _key as q2_key

OUT = Path("results/sim")

# -- the grids ---------------------------------------------------------------

MAP_WORKERS = 50
MAP_WORK = 60.0                                   # seconds of work per workflow
MAP_STEPS = [0.02, 0.1, 0.5, 2.5]                 # step length, seconds
MAP_MTBF = [20, 60, 200, 600, 2000, 6000]         # seconds between failures of one machine
MAP_FIXED = ["every_k:1", "every_k:4", "every_k:16", "every_k:64", "every_k:256", "restart"]
MAP_SEEDS = 6
# Policies taken from industry practice (see the report): a fixed share of time spent on saves, as in
# CheckFreq, and a fixed time between saves, as a stream processor is configured.
INDUSTRY = ["budget:0.05", "budget:0.035", "every_t:1", "every_t:10"]
INDUSTRY_SHOWN = ["every_k:1", "budget:0.05", "budget:0.035", "every_t:1", "every_t:10", "adaptive"]
COSTLY_STEPS = [0.1, 0.5]                         # the same map again where one save costs 50 ms
COSTLY_STRATEGIES = ["every_k:1", "every_k:16", "restart", *INDUSTRY, "adaptive", "oracle"]
COSTLY_TIMING = Timing(save_base=0.05)

SHIFT_WORKERS = 50
SHIFT_SCHEDULE = [[60, 120.0], [120, 0.6], [180, 120.0], [240, 0.6], [None, 120.0]]   # cluster-wide gaps
SHIFT_FIXED = ["every_k:1", "every_k:4", "every_k:16", "every_k:64", "restart"]
SHIFT_WINDOWS = [5, 15, 30, 60, 120, 300]
SHIFT_SEEDS = 10

ABLATION_CASES = {   # name -> (title, durations, mtbf of one machine, timing)
    "mixed": ("Mixed step lengths", ([0.05] * 19 + [1.0]) * 30, 60, Timing()),
    "costly": ("Saves that cost 50 ms", [0.1] * 600, 600, Timing(save_base=0.05)),
    "storm": ("Failures every 20 s per machine", [0.1] * 600, 20, Timing()),
}
ABLATION_VARIANTS = ["adaptive", "adaptive_nolook", "adaptive_nofail", "adaptive_nocost", "oracle"]
ABLATION_WORKERS = 30
ABLATION_SEEDS = 20

SCALE_WORKERS = [3, 10, 30, 100, 300, 1000]
SCALE_MTBF = 300                                  # seconds between failures of one machine
SCALE_STRATEGIES = ["every_k:1", "every_k:16", "restart", "adaptive", "oracle"]
SCALE_SEEDS = 4


def _oracle(strategy: str, machine_mtbf) -> str:
    return f"oracle:{machine_mtbf}" if strategy == "oracle" else strategy


def tasks(quick: bool = False) -> dict:
    """Every simulation to run: key -> SimConfig. Keys are what the plots look results up by."""
    out = {}
    seeds = lambda n: range(1, (2 if quick else n) + 1)

    for (shape, mtbf, strategy) in _real_q2():
        for seed in (1, 2, 3):
            out[f"validation|{shape}|{mtbf}|{strategy}|{seed}"] = SimConfig(
                durations=SHAPES[shape], count=15, strategy=strategy, mtbf=mtbf, seed=seed)

    for step in (MAP_STEPS[1:3] if quick else MAP_STEPS):
        for mtbf in (MAP_MTBF[::3] if quick else MAP_MTBF):
            for strategy in MAP_FIXED + INDUSTRY + ["adaptive", "oracle"]:
                for seed in seeds(MAP_SEEDS):
                    out[f"map|{step}|{mtbf}|{strategy}|{seed}"] = SimConfig(
                        durations=[step] * round(MAP_WORK / step), count=MAP_WORKERS, strategy=_oracle(strategy, mtbf),
                        workers=MAP_WORKERS, mtbf=mtbf / MAP_WORKERS, seed=seed, horizon=20_000)
            if step in COSTLY_STEPS:
                for strategy in COSTLY_STRATEGIES:
                    for seed in seeds(MAP_SEEDS):
                        out[f"costly|{step}|{mtbf}|{strategy}|{seed}"] = SimConfig(
                            durations=[step] * round(MAP_WORK / step), count=MAP_WORKERS, strategy=_oracle(strategy, mtbf),
                            workers=MAP_WORKERS, mtbf=mtbf / MAP_WORKERS, seed=seed, horizon=20_000, timing=COSTLY_TIMING)

    for seed in seeds(SHIFT_SEEDS):
        base = dict(durations=[0.1] * 600, count=SHIFT_WORKERS * 4, workers=SHIFT_WORKERS, mtbf=SHIFT_SCHEDULE, seed=seed, horizon=20_000)
        for strategy in SHIFT_FIXED:
            out[f"shift|{strategy}|0|{seed}"] = SimConfig(strategy=strategy, **base)
        for window in SHIFT_WINDOWS:
            out[f"shift|adaptive|{window}|{seed}"] = SimConfig(strategy="adaptive", window=window, **base)

    for case, (_, durations, mtbf, timing) in ABLATION_CASES.items():
        for variant in ABLATION_VARIANTS:
            for seed in seeds(ABLATION_SEEDS):
                out[f"ablation|{case}|{variant}|{seed}"] = SimConfig(
                    durations=durations, count=ABLATION_WORKERS * 2, strategy=_oracle(variant, mtbf), workers=ABLATION_WORKERS,
                    mtbf=mtbf / ABLATION_WORKERS, seed=seed, timing=timing, horizon=20_000)

    for workers in (SCALE_WORKERS[:3] if quick else SCALE_WORKERS):
        for strategy in SCALE_STRATEGIES:
            for seed in seeds(SCALE_SEEDS):
                out[f"scale|{workers}|{strategy}|{seed}"] = SimConfig(
                    durations=[0.1] * 600, count=workers * 2, strategy=_oracle(strategy, SCALE_MTBF), workers=workers,
                    mtbf=SCALE_MTBF / workers, seed=seed, horizon=20_000)
    return out


def _real_q2() -> dict:
    results = load_results("results/q2")
    return aggregate(results, by=q2_key, value="run_seconds.mean") if results else {}


def _run(item):
    key, config = item
    out = simulate(config)
    out["run_seconds"].pop("values")
    return key, out


def run_missing(path: Path, quick: bool, processes: int) -> dict:
    data = json.loads(path.read_text()) if path.exists() else {}
    todo = [(k, c) for k, c in tasks(quick).items() if k not in data]
    if todo:
        print(f"== {len(todo)} simulations to run on {processes} processes")
        todo.sort(key=lambda kc: -kc[1].workers * len(kc[1].durations))   # the biggest first
        with Pool(processes) as pool:
            for n, (key, out) in enumerate(pool.imap_unordered(_run, todo, chunksize=4), 1):
                data[key] = out
                if n % 200 == 0 or n == len(todo):
                    print(f"   {n}/{len(todo)}")
                    path.write_text(json.dumps(data))
    return data


# -- reading the numbers -------------------------------------------------------


def stat(values) -> dict | None:
    values = [v for v in values if v is not None]
    if not values:
        return None
    std = statistics.stdev(values) if len(values) > 1 else 0.0
    return {"mean": statistics.mean(values), "std": std, "n": len(values), "ci": 1.96 * std / math.sqrt(len(values))}


def collect(data: dict, part: str, metric=lambda r: r["overhead"]) -> dict:
    """{key without the seed: stat of the metric over seeds} for one part of the study."""
    groups = {}
    for key, result in data.items():
        fields = key.split("|")
        if fields[0] == part:
            groups.setdefault(tuple(fields[1:-1]), []).append(metric(result))
    return {k: stat(v) for k, v in groups.items()}


# -- figures ---------------------------------------------------------------------


def plot_validation(data, out_dir):
    real = _real_q2()
    sim = collect(data, "validation", lambda r: r["run_seconds"]["mean"])
    points = [(r["mean"], sim[(shape, str(mtbf), strategy)]["mean"], strategy)
              for (shape, mtbf, strategy), r in real.items() if (shape, str(mtbf), strategy) in sim]
    if not points:
        return None, ""
    errors = [abs(s / r - 1) * 100 for r, s, _ in points]
    fig, axes = new_figure(columns=1, width=5.0, height=4.4)
    ax = axes[0][0]
    low, high = min(p[0] for p in points) * 0.97, max(p[0] for p in points) * 1.05
    ax.plot([low, high], [low, high], color=NEUTRAL, linewidth=1, linestyle=":")
    for name, color in (("every_k", STRATEGY_COLORS["every_k"]), ("adaptive", STRATEGY_COLORS["adaptive"])):
        chosen = [p for p in points if p[2].startswith(name)]
        ax.scatter([p[0] for p in chosen], [p[1] for p in chosen], s=42, color=color, edgecolors="#fcfcfb", linewidths=1.5,
                   label="save every k steps" if name == "every_k" else "adaptive", zorder=3)
    ax.set_xlabel("Measured on the real system (s per workflow)")
    ax.set_ylabel("Simulated (s per workflow)")
    ax.legend(loc="upper left", fontsize=8.5)
    ax.annotate("perfect agreement", (high, high), xytext=(-6, -14), textcoords="offset points", ha="right", fontsize=8.5, color=INK)
    path = save_figure(fig, out_dir / "sim_validation.png", "The simulator against the real system",
                       f"{len(points)} configurations from Q2, same failure schedules. Mean error {statistics.mean(errors):.1f}%, largest {max(errors):.1f}%.")
    text = (f"The simulator was run on the {len(points)} configurations of Q2 with the same seeds, so the same workers were killed "
            f"at the same moments. Mean absolute error in time per workflow: {statistics.mean(errors):.1f}%; largest: {max(errors):.1f}%.\n")
    return path, text


def _regret(table: dict, rows, cols, strategies):
    """{strategy: {(row, col): % slower than the best non-oracle strategy there}}."""
    out = {s: {} for s in strategies}
    for row in rows:
        for col in cols:
            cell = {s: table[(str(row), str(col), s)]["mean"] for s in strategies if (str(row), str(col), s) in table}
            contenders = [v for s, v in cell.items() if s != "oracle"]
            if not contenders:
                continue
            best = min(contenders)
            for s, v in cell.items():
                out[s][(row, col)] = ((1 + v) / (1 + best) - 1) * 100
    return out


def plot_map(data, out_dir):
    import matplotlib.colors as mcolors

    table = collect(data, "map")
    strategies = MAP_FIXED + ["adaptive"]
    steps = [s for s in MAP_STEPS if any(k[0] == str(s) for k in table)]
    mtbfs = [m for m in MAP_MTBF if any(k[1] == str(m) for k in table)]
    regret = _regret(table, steps, mtbfs, strategies + ["oracle"])
    cmap = mcolors.LinearSegmentedColormap.from_list("blue", ["#f3f7fd", "#2a78d6", "#0d3a75"])
    norm = mcolors.LogNorm(vmin=1, vmax=300, clip=True)
    fig, axes = new_figure(columns=4, rows=2, width=3.1, height=2.7)
    panels = list(axes.flat)
    for ax, strategy in zip(panels, strategies):
        grid = [[regret[strategy].get((step, m), float("nan")) for m in mtbfs] for step in steps]
        ax.imshow([[max(v, 1) for v in row] for row in grid], cmap=cmap, norm=norm, aspect="auto")
        for i, row in enumerate(grid):
            for j, v in enumerate(row):
                ax.text(j, i, f"{v:.0f}" if v < 1000 else ">999", ha="center", va="center", fontsize=8,
                        color="#fcfcfb" if v > 25 else INK)
        ax.set_xticks(range(len(mtbfs)), [f"{m:g}" for m in mtbfs], fontsize=8)
        ax.set_yticks(range(len(steps)), [f"{s:g} s" for s in steps], fontsize=8)
        ax.grid(False)
        worst = max(regret[strategy].values())
        ax.set_title(f"{strategy_label(strategy)}: worst {worst:.1f}%" if worst < 1 else f"{strategy_label(strategy)}: worst {worst:.0f}%", fontsize=9.5)
    for ax in panels[len(strategies):]:
        ax.axis("off")
    for ax in axes[-1]:
        ax.set_xlabel("Seconds between failures of one machine", fontsize=8.5)
    for ax in axes[:, 0]:
        ax.set_ylabel("Step length", fontsize=8.5)
    path = save_figure(
        fig, out_dir / "sim_map.png", "How far each strategy is behind the best one, in percent",
        f"Simulated, {MAP_WORKERS} workers, {MAP_WORK:g} s of work per workflow. Each cell: time per workflow compared with the best strategy in that cell (0 = it is the best). Darker is worse.")

    rows = []
    for strategy in strategies + ["oracle"]:
        values = sorted(regret[strategy].values())
        rows.append([strategy_label(strategy), f"{statistics.median(values):.1f}%", f"{statistics.mean(values):.1f}%", f"{values[-1]:.1f}%",
                     sum(1 for v in values if v <= 2), len(values)])
    text = markdown_table(["strategy", "median behind the best", "mean", "worst", "cells within 2% of the best", "cells"], rows)
    return path, text


def plot_industry(data, out_dir):
    """The policies taken from practice beside the adaptive one, with cheap saves and with costly ones."""
    import matplotlib.colors as mcolors

    cmap = mcolors.LinearSegmentedColormap.from_list("blue", ["#f3f7fd", "#2a78d6", "#0d3a75"])
    norm = mcolors.LogNorm(vmin=1, vmax=300, clip=True)
    parts = [("map", MAP_STEPS, MAP_FIXED + INDUSTRY + ["adaptive"], "saves cost about 4 ms"),
             ("costly", COSTLY_STEPS, [s for s in COSTLY_STRATEGIES if s != "oracle"], "saves cost about 50 ms")]
    tables = {part: collect(data, part) for part, *_ in parts}
    if not any(k[2] == INDUSTRY[0] for k in tables["map"]):
        return None, ""
    fig, axes = new_figure(columns=len(INDUSTRY_SHOWN), rows=2, width=2.75, height=2.5)
    rows, sections = [], []
    for row_axes, (part, all_steps, contenders, note) in zip(axes, parts):
        table = tables[part]
        steps = [s for s in all_steps if any(k[0] == str(s) for k in table)]
        mtbfs = [m for m in MAP_MTBF if any(k[1] == str(m) for k in table)]
        regret = _regret(table, steps, mtbfs, contenders + ["oracle"])
        for ax, strategy in zip(row_axes, INDUSTRY_SHOWN):
            grid = [[regret[strategy].get((step, m), float("nan")) for m in mtbfs] for step in steps]
            ax.imshow([[max(v, 1) for v in line] for line in grid], cmap=cmap, norm=norm, aspect="auto")
            for i, line in enumerate(grid):
                for j, v in enumerate(line):
                    ax.text(j, i, f"{v:.0f}" if v < 1000 else ">999", ha="center", va="center", fontsize=8,
                            color="#fcfcfb" if v > 25 else INK)
            ax.set_xticks(range(len(mtbfs)), [f"{m:g}" for m in mtbfs], fontsize=7.5)
            ax.set_yticks(range(len(steps)), [f"{s:g} s" for s in steps], fontsize=8)
            ax.grid(False)
            worst = max(regret[strategy].values())
            ax.set_title(f"{strategy_label(strategy)}: worst {worst:.1f}%" if worst < 1 else f"{strategy_label(strategy)}: worst {worst:.0f}%",
                         fontsize=9)
        row_axes[0].set_ylabel(f"Step length\n({note})", fontsize=8.5)
        for strategy in INDUSTRY_SHOWN + ["oracle"]:
            values = sorted(regret[strategy].values())
            rows.append([note, strategy_label(strategy), f"{statistics.median(values):.1f}%", f"{statistics.mean(values):.1f}%",
                         f"{values[-1]:.1f}%", sum(1 for v in values if v <= 2), len(values)])
    for ax in axes[-1]:
        ax.set_xlabel("Seconds between failures\nof one machine", fontsize=8)
    path = save_figure(
        fig, out_dir / "sim_industry.png", "Policies from practice beside the adaptive one: percent behind the best",
        f"Simulated, {MAP_WORKERS} workers. Each cell: time per workflow compared with the best strategy in that cell. "
        "Top: saves at the cost measured on the laptop. Bottom: saves of 50 ms, as with a distant database.")
    text = markdown_table(["saves", "policy", "median behind the best", "mean", "worst", "cells within 2% of the best", "cells"], rows)
    return path, text


def plot_shift(data, out_dir):
    table = collect(data, "shift")
    if not table:
        return None, ""
    fig, axes = new_figure(columns=2, width=4.9, height=3.5, sharey=True)
    fixed = [s for s in SHIFT_FIXED if (s, "0") in table]
    ax = axes[0][0]
    bars = ax.bar(range(len(fixed)), [table[(s, "0")]["mean"] * 100 for s in fixed], width=0.6,
                  yerr=[table[(s, "0")]["ci"] * 100 for s in fixed], ecolor=NEUTRAL, capsize=3, error_kw={"linewidth": 1},
                  color=[bar_color(s) for s in fixed])
    label_bars(ax, bars, "{:.1f}", errors=[table[(s, "0")]["ci"] * 100 for s in fixed])
    ax.set_xticks(range(len(fixed)), [strategy_label(s) for s in fixed], fontsize=8.5)
    ax.set_title("Fixed settings")
    ax.set_ylabel("Time beyond the work itself (%)")
    windows = [w for w in SHIFT_WINDOWS if ("adaptive", str(w)) in table]
    ax = axes[0][1]
    means = [table[("adaptive", str(w))]["mean"] * 100 for w in windows]
    ax.errorbar(range(len(windows)), means, yerr=[table[("adaptive", str(w))]["ci"] * 100 for w in windows], marker="o",
                color=strategy_color("adaptive"), ecolor=NEUTRAL, elinewidth=1, capsize=3, markeredgecolor="#fcfcfb", markeredgewidth=1.5)
    for i, m in enumerate(means):
        ax.annotate(f"{m:.1f}", (i, m), xytext=(0, 9), textcoords="offset points", ha="center", fontsize=8.5, color=INK)
    ax.set_xticks(range(len(windows)), [f"{w} s" for w in windows])
    ax.set_xlabel("Failure history the policy looks at")
    ax.set_title("Adaptive")
    best_fixed = min(table[(s, "0")]["mean"] for s in fixed)
    shown = [table[(s, "0")]["mean"] * 100 for s in fixed if table[(s, "0")]["mean"] < 4 * best_fixed] + means
    top = max(shown) * 1.3
    axes[0][0].set_ylim(0, top)
    for i, s in enumerate(fixed):   # a bar cut off by the axis says how tall it really is
        if table[(s, "0")]["mean"] * 100 > top:
            axes[0][0].annotate(f"{table[(s, '0')]['mean'] * 100:.1f} (cut off)", (i, top), xytext=(0, -12), textcoords="offset points",
                                ha="center", fontsize=8.5, color=INK)
    path = save_figure(
        fig, out_dir / "sim_shift.png", "A failure rate that swings between calm and storm",
        f"Simulated, {SHIFT_WORKERS} workers; every 60 s the machine failure gap switches between 100 minutes and 30 s. Mean over {SHIFT_SEEDS} runs; whiskers: 95% confidence interval. Bars taller than the axis are cut off. Lower is better.")
    rows = [[strategy_label(s), f"{table[(s, '0')]['mean'] * 100:.1f}% ± {table[(s, '0')]['ci'] * 100:.1f}"] for s in fixed]
    rows += [[f"adaptive, {w} s of history", f"{table[('adaptive', str(w))]['mean'] * 100:.1f}% ± {table[('adaptive', str(w))]['ci'] * 100:.1f}"] for w in windows]
    return path, markdown_table(["strategy", "time beyond the work itself (mean ± 95% interval)"], rows)


def plot_ablation(data, out_dir):
    table = collect(data, "ablation")
    cases = [c for c in ABLATION_CASES if any(k[0] == c for k in table)]
    if not cases:
        return None, ""
    fig, axes = new_figure(columns=len(cases), width=5.3, height=3.4)
    rows = []
    for ax, case in zip(axes[0], cases):
        present = [v for v in ABLATION_VARIANTS if (case, v) in table]
        means = [table[(case, v)]["mean"] * 100 for v in present]
        cis = [table[(case, v)]["ci"] * 100 for v in present]
        bars = ax.bar(range(len(present)), means, width=0.6, yerr=cis, ecolor=NEUTRAL, capsize=3, error_kw={"linewidth": 1},
                      color=[bar_color(v if v != "oracle" else "oracle:0") for v in present])
        label_bars(ax, bars, "{:.1f}", errors=cis)
        ax.set_xticks(range(len(present)), [strategy_label(v if v != "oracle" else "oracle:0") for v in present], fontsize=7.5)
        ax.set_title(ABLATION_CASES[case][0])
        ax.set_ylim(0, max(m + c for m, c in zip(means, cis)) * 1.2)
        for v, m, c in zip(present, means, cis):
            rows.append([ABLATION_CASES[case][0], strategy_label(v if v != "oracle" else "oracle:0").replace("\n", " "), f"{m:.2f}% ± {c:.2f}"])
    axes[0][0].set_ylabel("Time beyond the work itself (%)")
    path = save_figure(fig, out_dir / "sim_ablation.png", "The adaptive policy with parts removed",
                       f"Simulated, {ABLATION_WORKERS} workers, mean over {ABLATION_SEEDS} runs; whiskers: 95% confidence interval. Blue: the full policy. Lower is better.")
    return path, markdown_table(["scenario", "policy", "time beyond the work itself (mean ± 95% interval)"], rows)


def plot_scale(data, out_dir):
    table = collect(data, "scale")
    sizes = [w for w in SCALE_WORKERS if any(k[0] == str(w) for k in table)]
    if not sizes:
        return None, ""
    fig, axes = new_figure(columns=1, width=6.4, height=3.8)
    ax = axes[0][0]
    ends = []
    for strategy in SCALE_STRATEGIES:
        ys = [table[(str(w), strategy)]["mean"] * 100 for w in sizes]
        color = NEUTRAL if strategy == "oracle" else bar_color(strategy)
        ax.plot(sizes, ys, marker="o", color=color, linestyle=":" if strategy == "oracle" else "-",
                markeredgecolor="#fcfcfb", markeredgewidth=1.5, label=strategy_label(strategy if strategy != "oracle" else "oracle:0"))
        ends.append((ys[-1], strategy))
    ax.set_xscale("log")
    ax.set_xticks(sizes, [str(s) for s in sizes])
    ax.minorticks_off()
    ax.set_yscale("log")
    ax.set_yticks([1, 2, 5, 10, 20], ["1", "2", "5", "10", "20"])
    ax.minorticks_off()
    ax.set_xlabel("Workers")
    ax.set_ylabel("Time beyond the work itself (%, log scale)")
    ax.legend(fontsize=8.5, ncol=3, loc="upper center", bbox_to_anchor=(0.5, 1.13))
    path = save_figure(fig, out_dir / "sim_scale.png", "From 3 workers to 1000",
                       f"Simulated; each machine fails every {SCALE_MTBF} s on average, two workflows of 60 s per worker. Mean over {SCALE_SEEDS} runs. Lower is better.")
    rows = [[strategy_label(s if s != "oracle" else "oracle:0")] + [f"{table[(str(w), s)]['mean'] * 100:.1f}%" for w in sizes] for s in SCALE_STRATEGIES]
    return path, markdown_table(["strategy"] + [f"{w} workers" for w in sizes], rows)


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--quick", action="store_true")
    parser.add_argument("--plot-only", action="store_true")
    parser.add_argument("--processes", type=int, default=max(1, (os.cpu_count() or 2) // 3))
    args = parser.parse_args(argv)
    out_dir = OUT / "quick" if args.quick else OUT
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / "data.json"
    data = json.loads(path.read_text()) if args.plot_only else run_missing(path, args.quick, args.processes)

    sections = []
    for title, plot in (("Validation", plot_validation), ("Every strategy across step lengths and failure rates", plot_map),
                        ("Policies from practice", plot_industry),
                        ("A changing failure rate", plot_shift), ("Ablation", plot_ablation), ("Scale", plot_scale)):
        figure, text = plot(data, out_dir)
        if figure:
            print(f"   wrote {figure}")
            sections.append(f"## {title}\n\n{text}")
    (out_dir / "summary.md").write_text("\n".join(sections))
    print(f"   wrote {out_dir / 'summary.md'}")


if __name__ == "__main__":
    main()
