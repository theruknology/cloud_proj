"""Second looks at results already on disk. Runs nothing in Docker.

    python -m experiments.analysis

Writes to results/analysis/:

  motivation.png   why neither "save everything" nor "save nothing" is the answer (from Q1 and Q2)
  tails.png        how completion times are spread, not just their mean (from Q2)
  regret.png       how far each setting falls behind the best, over every real condition (Q2 and Q5)
  summary.md       the tables behind them, and Q2's strategies compared seed by seed
"""
from __future__ import annotations

import statistics
from pathlib import Path

from durable.metrics import percentile

from . import q1_overhead, q2_interval, q5_robustness
from .common import (INK, NEUTRAL, aggregate, bar_color, label_bars, load_results, markdown_table, new_figure, run_times,
                     save_figure, strategy_bars, strategy_color, strategy_label)

ROOT = Path("results")
OUT = ROOT / "analysis"
DEADLINE_FACTOR = 1.25   # a workflow meets its deadline if it takes at most this many times the failure-free time


def plot_motivation(q1, q2):
    """Two panels: saving every step is slow when nothing fails; never saving is slow when things do."""
    free = aggregate(q1, by=lambda r: (q1_overhead._step_ms(r), q1_overhead._label(r)), value="throughput_per_second")
    fail = aggregate(q2, by=q2_interval._key, value="run_seconds.mean")
    fig, axes = new_figure(columns=2, width=4.8, height=3.5)
    names = {"restart": "restart", "every step": "every_k:1"}

    ax = axes[0][0]
    sizes = sorted({k[0] for k in free})
    width = 0.36
    for offset, (label, strategy) in zip((-width / 2, width / 2), names.items()):
        values = [free[(ms, label)]["mean"] / free[(ms, "restart")]["mean"] * 100 for ms in sizes]
        bars = ax.bar([i + offset for i in range(len(sizes))], values, width=width - 0.03, color=bar_color(strategy),
                      label="never save" if label == "restart" else "save every step")
        label_bars(ax, bars, "{:.0f}")
    ax.set_xticks(range(len(sizes)), [f"{ms} ms steps" for ms in sizes])
    ax.set_ylabel("Throughput (% of never saving)")
    ax.set_ylim(0, 125)
    ax.set_title("No failures: saving costs throughput")
    ax.legend(fontsize=8.5, loc="upper center", ncol=2, bbox_to_anchor=(0.5, -0.12))

    ax = axes[0][1]
    mtbfs = [m for m in (None, 12, 4) if ("uniform", m, "every_k:1") in fail]
    for offset, (label, strategy) in zip((-width / 2, width / 2), (("never save", "every_k:200"), ("save every step", "every_k:1"))):
        values = [fail[("uniform", m, strategy)]["mean"] for m in mtbfs]
        errors = [fail[("uniform", m, strategy)]["std"] for m in mtbfs]
        bars = ax.bar([i + offset for i in range(len(mtbfs))], values, width=width - 0.03, yerr=errors, ecolor=NEUTRAL, capsize=3,
                      error_kw={"linewidth": 1}, color=bar_color("restart" if strategy == "every_k:200" else strategy))
        label_bars(ax, bars, "{:.1f}", errors=errors)
    ax.set_xticks(range(len(mtbfs)), ["no failures" if m is None else f"a kill every {m} s" for m in mtbfs])
    ax.set_ylabel("Seconds per workflow")
    ax.set_ylim(0, max(fail[("uniform", m, "every_k:200")]["mean"] + fail[("uniform", m, "every_k:200")]["std"] for m in mtbfs) * 1.15)
    ax.set_title("Failures: not saving costs time")
    return save_figure(fig, OUT / "motivation.png", "Neither simple answer is right",
                       "Left: 20-step workflows, from Q1. Right: 200 steps of 50 ms, from Q2; whiskers: standard deviation.")


def _pooled_times(results, out_dir, key):
    pools = {}
    for r in results:
        pools.setdefault(key(r), []).extend(run_times(r, out_dir))
    return pools


def plot_tails(q2):
    pools = _pooled_times(q2, ROOT / "q2", q2_interval._key)
    free = statistics.mean(pools[("uniform", None, "every_k:200")]) if ("uniform", None, "every_k:200") in pools else 10.1
    deadline = free * DEADLINE_FACTOR
    shown = ["every_k:1", "every_k:8", "every_k:64", "every_k:200", "adaptive"]
    mtbfs = [m for m in (12, 4) if ("uniform", m, "adaptive") in pools]
    fig, axes = new_figure(columns=len(mtbfs), width=5.0, height=3.6, sharey=True)
    styles = {"every_k:1": ("every_step", "-"), "every_k:8": ("every_k", "-"), "every_k:64": ("every_k", "--"),
              "every_k:200": ("restart", "-"), "adaptive": ("adaptive", "-")}
    rows = []
    for ax, mtbf in zip(axes[0], mtbfs):
        for strategy in shown:
            times = sorted(pools.get(("uniform", mtbf, strategy), []))
            if not times:
                continue
            color, dash = styles[strategy]
            label = "never" if strategy == "every_k:200" else strategy_label(strategy)
            ax.step(times, [100 * (i + 1) / len(times) for i in range(len(times))], where="post",
                    color=strategy_color(color), linestyle=dash, label=label, linewidth=1.8)
            met = 100 * sum(t <= deadline for t in times) / len(times)
            rows.append([f"a kill every {mtbf} s", label, len(times), f"{percentile(times, 50):.1f}", f"{percentile(times, 95):.1f}",
                         f"{times[-1]:.1f}", f"{met:.0f}%"])
        ax.axvline(deadline, color=NEUTRAL, linewidth=1, linestyle=":")
        ax.annotate(f"deadline {deadline:.1f} s", (deadline, 6), xytext=(4, 0), textcoords="offset points", fontsize=8.5, color=INK)
        ax.set_title(f"A worker killed every {mtbf} s")
        ax.set_xlabel("Seconds per workflow")
        ax.set_xlim(free * 0.97, 32)
    axes[0][0].set_ylabel("Workflows finished within that time (%)")
    axes[0][-1].legend(fontsize=8.5, loc="lower right")
    path = save_figure(
        fig, OUT / "tails.png", "How completion times are spread",
        f"From Q2, 200 steps of 50 ms, all repetitions pooled. Deadline: {DEADLINE_FACTOR:g} times the failure-free time. Higher and further left is better.")
    table = markdown_table(["failures", "strategy", "workflows", "median (s)", "95th percentile (s)", "slowest (s)", "met the deadline"], rows)
    return path, table


def paired_table(q2) -> str:
    """Adaptive against each fixed setting on the same seed, so the same kill schedule."""
    by_seed = {}
    for r in q2:
        by_seed[(*q2_interval._key(r), r["config"]["seed"])] = r["metrics"]["run_seconds"]["mean"]
    rows = []
    for shape, mtbf in sorted({k[:2] for k in by_seed}, key=str):
        if mtbf is None:
            continue
        seeds = sorted({k[3] for k in by_seed if k[:2] == (shape, mtbf)})
        for strategy in sorted({k[2] for k in by_seed if k[:2] == (shape, mtbf) and k[2] != "adaptive"}, key=lambda s: int(s.split(":")[1])):
            diffs = [by_seed[(shape, mtbf, "adaptive", s)] - by_seed[(shape, mtbf, strategy, s)]
                     for s in seeds if (shape, mtbf, strategy, s) in by_seed and (shape, mtbf, "adaptive", s) in by_seed]
            if len(diffs) > 1:
                rows.append([shape, f"a kill every {mtbf} s", strategy_label(strategy), f"{statistics.mean(diffs):+.2f}",
                             f"{statistics.stdev(diffs):.2f}", sum(d < 0 for d in diffs), len(diffs)])
    return markdown_table(["workload", "failures", "adaptive against", "mean difference (s, negative = adaptive faster)",
                           "standard deviation", "seeds adaptive won", "seeds"], rows)


def regret(q2, q5):
    """Every real condition both experiments share strategies for: how far each strategy is behind the best there."""
    family = ["every_k:1", "every_k:8", "every_k:64", "restart", "adaptive"]
    conditions = {}   # label -> {strategy: mean seconds}
    time2 = aggregate(q2, by=q2_interval._key, value="run_seconds.mean")
    for mtbf in (None, 12, 4):
        cell = {("restart" if s == "every_k:200" else s): v["mean"] for (shape, m, s), v in time2.items() if shape == "uniform" and m == mtbf}
        if all(s in cell for s in family):
            conditions[f"200 steps of 50 ms, {'no failures' if mtbf is None else f'a kill every {mtbf} s'}"] = cell
    time5 = aggregate(q5, by=q5_robustness._key, value="run_seconds.mean")
    for workload, spec in q5_robustness.WORKLOADS.items():
        for mtbf in q5_robustness.MTBFS:
            cell = {s: v["mean"] for (w, m, s), v in time5.items() if w == workload and m == mtbf}
            if all(s in cell for s in family):
                conditions[f"{spec['label']}, {q5_robustness._failures(mtbf)}"] = cell
    table = {s: [] for s in family}
    rows = []
    for label, cell in conditions.items():
        best = min(cell[s] for s in family)
        behind = {s: (cell[s] / best - 1) * 100 for s in family}
        for s in family:
            table[s].append(behind[s])
        rows.append([label] + [f"+{behind[s]:.0f}%" for s in family])
    if not rows:
        return None, ""
    rows.append(["**worst**"] + [f"**+{max(table[s]):.0f}%**" for s in family])
    rows.append(["**mean**"] + [f"**+{statistics.mean(table[s]):.0f}%**" for s in family])

    fig, axes = new_figure(columns=2, width=4.6, height=3.4)
    for ax, (title, pick) in zip(axes[0], (("Worst case", max), ("Average", statistics.mean))):
        stats = {s: {"mean": pick(table[s]), "std": 0.0} for s in family}
        strategy_bars(ax, stats, family, title, "Percent behind the best strategy", fmt_value="{:.0f}%")
    path = save_figure(fig, OUT / "regret.png", "How far each strategy falls behind the best, on the real system",
                       f"Over {len(conditions)} conditions from Q2 and Q5 (workload and failure rate). Lower is better.")
    return path, markdown_table(["condition"] + [strategy_label(s) for s in family], rows)


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    q1, q2, q5 = load_results(ROOT / "q1"), load_results(ROOT / "q2"), load_results(ROOT / "q5")
    sections = []
    if q1 and q2:
        print(f"   wrote {plot_motivation(q1, q2)}")
    if q2:
        path, table = plot_tails(q2)
        print(f"   wrote {path}")
        sections.append(f"## Completion time spread (Q2)\n\n{table}")
        sections.append(f"## Q2 seed by seed\n\nEach seed gives every strategy the same kill schedule.\n\n{paired_table(q2)}")
    if q2 and q5:
        path, table = regret(q2, q5)
        if path:
            print(f"   wrote {path}")
            sections.append(f"## Behind the best, condition by condition\n\n{table}")
    (OUT / "summary.md").write_text("\n".join(sections))
    print(f"   wrote {OUT / 'summary.md'}")


if __name__ == "__main__":
    main()
