"""What the four experiments share: running a grid, averaging repetitions, and chart styling."""
from __future__ import annotations

import dataclasses
import json
import math
import statistics
import textwrap
from collections import defaultdict
from pathlib import Path

# -- running -----------------------------------------------------------------


def load_results(out_dir) -> list[dict]:
    results = []
    for path in sorted(Path(out_dir).glob("*.json")):
        results.append(json.loads(path.read_text()))
    return results


def run_grid(bench, configs, out_dir, reps: int = 3, log=print) -> list[dict]:
    """Run every configuration once per seed (1..reps), skipping runs already saved in out_dir.

    Skipping makes a long experiment safe to interrupt and start again.
    """
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    done = {(r["config"]["name"], r["config"]["seed"]) for r in load_results(out_dir)}
    todo = [(seed, c) for seed in range(1, reps + 1) for c in configs if (c.name, seed) not in done]
    for number, (seed, config) in enumerate(todo, 1):
        log(f"[{number}/{len(todo)}] {config.name} seed {seed}")
        result = bench.run(dataclasses.replace(config, seed=seed), out_dir)
        if result.get("timed_out"):
            log("    timed out before every workflow finished")
    return load_results(out_dir)


# -- summarising -------------------------------------------------------------


def read_trace_file(out_dir, result) -> list[dict]:
    """The raw trace saved beside a result."""
    path = Path(out_dir) / f"{result['run_id']}.trace.jsonl"
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line]


def run_times(result, out_dir=None) -> list[float]:
    """Seconds each finished workflow took from its first claim to its completion.

    Newer results carry the list; for older ones it is rebuilt from the trace file.
    """
    values = metric(result, "run_seconds.values")
    if values is not None or out_dir is None:
        return values or []
    first, end = {}, {}
    for e in read_trace_file(out_dir, result):
        if e["event"] == "attempt_start":
            first.setdefault(e["wf"], e["t"])
        elif e["event"] == "attempt_end" and e.get("outcome") == "completed":
            end[e["wf"]] = e["t"]
    return sorted(end[w] - first[w] for w in end if w in first)


def strategy_label(strategy: str) -> str:
    """A strategy's name as the figures and tables show it."""
    names = {
        "every_step": "every step", "every_k:1": "every step", "restart": "never", "adaptive": "adaptive",
        "adaptive_nolook": "no lookahead", "adaptive_nofail": "no failure\nmeasurement",
        "adaptive_nocost": "no cost\nmeasurement", "dbos": "DBOS",
    }
    if strategy in names:
        return names[strategy]
    kind, _, arg = strategy.partition(":")
    if kind == "every_t":
        return f"every {float(arg):g} s"
    if kind == "budget":
        return f"{float(arg) * 100:g}% budget"
    return {"every_k": f"every {arg}", "oracle": "oracle"}.get(kind, strategy)


def bar_color(strategy: str) -> str:
    if strategy == "every_k:1":
        return STRATEGY_COLORS["every_step"]
    if strategy.startswith(("adaptive_", "oracle")) or strategy == "dbos":
        return NEUTRAL
    return strategy_color(strategy)


def strategy_bars(ax, table: dict, strategies, title: str, ylabel: str = "", fmt_value="{:.1f}") -> None:
    """One panel of bars, one bar per strategy, from {strategy: {mean, std}}."""
    present = [s for s in strategies if s in table]
    bars = ax.bar(
        range(len(present)), [table[s]["mean"] for s in present], width=0.6,
        yerr=[table[s]["std"] for s in present], ecolor=NEUTRAL, capsize=3, error_kw={"linewidth": 1},
        color=[bar_color(s) for s in present],
    )
    label_bars(ax, bars, fmt_value, errors=[table[s]["std"] for s in present])
    ax.set_xticks(range(len(present)), [strategy_label(s) for s in present], fontsize=8.5)
    ax.set_title(title)
    if ylabel:
        ax.set_ylabel(ylabel)
    top = max([table[s]["mean"] + table[s]["std"] for s in present] + [1e-9])
    ax.set_ylim(0, top * 1.2)


def metric(result: dict, path: str):
    """A value from a result's metrics by dotted path, e.g. 'run_seconds.mean'."""
    value = result["metrics"]
    for part in path.split("."):
        value = value.get(part) if isinstance(value, dict) else None
    return value


def aggregate(results, by, value) -> dict:
    """Group results with `by`, then give mean, sample standard deviation and count of `value`.

    `value` is a dotted metric path or a function of the result.
    """
    read = value if callable(value) else (lambda r: metric(r, value))
    groups = defaultdict(list)
    for r in results:
        v = read(r)
        if v is not None:
            groups[by(r)].append(v)
    return {
        key: {"mean": statistics.mean(vs), "std": statistics.stdev(vs) if len(vs) > 1 else 0.0, "n": len(vs)}
        for key, vs in groups.items()
    }


def predicted_best_k(save_cost: float, mtbf: float, step_seconds: float) -> float:
    """Young's formula turned into "save every k steps" for steps of equal length."""
    return math.sqrt(2 * save_cost * mtbf) / step_seconds


# -- charts ------------------------------------------------------------------
# One colour per strategy, the same in every figure. Validated for colour-blind
# separation; three are light against the background, so every chart also labels
# its marks directly.

STRATEGY_COLORS = {
    "adaptive": "#2a78d6",
    "every_step": "#eb6834",
    "every_k": "#1baf7a",
    "restart": "#eda100",
    "async": "#e87ba4",
}
INK, INK_SOFT, MUTED = "#0b0b0b", "#52514e", "#898781"
GRID, AXIS, SURFACE = "#e1e0d9", "#c3c2b7", "#fcfcfb"
NEUTRAL = "#52514e"   # for series that are not one of the strategies


def strategy_color(strategy: str) -> str:
    return STRATEGY_COLORS.get(strategy.split(":")[0], NEUTRAL)


def new_figure(columns: int = 1, rows: int = 1, width: float = 4.6, height: float = 3.6, sharey: bool = False):
    """A figure in the house style: quiet axes and grid, so the data stands out."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plt.rcParams.update({
        "font.family": "DejaVu Sans", "font.size": 9.5,
        "text.color": INK, "axes.labelcolor": INK_SOFT, "axes.titlesize": 10.5, "axes.titleweight": "bold",
        "axes.titlelocation": "left", "axes.edgecolor": AXIS, "axes.linewidth": 0.8,
        "xtick.color": MUTED, "ytick.color": MUTED, "xtick.labelcolor": INK_SOFT, "ytick.labelcolor": INK_SOFT,
        "figure.facecolor": SURFACE, "axes.facecolor": SURFACE, "savefig.facecolor": SURFACE,
        "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.7, "axes.axisbelow": True,
        "axes.spines.top": False, "axes.spines.right": False, "legend.frameon": False,
        "lines.linewidth": 2.0, "lines.markersize": 7,
    })
    fig, axes = plt.subplots(rows, columns, figsize=(width * columns, height * rows), sharey=sharey, squeeze=False)
    for ax in axes.flat:
        ax.grid(axis="x", visible=False)
        ax.tick_params(length=0)
    return fig, axes


def save_figure(fig, path, title: str, note: str = "") -> Path:
    path = Path(path)
    # Wrap the title too: a one-panel figure is narrower than a long title.
    title = textwrap.fill(title, width=int(fig.get_figwidth() * 8.5))
    title_lines = title.count("\n") + 1
    fig.suptitle(title, x=0.01, ha="left", fontsize=12, fontweight="bold", color=INK)
    lines = 0
    if note:
        # Wrap the note to the figure's width so it is never cut off.
        wrapped = textwrap.fill(note, width=int(fig.get_figwidth() * 17))
        lines = wrapped.count("\n") + 1
        fig.text(0.01, 0.008, wrapped, ha="left", va="bottom", fontsize=8, color=MUTED, linespacing=1.3)
    fig.tight_layout(rect=(0, 0.045 * lines, 1, 0.94 - 0.05 * (title_lines - 1)))
    fig.savefig(path, dpi=160)
    return path


def label_bars(ax, bars, fmt="{:.1f}", errors=None) -> None:
    """Print each bar's value above it (above its whisker, if any), in ink, never in the bar's colour."""
    for i, bar in enumerate(bars):
        height = bar.get_height()
        top = height + (errors[i] if errors else 0)
        ax.annotate(fmt.format(height), (bar.get_x() + bar.get_width() / 2, top),
                    xytext=(0, 3), textcoords="offset points", ha="center", va="bottom", fontsize=8.5, color=INK)


def markdown_table(headers, rows) -> str:
    lines = ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
    lines += ["| " + " | ".join(str(c) for c in row) + " |" for row in rows]
    return "\n".join(lines) + "\n"


def fmt(stat, digits: int = 2) -> str:
    """'mean ± std (n)' for a table cell."""
    if stat is None:
        return "-"
    return f"{stat['mean']:.{digits}f} ± {stat['std']:.{digits}f} (n={stat['n']})"
