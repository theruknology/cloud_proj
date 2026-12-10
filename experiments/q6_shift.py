"""Q6: what happens when the failure rate changes during the run?

A calm start, then a storm (a worker killed every 2 s on average), then calm
again. A fixed setting is tuned for one of those. The adaptive policy is run
twice: looking at the last 120 s of failure history (its default) and at the
last 15 s, to see how much a short memory helps it follow the change.
"""
import statistics

from durable.bench import RunConfig

from .common import (GRID, INK, NEUTRAL, aggregate, fmt, markdown_table, new_figure, read_trace_file, save_figure,
                     strategy_bars, strategy_color, strategy_label)

STORM = (30, 70)          # seconds after the start of the run
STORM_MTBF = 2.0
VARIANTS = [              # (label used in names, strategy, window)
    ("every_k1", "every_k:1", 120), ("every_k8", "every_k:8", 120), ("every_k64", "every_k:64", 120),
    ("restart", "restart", 120), ("adaptive-w120", "adaptive", 120), ("adaptive-w15", "adaptive", 15),
]
LABELS = {"adaptive-w120": "adaptive\n(120 s memory)", "adaptive-w15": "adaptive\n(15 s memory)"}


def configs(quick: bool):
    storm = (5, 20) if quick else STORM
    return [
        RunConfig(
            name=f"q6-{label}", workflow="chain", args=[[0.05] * (60 if quick else 200)], count=9 if quick else 30,
            strategy=strategy, workers=3, lease_seconds=1, failure="crash", downtime=1, adaptive_window=window,
            mtbf_schedule=[[storm[0], None], [storm[1], STORM_MTBF], [None, None]], timeout_seconds=600,
        )
        for label, strategy, window in (VARIANTS[:1] + VARIANTS[-2:] if quick else VARIANTS)
    ]


def _variant(result) -> str:
    return result["config"]["name"][len("q6-"):]


def _label(variant: str) -> str:
    strategy = {label: s for label, s, _ in VARIANTS}[variant]
    return LABELS.get(variant, strategy_label(strategy))


def summary(results) -> str:
    time = aggregate(results, by=_variant, value="run_seconds.mean")
    p95 = aggregate(results, by=_variant, value="run_seconds.p95")
    span = aggregate(results, by=_variant, value="makespan_seconds")
    wasted = aggregate(results, by=_variant, value="wasted_step_seconds")
    saves = aggregate(results, by=_variant, value="saves")
    rows = [[_label(v).replace("\n", " "), fmt(time[v], 2), fmt(p95.get(v), 2), fmt(span[v], 1), fmt(wasted[v], 1), f"{saves[v]['mean']:.0f}"]
            for v, _, _ in VARIANTS if v in time]
    return markdown_table(["strategy", "time per workflow (s)", "95th percentile (s)", "whole run (s)",
                           "redone work per run (s)", "saves per run"], rows)


def _interval_timeline(out_dir, result):
    """(seconds since the run began, steps written by that save) for every save, and the takeover moments."""
    trace = read_trace_file(out_dir, result)
    if not trace:
        return [], []
    start = min(e["t"] for e in trace)
    saves = [(e["t"] - start, e["count"]) for e in trace if e["event"] == "save"]
    takeovers = [e["t"] - start for e in trace if e["event"] == "attempt_start" and e["epoch"] > 1]
    return saves, takeovers


def plot(results, out_dir):
    time = aggregate(results, by=_variant, value="run_seconds.mean")
    order = [v for v, _, _ in VARIANTS if v in time]
    fig, axes = new_figure(columns=1, width=7.4, height=3.4)
    table = {_label(v): time[v] for v in order}
    ax = axes[0][0]
    bars = ax.bar(range(len(order)), [time[v]["mean"] for v in order], width=0.6, yerr=[time[v]["std"] for v in order],
                  ecolor=NEUTRAL, capsize=3, error_kw={"linewidth": 1},
                  color=[strategy_color("every_step" if v == "every_k1" else {l: s for l, s, _ in VARIANTS}[v]) for v in order])
    from .common import label_bars
    label_bars(ax, bars, "{:.2f}", errors=[time[v]["std"] for v in order])
    ax.set_xticks(range(len(order)), list(table), fontsize=8.5)
    ax.set_ylabel("Seconds per workflow")
    ax.set_ylim(0, max(time[v]["mean"] + time[v]["std"] for v in order) * 1.2)
    paths = [save_figure(fig, out_dir / "q6_shift.png", "Q6. A failure storm in the middle of the run",
                         "Calm, then a worker killed every 2 s on average for 40 s, then calm. Bars: mean of repeated runs; whiskers: standard deviation. Lower is better.")]

    # How the adaptive policy's saving follows the storm, for one run of each memory length.
    shown = [v for v in ("adaptive-w15", "adaptive-w120") if v in time]
    if shown:
        fig, axes = new_figure(columns=1, rows=len(shown), width=7.4, height=2.6)
        for ax, variant in zip(axes[:, 0], shown):
            run = min((r for r in results if _variant(r) == variant), key=lambda r: r["config"]["seed"])
            saves, takeovers = _interval_timeline(out_dir, run)
            storm = [p[0] for p in run["config"]["mtbf_schedule"][:2]]
            ax.axvspan(storm[0], storm[1], color=GRID, alpha=0.6, linewidth=0)
            if saves:
                ax.scatter([t for t, _ in saves], [n for _, n in saves], s=7, color=strategy_color("adaptive"), alpha=0.35, linewidths=0)
                bucket = 5.0  # seconds
                last = max(t for t, _ in saves)
                xs, ys = [], []
                edge = 0.0
                while edge < last:
                    inside = [n for t, n in saves if edge <= t < edge + bucket]
                    if inside:
                        xs.append(edge + bucket / 2)
                        ys.append(statistics.median(inside))
                    edge += bucket
                ax.plot(xs, ys, color=strategy_color("adaptive"))
            top = ax.get_ylim()[1]
            ax.plot(takeovers, [top * 0.97] * len(takeovers), "|", color=INK, markersize=7, markeredgewidth=1)
            ax.set_title(_label(variant).replace("\n", " "))
            ax.set_ylabel("Steps per save")
            ax.set_ylim(0, top * 1.05)
            ax.set_xlim(0, max([t for t, _ in saves] + takeovers + [storm[1]]) * 1.02)
        axes[-1][0].set_xlabel("Seconds since the run began")
        paths.append(save_figure(
            fig, out_dir / "q6_tracking.png", "Q6. The adaptive policy tightens its saving during the storm",
            "One run each. Dots: one save and how many steps it wrote; line: median per 5 s. Ticks along the top: a worker was lost and its workflow taken over. Shaded: the storm."))
    return paths
