"""Q1: what does durability cost when nothing fails?

Every strategy runs the same chain of 20 equal steps with no failures. The
difference in throughput is the price of saving.
"""
from durable.bench import RunConfig

from .common import aggregate, fmt, label_bars, markdown_table, new_figure, save_figure, strategy_color

STEPS = 20
# label -> (strategy, does Postgres wait for the disk before confirming a save)
VARIANTS = {
    "restart": ("restart", True),
    "every 5": ("every_k:5", True),
    "adaptive": ("adaptive", True),
    "every step,\nasync commit": ("every_step", False),
    "every step": ("every_step", True),
}
COLOR_KEY = {"restart": "restart", "every 5": "every_k", "adaptive": "adaptive",
             "every step,\nasync commit": "async", "every step": "every_step"}


def configs(quick: bool):
    step_seconds = [0.01] if quick else [0.0, 0.01, 0.05]
    out = []
    for d in step_seconds:
        for label, (strategy, sync) in VARIANTS.items():
            out.append(RunConfig(
                name=f"q1-step{int(d * 1000)}ms-{strategy.replace(':', '')}-{'sync' if sync else 'async'}",
                workflow="chain", args=[[d] * STEPS], count=30 if quick else 90,
                strategy=strategy, sync_commit=sync, workers=3, lease_seconds=5, mtbf=None, timeout_seconds=180,
            ))
    return out


def _label(result) -> str:
    c = result["config"]
    return next(label for label, (s, sync) in VARIANTS.items() if s == c["strategy"] and sync == c["sync_commit"])


def _step_ms(result) -> int:
    return int(result["config"]["args"][0][0] * 1000)


def summary(results) -> str:
    table = aggregate(results, by=lambda r: (_step_ms(r), _label(r)), value="throughput_per_second")
    run = aggregate(results, by=lambda r: (_step_ms(r), _label(r)), value="run_seconds.mean")
    saves = aggregate(results, by=lambda r: (_step_ms(r), _label(r)), value="saves")
    rows = []
    for ms in sorted({k[0] for k in table}):
        base = run.get((ms, "restart"))
        for label in VARIANTS:
            if (ms, label) not in table:
                continue
            overhead = f"{(run[(ms, label)]['mean'] / base['mean'] - 1) * 100:+.0f}%" if base else "-"
            rows.append([f"{ms} ms", label.replace("\n", " "), fmt(table[(ms, label)]), fmt(run[(ms, label)], 3),
                         overhead, f"{saves[(ms, label)]['mean']:.0f}"])
    return markdown_table(
        ["step length", "strategy", "throughput (workflows/s)", "time per workflow (s)", "vs restart", "saves per run"], rows)


def plot(results, out_dir):
    table = aggregate(results, by=lambda r: (_step_ms(r), _label(r)), value="throughput_per_second")
    sizes = sorted({k[0] for k in table})
    fig, axes = new_figure(columns=len(sizes), width=5.2)
    for ax, ms in zip(axes[0], sizes):
        labels = [l for l in VARIANTS if (ms, l) in table]
        bars = ax.bar(
            range(len(labels)), [table[(ms, l)]["mean"] for l in labels], width=0.6,
            yerr=[table[(ms, l)]["std"] for l in labels], ecolor="#52514e", capsize=3, error_kw={"linewidth": 1},
            color=[strategy_color(COLOR_KEY[l]) for l in labels],
        )
        label_bars(ax, bars, errors=[table[(ms, l)]["std"] for l in labels])
        ax.set_xticks(range(len(labels)), labels, fontsize=8.5)
        ax.set_title(f"Steps of {ms} ms")
        ax.set_ylabel("Workflows finished per second")
        ax.set_ylim(0, max(table[(ms, l)]["mean"] + table[(ms, l)]["std"] for l in labels) * 1.18)
    return [save_figure(fig, out_dir / "q1_throughput.png", "Q1. Throughput with no failures: the price of saving",
                        "20-step workflows, 3 workers. Bars: mean of repeated runs; whiskers: standard deviation. Higher is better.")]
