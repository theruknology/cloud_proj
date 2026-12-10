"""Q8: which parts of the adaptive policy earn their keep?

The full policy against three cut-down versions of itself and an oracle that
is told the true failure rate, on the mixed workload (a few 1 s steps among
many 50 ms steps) with a worker killed every 4 s.
"""
from durable.bench import RunConfig

from .common import aggregate, fmt, markdown_table, new_figure, save_figure, strategy_bars, strategy_label
from .q2_interval import SHAPES, WORKERS

MTBF = 4
# One workflow runs on one of the workers, so it sees a failure every MTBF x WORKERS seconds.
STRATEGIES = ["adaptive", "adaptive_nolook", "adaptive_nofail", "adaptive_nocost", f"oracle:{MTBF * WORKERS}"]


def configs(quick: bool):
    return [
        RunConfig(
            name=f"q8-{strategy.split(':')[0]}", workflow="chain", args=[SHAPES["mixed"]], count=3 if quick else 15,
            strategy=strategy, workers=WORKERS, lease_seconds=1, failure="crash", mtbf=MTBF, downtime=1, timeout_seconds=400,
        )
        for strategy in (STRATEGIES[:2] if quick else STRATEGIES)
    ]


def _key(result):
    return result["config"]["strategy"]


def summary(results) -> str:
    time = aggregate(results, by=_key, value="run_seconds.mean")
    p95 = aggregate(results, by=_key, value="run_seconds.p95")
    wasted = aggregate(results, by=_key, value="wasted_step_seconds")
    saves = aggregate(results, by=_key, value="saves")
    rows = [[strategy_label(s).replace("\n", " "), fmt(time[s], 2), fmt(p95.get(s), 2), fmt(wasted[s], 1), f"{saves[s]['mean']:.0f}"]
            for s in STRATEGIES if s in time]
    return markdown_table(["policy", "time per workflow (s)", "95th percentile (s)", "redone work per run (s)", "saves per run"], rows)


def plot(results, out_dir):
    fig, axes = new_figure(columns=3, width=5.6, height=3.3)
    for ax, (path, title, fmt_value) in zip(axes[0], (
        ("run_seconds.mean", "Seconds per workflow", "{:.2f}"),
        ("wasted_step_seconds", "Seconds of redone work per run", "{:.1f}"),
        ("saves", "Saves per run", "{:.0f}"),
    )):
        strategy_bars(ax, aggregate(results, by=_key, value=path), STRATEGIES, title, fmt_value=fmt_value)
    return [save_figure(fig, out_dir / "q8_ablation.png", "Q8. The adaptive policy with parts removed",
                        "Mixed workload, a worker killed every 4 s. Bars: mean of repeated runs; whiskers: standard deviation.")]
