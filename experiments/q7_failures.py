"""Q7: does the kind of failure matter?

The same three strategies face four kinds of trouble on the chain workload:
plain crashes, bursts (two workers at once), preemptions (a 2 s warning
before the kill, as on a spot instance) and network partitions (the worker
runs on but cannot reach the database for 3 s). A fifth panel runs crashes
against the pipeline workload, whose steps run side by side.
"""
from durable.bench import RunConfig

from .common import aggregate, fmt, markdown_table, new_figure, save_figure, strategy_bars, strategy_label

STRATEGIES = ["every_k:1", "restart", "adaptive"]
CASES = {   # name -> (title, workflow, args, kwargs, failure, downtime)
    "crash": ("Crashes", "chain", [[0.05] * 200], {}, "crash", 1),
    "burst": ("Bursts of two crashes", "chain", [[0.05] * 200], {}, "burst", 1),
    "preempt": ("Preemptions with a 2 s warning", "chain", [[0.05] * 200], {}, "preempt", 1),
    "partition": ("Network partitions of 3 s", "chain", [[0.05] * 200], {}, "partition", 3),
    "pipeline": ("Crashes, pipeline workload", "pipeline", [], {"branches": 4, "branch_seconds": 0.5, "stages": 8}, "crash", 1),
}


def configs(quick: bool):
    out = []
    for case in (["preempt", "pipeline"] if quick else CASES):
        _, workflow, args, kwargs, failure, downtime = CASES[case]
        for strategy in STRATEGIES:
            out.append(RunConfig(
                name=f"q7-{case}-{strategy.replace(':', '')}", workflow=workflow, args=args, kwargs=kwargs,
                count=3 if quick else 12, strategy=strategy, workers=3, lease_seconds=1, failure=failure,
                mtbf=4, downtime=downtime, warning=2, timeout_seconds=500,
            ))
    return out


def _key(result):
    return result["config"]["name"].split("-")[1], result["config"]["strategy"]


def summary(results) -> str:
    time = aggregate(results, by=_key, value="run_seconds.mean")
    p95 = aggregate(results, by=_key, value="run_seconds.p95")
    wasted = aggregate(results, by=_key, value="wasted_step_seconds")
    takeovers = aggregate(results, by=_key, value="takeovers")
    recovery = aggregate(results, by=_key, value="recovery_seconds.mean")
    failed = aggregate(results, by=_key, value="failed")
    rows = [[CASES[case][0], strategy_label(s), fmt(time[(case, s)], 2), fmt(p95.get((case, s)), 2), fmt(wasted[(case, s)], 1),
             f"{takeovers[(case, s)]['mean']:.1f}", fmt(recovery.get((case, s)), 2), f"{failed[(case, s)]['mean']:.1f}"]
            for case in CASES for s in STRATEGIES if (case, s) in time]
    return markdown_table(["failure", "strategy", "time per workflow (s)", "95th percentile (s)", "redone work per run (s)",
                           "takeovers per run", "recovery time (s)", "failed workflows"], rows)


def plot(results, out_dir):
    paths = []
    for metric_path, name, title, ylabel, note in (
        ("run_seconds.mean", "q7_failures.png", "Q7. Time per workflow under different kinds of failure", "Seconds per workflow",
         "A failure every 4 s on average. Bars: mean of repeated runs; whiskers: standard deviation. Lower is better."),
        ("wasted_step_seconds", "q7_wasted.png", "Q7. Work that had to be done again", "Seconds of redone work per run",
         "Step time spent on steps that were later run again. Bars: mean of repeated runs; whiskers: standard deviation."),
    ):
        table = aggregate(results, by=_key, value=metric_path)
        cases = [c for c in CASES if any(k[0] == c for k in table)]
        fig, axes = new_figure(columns=len(cases), width=3.3, height=3.3)
        for i, (ax, case) in enumerate(zip(axes[0], cases)):
            strategy_bars(ax, {k[1]: v for k, v in table.items() if k[0] == case}, STRATEGIES, CASES[case][0], ylabel if i == 0 else "")
            ax.title.set_fontsize(9)
        paths.append(save_figure(fig, out_dir / name, title, note))
    return paths
