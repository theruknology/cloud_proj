"""Q5: is there one fixed setting that is good everywhere?

"Save every k steps" has to be tuned by hand, and k counts steps, not
seconds. Here the same handful of settings runs three workloads that each do
about 10 s of work but cut it up differently, with and without failures:

  short   1000 steps of 10 ms: saving is expensive next to the work
  long    10 steps of 1 s: each step lost is a lot of work
  heavy   200 steps of 50 ms that each return 50 kB: every save is a big write

The adaptive policy gets no tuning. The question is how far each setting
falls behind the best one in each condition.
"""
from durable.bench import RunConfig

from .common import aggregate, fmt, markdown_table, new_figure, save_figure, strategy_bars, strategy_label

WORKLOADS = {
    "short": {"args": [[0.01] * 1000], "kwargs": {}, "label": "1000 steps of 10 ms"},
    "long": {"args": [[1.0] * 10], "kwargs": {}, "label": "10 steps of 1 s"},
    "heavy": {"args": [[0.05] * 200], "kwargs": {"result_bytes": 50_000}, "label": "200 steps of 50 ms, 50 kB results"},
}
# The last two are policies from practice: a 5% overhead budget (CheckFreq) and a fixed 1 s interval.
STRATEGIES = ["every_k:1", "every_k:8", "every_k:64", "restart", "adaptive", "budget:0.05", "every_t:1"]
MTBFS = [None, 4]


def configs(quick: bool):
    out = []
    for workload, spec in (list(WORKLOADS.items())[:2] if quick else WORKLOADS.items()):
        for mtbf in ([4] if quick else MTBFS):
            for strategy in (["every_k:1", "restart", "adaptive"] if quick else STRATEGIES):
                out.append(RunConfig(
                    name=f"q5-{workload}-mtbf{mtbf or 'none'}-{strategy.replace(':', '').replace('.', '')}",
                    workflow="chain", args=spec["args"], kwargs=spec["kwargs"], count=3 if quick else 12,
                    strategy=strategy, workers=3, lease_seconds=1, failure="crash", mtbf=mtbf, downtime=1,
                    timeout_seconds=500,
                ))
    return out


def workload_of(result) -> str:
    return result["config"]["name"].split("-")[1]


def _key(result):
    return workload_of(result), result["config"]["mtbf"], result["config"]["strategy"]


def _failures(mtbf) -> str:
    return "no failures" if mtbf is None else f"a kill every {mtbf:g} s"


def summary(results) -> str:
    time = aggregate(results, by=_key, value="run_seconds.mean")
    p95 = aggregate(results, by=_key, value="run_seconds.p95")
    wasted = aggregate(results, by=_key, value="wasted_step_seconds")
    saves = aggregate(results, by=_key, value="saves")
    rows = []
    for workload in WORKLOADS:
        for mtbf in MTBFS:
            group = {k[2]: v for k, v in time.items() if k[:2] == (workload, mtbf)}
            if not group:
                continue
            best = min(v["mean"] for v in group.values())
            for strategy in STRATEGIES:
                key = (workload, mtbf, strategy)
                if key in time:
                    rows.append([workload, _failures(mtbf), strategy_label(strategy), fmt(time[key], 2), fmt(p95.get(key), 2),
                                 f"+{(time[key]['mean'] / best - 1) * 100:.0f}%", fmt(wasted[key], 1), f"{saves[key]['mean']:.0f}"])
    return markdown_table(["workload", "failures", "strategy", "time per workflow (s)", "95th percentile (s)",
                           "behind the best", "redone work per run (s)", "saves per run"], rows)


def plot(results, out_dir):
    time = aggregate(results, by=_key, value="run_seconds.mean")
    workloads = [w for w in WORKLOADS if any(k[0] == w for k in time)]
    mtbfs = [m for m in MTBFS if any(k[1] == m for k in time)]
    fig, axes = new_figure(columns=len(workloads), rows=len(mtbfs), width=5.8, height=3.1)
    for row, mtbf in enumerate(mtbfs):
        for col, workload in enumerate(workloads):
            table = {k[2]: v for k, v in time.items() if k[:2] == (workload, mtbf)}
            strategy_bars(axes[row][col], table, STRATEGIES, f"{WORKLOADS[workload]['label']}, {_failures(mtbf)}",
                          "Seconds per workflow" if col == 0 else "")
    return [save_figure(fig, out_dir / "q5_robustness.png", "Q5. No fixed setting is good everywhere",
                        "About 10 s of work per workflow in every panel. Bars: mean of repeated runs; whiskers: standard deviation. Lower is better.")]
