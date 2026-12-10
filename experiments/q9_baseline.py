"""Q9: our runtime beside an existing system.

DBOS Transact is an open-source durable workflow library that, like our
runtime, keeps its state in Postgres and checkpoints after every step. The
same workloads run on both, on the same Postgres image, with the same
workers being killed at the same moments.

One difference in design shows up in the results. Our workers hold leases,
so when one dies any other worker takes its workflows over once the lease
runs out. An open-source DBOS executor recovers its own workflows when it
starts again (reassigning a dead executor's work to another one is what the
separate DBOS Conductor service is for), so the workflow waits for its
machine to come back. Two crash cases show both sides of that: a machine
that is back after 1 s and one that takes 5 s.
"""
from durable.bench import Bench, RunConfig

from .common import aggregate, fmt, markdown_table, new_figure, save_figure, strategy_bars

SYSTEMS = {"ours": "every_k:1", "ours-adaptive": "adaptive", "dbos": "dbos"}
LABELS = {"ours": "ours,\nevery step", "ours-adaptive": "ours,\nadaptive", "dbos": "DBOS"}
CASES = {   # name -> (title, workflow, args, kwargs, count, mtbf, downtime, systems)
    "free0": ("No failures, steps of 0 ms", "chain", [[0.0] * 20], {}, 90, None, 1, ["ours", "dbos"]),
    "free10": ("No failures, steps of 10 ms", "chain", [[0.01] * 20], {}, 90, None, 1, ["ours", "dbos"]),
    "free50": ("No failures, steps of 50 ms", "chain", [[0.05] * 20], {}, 90, None, 1, ["ours", "dbos"]),
    "crash1": ("Crashes, machine back after 1 s", "chain", [[0.05] * 200], {}, 15, 4, 1, ["ours", "ours-adaptive", "dbos"]),
    "crash5": ("Crashes, machine back after 5 s", "chain", [[0.05] * 200], {}, 15, 4, 5, ["ours", "ours-adaptive", "dbos"]),
    "orders": ("Orders under crashes", "place_order", ["order"], {"step_seconds": 0.3}, 40, 3, 1, ["ours", "dbos"]),
}


class BothBenches:
    """Sends each configuration to the system its name ends with."""

    def __init__(self):
        from baselines.dbos_bench import DbosBench

        self.ours, self.dbos = Bench(), DbosBench()

    def build(self):
        self.ours.build()
        self.dbos.build()

    def down(self):
        self.ours.down()
        self.dbos.down()

    def run(self, config, out_dir):
        if config.name.endswith("-dbos"):
            self.ours.down()   # one system at a time, so they never compete for the machine
            return self.dbos.run(config, out_dir)
        self.dbos.down()
        return self.ours.run(config, out_dir)


make_bench = BothBenches


def configs(quick: bool):
    out = []
    for case in (["free10", "crash1"] if quick else CASES):
        _, workflow, args, kwargs, count, mtbf, downtime, systems = CASES[case]
        for system in systems:
            out.append(RunConfig(
                name=f"q9-{case}-{system}", workflow=workflow, args=args, kwargs=kwargs, count=max(3, count // 5) if quick else count,
                strategy=SYSTEMS[system], workers=3, lease_seconds=5 if mtbf is None else 1, failure="crash", mtbf=mtbf,
                downtime=downtime, timeout_seconds=400,
            ))
    return out


def _key(result):
    _, case, system = result["config"]["name"].split("-", 2)
    return case, system


def summary(results) -> str:
    throughput = aggregate(results, by=_key, value="throughput_per_second")
    time = aggregate(results, by=_key, value="run_seconds.mean")
    p95 = aggregate(results, by=_key, value="run_seconds.p95")
    recovery = aggregate(results, by=_key, value="recovery_seconds.mean")
    wasted = aggregate(results, by=_key, value="wasted_step_seconds")
    effects = aggregate(results, by=_key, value="duplicate_effects")
    attempts = aggregate(results, by=_key, value="duplicate_attempts")
    unfinished = aggregate(results, by=_key, value="unfinished")
    rows = [[CASES[case][0], LABELS[system].replace("\n", " "), fmt(throughput.get((case, system))), fmt(time.get((case, system)), 3),
             fmt(p95.get((case, system)), 2), fmt(recovery.get((case, system))), fmt(wasted.get((case, system)), 1),
             fmt(effects.get((case, system)), 1), fmt(attempts.get((case, system)), 1), fmt(unfinished.get((case, system)), 1)]
            for case in CASES for system in SYSTEMS if (case, system) in time]
    return markdown_table(["case", "system", "throughput (workflows/s)", "time per workflow (s)", "95th percentile (s)", "recovery time (s)",
                           "redone work per run (s)", "duplicate effects per run", "repeated requests per run", "unfinished"], rows)


def plot(results, out_dir):
    panels = [(c, "throughput_per_second", "Workflows per second") for c in ("free0", "free10", "free50")]
    panels += [(c, "run_seconds.mean", "Seconds per workflow") for c in ("crash1", "crash5")]
    panels += [("crash1", "recovery_seconds.mean", "Seconds until work resumes"), ("crash5", "recovery_seconds.mean", "Seconds until work resumes")]
    tables = {(c, m): {k[1]: v for k, v in aggregate(results, by=_key, value=m).items() if k[0] == c} for c, m, _ in panels}
    panels = [p for p in panels if tables[(p[0], p[1])]]
    fig, axes = new_figure(columns=4, rows=2, width=3.2, height=3.2)
    cells = list(axes.flat)
    for ax, (case, metric_path, ylabel) in zip(cells, panels):
        table = {SYSTEMS[s]: v for s, v in tables[(case, metric_path)].items()}
        strategy_bars(ax, table, ["every_k:1", "adaptive", "dbos"], CASES[case][0], fmt_value="{:.2f}")
        present = [s for s in ("ours", "ours-adaptive", "dbos") if s in tables[(case, metric_path)]]
        ax.set_xticks(range(len(present)), [LABELS[s] for s in present], fontsize=8)
        ax.set_ylabel(ylabel, fontsize=8.5)
        ax.title.set_fontsize(9)
    for ax in cells[len(panels):]:
        ax.axis("off")
    return [save_figure(fig, out_dir / "q9_baseline.png", "Q9. Our runtime beside DBOS on the same workloads",
                        "Same Postgres, same kill schedule. Workflows per second: higher is better. Seconds: lower is better. Bars: mean of repeated runs; whiskers: standard deviation.")]
