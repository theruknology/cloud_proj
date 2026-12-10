"""Q2: does the textbook interval hold for workflows, and can the adaptive policy match it?

Workers are killed at several rates. For each rate we sweep "save every k
steps", mark where Young's formula says the best k is, and compare the
adaptive policy, which has to find its own way with no tuning.

Two workloads: 'uniform' (200 equal steps, the case the formula assumes) and
'mixed' (a few long steps among many short ones, where counting steps is
the wrong unit). Both are about 10 s of work, so that redoing lost work
costs more than the 1 s wait for a dead worker's lease to run out.
"""
from durable.bench import RunConfig

from .common import (NEUTRAL, aggregate, fmt, markdown_table, new_figure, predicted_best_k, save_figure,
                     strategy_color)

WORKERS = 3
SHAPES = {
    "uniform": [0.05] * 200,                # 10 s of work
    "mixed": ([0.05] * 19 + [1.0]) * 5,     # 9.75 s of work, half of it in 5 long steps
}


def configs(quick: bool):
    grid = {
        "uniform": ([1, 8, 64] if quick else [1, 4, 8, 16, 64, 200], [None, 4] if quick else [None, 12, 4]),
        "mixed": ([1, 20] if quick else [1, 10, 20, 100], [4]),
    }
    out = []
    for shape, (ks, mtbfs) in grid.items():
        for mtbf in mtbfs:
            for strategy in [f"every_k:{k}" for k in ks] + ["adaptive"]:
                out.append(RunConfig(
                    name=f"q2-{shape}-mtbf{mtbf or 'none'}-{strategy.replace(':', '')}",
                    workflow="chain", args=[SHAPES[shape]], count=6 if quick else 15, strategy=strategy,
                    workers=WORKERS, lease_seconds=1, failure="crash", mtbf=mtbf, downtime=1, timeout_seconds=400,
                ))
    return out


def _shape(result) -> str:
    return result["config"]["name"].split("-")[1]


def _key(result):
    c = result["config"]
    return _shape(result), c["mtbf"], c["strategy"]


def _mtbf_label(mtbf) -> str:
    return "No failures" if mtbf is None else f"A worker killed every {mtbf:g} s"


def _sorted_mtbfs(values):
    return sorted(values, key=lambda m: (m is not None, -(m or 0)))


def summary(results) -> str:
    time = aggregate(results, by=_key, value="run_seconds.mean")
    wasted = aggregate(results, by=_key, value="wasted_step_seconds")
    takeovers = aggregate(results, by=_key, value="takeovers")
    rows = []
    for shape in SHAPES:
        for mtbf in _sorted_mtbfs({k[1] for k in time if k[0] == shape}):
            group = {k[2]: v for k, v in time.items() if k[0] == shape and k[1] == mtbf}
            best = min(group, key=lambda s: group[s]["mean"])
            for strategy in sorted(group, key=lambda s: (s == "adaptive", int(s.split(":")[1]) if ":" in s else 0)):
                key = (shape, mtbf, strategy)
                rows.append([shape, _mtbf_label(mtbf), strategy + (" (best)" if strategy == best else ""),
                             fmt(time[key], 3), fmt(wasted[key]), f"{takeovers[key]['mean']:.1f}"])
    return markdown_table(
        ["workload", "failures", "strategy", "time per workflow (s)", "redone work per run (s)", "takeovers per run"], rows)


def plot(results, out_dir):
    time = aggregate(results, by=_key, value="run_seconds.mean")
    save_cost = aggregate(results, by=lambda r: _shape(r), value="save_seconds_mean")
    paths = []
    for shape in SHAPES:
        mtbfs = _sorted_mtbfs({k[1] for k in time if k[0] == shape})
        if not mtbfs:
            continue
        fig, axes = new_figure(columns=len(mtbfs), width=4.3, sharey=True)
        pending = []
        for ax, mtbf in zip(axes[0], mtbfs):
            group = {k[2]: v for k, v in time.items() if k[0] == shape and k[1] == mtbf}
            ks = sorted(int(s.split(":")[1]) for s in group if s.startswith("every_k"))
            means = [group[f"every_k:{k}"]["mean"] for k in ks]
            stds = [group[f"every_k:{k}"]["std"] for k in ks]
            ax.errorbar(ks, means, yerr=stds, marker="o", color=strategy_color("every_k"), ecolor=NEUTRAL,
                        elinewidth=1, capsize=3, label="save every k steps", markeredgecolor="#fcfcfb", markeredgewidth=1.5)
            labels = []  # placed after every panel is drawn, once the shared y-range is known
            if "adaptive" in group:
                ax.axhline(group["adaptive"]["mean"], color=strategy_color("adaptive"), linestyle="--", label="adaptive")
                labels.append(("adaptive", group["adaptive"]["mean"]))
            if shape == "uniform" and mtbf is not None and shape in save_cost:
                # One workflow runs on one of the workers, so it sees a failure every mtbf x workers seconds.
                k_star = predicted_best_k(save_cost[shape]["mean"], mtbf * WORKERS, SHAPES[shape][0])
                if ks[0] <= k_star <= ks[-1]:
                    ax.axvline(k_star, color=NEUTRAL, linewidth=1, linestyle=":", label="formula's best k")
                    labels.append(("formula", k_star))
            pending.append((ax, ks, labels))
            ax.set_xscale("log", base=2)
            ax.set_xticks(ks, [str(k) for k in ks])
            ax.minorticks_off()
            ax.set_title(_mtbf_label(mtbf))
            ax.set_xlabel("k: steps between saves")
        low, high = axes[0][0].get_ylim()
        for ax, ks, labels in pending:
            for kind, value in labels:
                if kind == "adaptive":  # in the empty top middle of the panel, clear of the points
                    ax.text(0.56, 0.93, f"adaptive: {value:.2f} s", transform=ax.transAxes, ha="left", va="center",
                            fontsize=8.5, color="#0b0b0b")
                else:                   # along the bottom edge, clear of the lines
                    ax.annotate(f"formula: k = {value:.0f}", (value, low), xytext=(4, 5),
                                textcoords="offset points", fontsize=8.5, color="#0b0b0b")
        axes[0][0].set_ylabel("Seconds per workflow")
        axes[0][0].legend(loc="upper left", fontsize=8.5)
        paths.append(save_figure(
            fig, out_dir / f"q2_{shape}.png",
            f"Q2. Time per workflow against how often it saves ({shape} steps)",
            "Points: mean of repeated runs; whiskers: standard deviation. Lower is better. The largest k never saves before the end."))
    return paths
