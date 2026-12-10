"""What do real cloud failure rates imply for how often to save?

The experiments kill a worker every few seconds so that a run fits in
minutes. Real machines fail far less often. This script takes the
interruption rates that AWS publishes for spot capacity (the Spot Instance
Advisor feed: for every region and instance type, the share of instances
reclaimed in the last month, in five bands) and works out what they mean:

  1. how long a spot machine lasts between interruptions,
  2. the save interval Young's formula gives at those rates,
  3. what each strategy costs at those rates.

Real rates are months per machine, far beyond what the event simulator can
step through, so part 3 uses a closed-form model. The model is first checked
against the simulator on the conditions both can cover.

    python -m experiments.spot_study            # needs data/spot/spot-advisor-data.json
    python -m experiments.spot_study --fetch    # download the feed first

Results go to results/spot/.
"""
from __future__ import annotations

import argparse
import json
import math
import statistics
import urllib.request
from pathlib import Path

from sim.simulator import Timing

from .common import INK, NEUTRAL, markdown_table, new_figure, save_figure, strategy_color

FEED = "https://spot-bid-advisor.s3.amazonaws.com/spot-advisor-data.json"
DATA = Path("data/spot/spot-advisor-data.json")
OUT = Path("results/spot")
MONTH = 30 * 86400.0
# The feed gives bands, not rates. We take the middle of each band, and 25% for the open-ended top one.
BANDS = [("<5%", 0.025), ("5-10%", 0.075), ("10-15%", 0.125), ("15-20%", 0.175), (">20%", 0.25)]
RECOVERY = 1.5   # seconds a workflow waits after its worker is lost (lease, restart, claim), as in the simulator


def mtbf_from_monthly(share: float) -> float:
    """Seconds between interruptions of one machine, if `share` of machines are interrupted in a month."""
    return -MONTH / math.log(1 - share)


def young(save_cost: float, mtbf: float) -> float:
    return math.sqrt(2 * save_cost * mtbf)


def overhead(step: float, k: float, mtbf: float, work: float, timing: Timing = Timing(), fixed_costs: bool = False) -> float:
    """Expected extra time as a fraction of the work, saving every k steps (k = inf: never).

    First order in work/mtbf: the cost of the saves, plus for each failure the
    work since the last save (half an interval on average, plus half a step)
    and the wait for another worker. `fixed_costs` adds what every strategy pays
    alike (per-step bookkeeping, claiming, finishing), as the simulator's figure does.
    """
    steps = work / step
    k = min(k, steps)
    fixed = timing.step_overhead / step + (timing.claim + timing.finish) / work if fixed_costs else 0.0
    saves = 0.0 if k >= steps else (timing.save_base + timing.save_per_step * k) / (k * step)
    lost = k * step / 2 + step / 2 + RECOVERY
    return fixed + saves + lost / mtbf


def load_bands(path: Path) -> list:
    """Number of (region, instance type) pairs in each interruption band, Linux."""
    feed = json.loads(path.read_text())
    counts = [0] * len(BANDS)
    for region in feed["spot_advisor"].values():
        for entry in region.get("Linux", {}).values():
            counts[entry["r"]] += 1
    return counts


def validate() -> dict:
    """The closed form against the simulator, where a failure per workflow is rare enough for first order."""
    path = Path("results/sim/data.json")
    if not path.exists():
        return {}
    runs = json.loads(path.read_text())
    cells = {}
    for key, result in runs.items():
        part, *rest = key.split("|")
        if part != "map" or not rest[2].startswith("every_k"):
            continue
        step, mtbf, strategy, _seed = float(rest[0]), float(rest[1]), rest[2], rest[3]
        cells.setdefault((step, mtbf, int(strategy.split(":")[1])), []).append(result["overhead"])
    errors = []
    for (step, mtbf, k), values in cells.items():
        work = 60.0
        if mtbf < 20 * max(work if k * step >= work else k * step, RECOVERY):   # first order only
            continue
        errors.append(abs(overhead(step, k, mtbf, work, fixed_costs=True) - statistics.mean(values)))
    return {"cells": len(errors), "mean": statistics.mean(errors), "max": max(errors)} if errors else {}


def summary(counts, check) -> str:
    total = sum(counts)
    rows = []
    for (label, share), count in zip(BANDS, counts):
        m = mtbf_from_monthly(share)
        rows.append([label, f"{100 * count / total:.0f}%", f"{m / 86400:.0f} days",
                     f"{young(0.005, m) / 60:.1f} min", f"{young(0.05, m) / 60:.0f} min"])
    parts = ["## Spot interruption rates and the save interval they imply\n",
             f"{total:,} region and instance-type pairs (Linux) in the AWS Spot Instance Advisor feed.\n",
             markdown_table(["interrupted per month", "share of pairs", "time between interruptions of one machine",
                             "best interval, 5 ms saves", "best interval, 50 ms saves"], rows)]

    worst = mtbf_from_monthly(BANDS[-1][1])
    cases = [("1,000 steps of 10 ms", 0.01, 10.0), ("200 steps of 50 ms", 0.05, 10.0), ("10 steps of 1 s", 1.0, 10.0),
             ("1 hour of 1 s steps", 1.0, 3600.0), ("24 hours of 1 s steps", 1.0, 86400.0)]
    rows = []
    for name, step, work in cases:
        best_k = max(1.0, young(Timing().save_base, worst) / step)
        rows.append([name] + [f"{100 * overhead(step, k, worst, work):.3f}%" for k in (1, 8, 64, math.inf, best_k)])
    parts += ["\n## Extra time from saving and from failures, at the highest band (more than 20% a month)\n",
              markdown_table(["workflow", "every step", "every 8", "every 64", "never", "formula's interval"], rows)]

    rows = []
    for machines in (1, 10, 100, 1000):
        m = worst / machines
        rows.append([f"{machines:,}", f"{m / 3600:.1f} h", f"{young(0.005, m):.0f} s",
                     f"{100 * overhead(1.0, math.inf, m, 3600.0):.2f}%", f"{100 * overhead(1.0, 1, m, 3600.0):.2f}%",
                     f"{100 * overhead(1.0, max(1.0, young(Timing().save_base, m)), m, 3600.0):.2f}%"])
    parts += ["\n## A one-hour job that needs all of its machines, highest band\n",
              markdown_table(["machines the job spans", "time between interruptions of the job", "best interval",
                              "never", "every step", "formula's interval"], rows)]
    if check:
        parts.append(f"\n## Check of the closed form\n\nAgainst the simulator on {check['cells']} conditions where failures are rare "
                     f"relative to the save interval: mean absolute difference {100 * check['mean']:.2f} percentage points of overhead, "
                     f"largest {100 * check['max']:.2f}.\n")
    return "\n".join(parts)


def plot(counts, out_dir):
    total = sum(counts)
    fig, axes = new_figure(columns=3, width=4.6, height=3.4)
    left, middle, right = axes[0]

    shares = [100 * c / total for c in counts]
    bars = left.bar(range(len(BANDS)), shares, width=0.62, color=NEUTRAL)
    for bar, (label, share), value in zip(bars, BANDS, shares):
        left.annotate(f"{value:.0f}%", (bar.get_x() + bar.get_width() / 2, value), xytext=(0, 4), textcoords="offset points",
                      ha="center", fontsize=9, color=INK)
    left.set_xticks(range(len(BANDS)), [f"{label}\n{mtbf_from_monthly(share) / 86400:.0f} days" for label, share in BANDS], fontsize=8.5)
    left.set_ylim(0, max(shares) * 1.2)
    left.set_title("Spot capacity by interruption rate")
    left.set_ylabel("Share of region and type pairs (%)")
    left.set_xlabel("Interrupted per month, and days between\ninterruptions of one machine")

    costs = [0.001 * 10 ** (i / 12) for i in range(0, 37)]   # 1 ms to 1 s
    for (label, share), shade in ((BANDS[0], NEUTRAL), (BANDS[-1], strategy_color("adaptive"))):
        m = mtbf_from_monthly(share)
        middle.plot([c * 1000 for c in costs], [young(c, m) / 60 for c in costs], color=shade, linewidth=2)
        middle.annotate(f"{label} a month", (costs[-1] * 1000, young(costs[-1], m) / 60), xytext=(-4, 7) if shade == NEUTRAL else (-44, -18),
                        textcoords="offset points", ha="right", fontsize=8.5, color=INK)
    middle.set_xscale("log")
    middle.set_yscale("log")
    middle.set_xticks([1, 10, 100, 1000], ["1 ms", "10 ms", "100 ms", "1 s"])
    middle.set_yticks([1, 10, 100, 1000], ["1 min", "10 min", "100 min", "1,000 min"])
    middle.minorticks_off()
    middle.set_title("Best gap between saves")
    middle.set_xlabel("Cost of one save")
    middle.set_ylabel("Work between saves")

    worst = mtbf_from_monthly(BANDS[-1][1])
    steps = [0.001 * 10 ** (i / 12) for i in range(0, 49)]   # 1 ms to 10 s
    work = 3600.0
    lines = [("save every step", strategy_color("every_step"), lambda s: overhead(s, 1, worst, work)),
             ("never save", strategy_color("restart"), lambda s: overhead(s, math.inf, worst, work)),
             ("formula's interval", strategy_color("adaptive"),
              lambda s: overhead(s, max(1.0, young(Timing().save_base, worst) / s), worst, work))]
    for name, shade, fn in lines:
        values = [100 * fn(s) for s in steps]
        right.plot([s * 1000 for s in steps], values, color=shade, linewidth=2)
        at = 14 if name == "save every step" else 0
        right.annotate(name, (steps[at] * 1000, values[at]), xytext=(8, 4) if at else (5, 6), textcoords="offset points",
                       fontsize=8.5, color=INK)
    right.set_xscale("log")
    right.set_yscale("log")
    right.set_xticks([1, 10, 100, 1000, 10000], ["1 ms", "10 ms", "100 ms", "1 s", "10 s"])
    right.set_yticks([0.01, 0.1, 1, 10, 100], ["0.01%", "0.1%", "1%", "10%", "100%"])
    right.minorticks_off()
    right.set_ylim(0.002, 1500)
    right.set_title("Cost of saving and of failures, >20% band")
    right.set_xlabel("Length of one step (one-hour job)")
    right.set_ylabel("Extra time")
    return [save_figure(fig, out_dir / "spot_rates.png", "What real spot interruption rates imply",
                        "Rates: AWS Spot Instance Advisor, Linux, all regions; middle of each band (25% for the top one). "
                        "Right: closed-form model with the simulator's timing constants.")]


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--fetch", action="store_true", help="download the feed before analysing it")
    args = parser.parse_args(argv)
    if args.fetch or not DATA.exists():
        DATA.parent.mkdir(parents=True, exist_ok=True)
        urllib.request.urlretrieve(FEED, DATA)
    OUT.mkdir(parents=True, exist_ok=True)
    counts = load_bands(DATA)
    (OUT / "summary.md").write_text(summary(counts, validate()))
    print(f"   wrote {OUT / 'summary.md'}")
    for path in plot(counts, OUT):
        print(f"   wrote {path}")


if __name__ == "__main__":
    main()
