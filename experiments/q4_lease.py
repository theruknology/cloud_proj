"""Q4: how long should the lease be?

A short lease notices a dead worker quickly, but also gives up on a worker
that only paused for a moment. Two failure types show the two sides: real
crashes (how long until the work resumes) and 1.5 s freezes (how often a
healthy worker is taken over for nothing).
"""
from durable.bench import RunConfig

from .common import NEUTRAL, aggregate, fmt, markdown_table, new_figure, save_figure, strategy_color

FREEZE_SECONDS = 1.5


def configs(quick: bool):
    leases = [1, 4] if quick else [0.5, 1, 2, 4, 8]
    out = []
    for failure, downtime in (("crash", 2), ("freeze", FREEZE_SECONDS)):
        for lease in leases:
            out.append(RunConfig(
                name=f"q4-{failure}-lease{lease:g}", workflow="chain", args=[[0.1] * 20], count=20 if quick else 60,
                workers=3, lease_seconds=lease, failure=failure, mtbf=5, downtime=downtime, timeout_seconds=240,
            ))
    return out


def _key(result):
    return result["config"]["failure"], result["config"]["lease_seconds"]


def _takeovers_per_failure(result):
    injected = result.get("failures_injected")
    return result["metrics"]["takeovers"] / injected if injected else None


def summary(results) -> str:
    recovery = aggregate(results, by=_key, value="recovery_seconds.mean")
    per_failure = aggregate(results, by=_key, value=_takeovers_per_failure)
    time = aggregate(results, by=_key, value="run_seconds.mean")
    rows = [[failure, f"{lease:g} s", fmt(recovery.get((failure, lease))), fmt(per_failure.get((failure, lease))),
             fmt(time.get((failure, lease)), 3)] for failure, lease in sorted(time)]
    return markdown_table(
        ["failure", "lease", "recovery time (s)", "takeovers per injected failure", "time per workflow (s)"], rows)


def plot(results, out_dir):
    panels = [
        ("crash", "recovery_seconds.mean", "Crashes: time until the work resumes", "Seconds until another worker takes over"),
        ("freeze", _takeovers_per_failure, f"{FREEZE_SECONDS:g} s freezes: healthy workers given up on",
         "Takeovers per freeze"),
    ]
    fig, axes = new_figure(columns=2, width=4.8)
    for ax, (failure, value, title, ylabel) in zip(axes[0], panels):
        table = {k[1]: v for k, v in aggregate(results, by=_key, value=value).items() if k[0] == failure}
        leases = sorted(table)
        if not leases:
            continue
        ax.errorbar(leases, [table[l]["mean"] for l in leases], yerr=[table[l]["std"] for l in leases], marker="o",
                    color=strategy_color("adaptive"), ecolor=NEUTRAL, elinewidth=1, capsize=3,
                    markeredgecolor="#fcfcfb", markeredgewidth=1.5)
        for l in leases:
            ax.annotate(f"{table[l]['mean']:.2f}", (l, table[l]["mean"] + table[l]["std"]), xytext=(0, 7), textcoords="offset points",
                        ha="center", fontsize=8.5, color="#0b0b0b")
        ax.set_xscale("log", base=2)
        ax.set_xticks(leases, [f"{l:g}" for l in leases])
        ax.minorticks_off()
        ax.set_ylim(0, max(max(table[l]["mean"] + table[l]["std"] for l in leases), 0.1) * 1.25)  # room for labels
        ax.set_title(title)
        ax.set_xlabel("Lease length (seconds)")
        ax.set_ylabel(ylabel)
    return [save_figure(fig, out_dir / "q4_lease.png", "Q4. Lease length: fast recovery against false alarms",
                        "Points: mean of repeated runs; whiskers: standard deviation.")]
