"""Q3: what breaks when a worker freezes and comes back, and what does each protection buy?

Workers are frozen for longer than a lease, so another worker takes their
order over, and then they wake up. Two protections are switched on and off:
fencing (the database rejects writes from an old epoch) and idempotency
keys (the outside service ignores a repeated request).
"""
from durable.bench import RunConfig

from .common import aggregate, fmt, label_bars, markdown_table, new_figure, save_figure, strategy_color

COMBOS = [(False, False), (True, False), (False, True), (True, True)]  # (fencing, keys)


def configs(quick: bool):
    return [
        RunConfig(
            name=f"q3-fencing{'on' if fencing else 'off'}-keys{'on' if keys else 'off'}",
            workflow="place_order", args=["order"], kwargs={"step_seconds": 0.3}, count=15 if quick else 40,
            workers=3, lease_seconds=1.5, failure="freeze", mtbf=3, downtime=4, fencing=fencing, mock_dedupe=keys,
            timeout_seconds=240,
        )
        for fencing, keys in COMBOS
    ]


def _key(result):
    return result["config"]["fencing"], result["config"]["mock_dedupe"]


def _per_100(name):
    return lambda r: 100 * r["metrics"][name] / r["metrics"]["submitted"] if r["metrics"].get(name) is not None else None


def _label(fencing, keys, sep=" ") -> str:
    return f"{'fencing' if fencing else 'no fencing'},{sep}{'keys' if keys else 'no keys'}"


def summary(results) -> str:
    effects = aggregate(results, by=_key, value=_per_100("duplicate_effects"))
    attempts = aggregate(results, by=_key, value=_per_100("duplicate_attempts"))
    takeovers = aggregate(results, by=_key, value="takeovers")
    failed = aggregate(results, by=_key, value="failed")
    rows = [[_label(*c), fmt(effects.get(c), 1), fmt(attempts.get(c), 1),
             f"{takeovers[c]['mean']:.1f}", f"{failed[c]['mean']:.1f}"] for c in COMBOS if c in effects]
    return markdown_table(
        ["protections", "duplicate effects per 100 orders", "repeated requests per 100 orders",
         "takeovers per run", "failed orders per run"], rows)


def plot(results, out_dir):
    panels = [
        ("duplicate_effects", "Side effects that happened twice", "The harm: a customer charged, shipped or emailed twice."),
        ("duplicate_attempts", "Requests that were sent twice", "How often a protection was needed at all."),
    ]
    fig, axes = new_figure(columns=2, width=5.0)
    for ax, (name, title, _) in zip(axes[0], panels):
        table = aggregate(results, by=_key, value=_per_100(name))
        combos = [c for c in COMBOS if c in table]
        bars = ax.bar(range(len(combos)), [table[c]["mean"] for c in combos], width=0.55,
                      yerr=[table[c]["std"] for c in combos], ecolor="#52514e", capsize=3, error_kw={"linewidth": 1},
                      color=strategy_color("adaptive"))
        label_bars(ax, bars, errors=[table[c]["std"] for c in combos])
        ax.set_xticks(range(len(combos)), [_label(*c, sep="\n") for c in combos], fontsize=8.5)
        ax.set_title(title)
        ax.set_ylabel("Per 100 orders")
        ax.set_ylim(0, max([table[c]["mean"] + table[c]["std"] for c in combos] + [1]) * 1.2)
    return [save_figure(fig, out_dir / "q3_duplicates.png", "Q3. Frozen workers that wake up: what each protection prevents",
                        "Workers frozen for 4 s with a 1.5 s lease. Bars: mean of repeated runs; whiskers: standard deviation.")]
