"""Q10: what changes when the database is not on the same machine?

On the laptop a save costs a few milliseconds because Postgres is next door.
In a cloud deployment the database is in another zone or another region, or
is a managed service reached over the network, and every save pays the
round trip. Here the same workload runs with the database at three
distances (a relay delays each direction between workers and Postgres) and,
when a connection string is available, against a real managed cloud
Postgres.

A fixed "every k" does not know the distance. The adaptive policy measures
what a save costs, so it should save less often as the database moves away.
"""
from durable.bench import RunConfig, external_dsn

from .common import aggregate, fmt, markdown_table, new_figure, save_figure, strategy_bars, strategy_label

DISTANCES = {   # name -> (one-way delay in ms, label)
    "local": (0, "same machine"),
    "zone": (1, "+2 ms round trip"),
    "region": (10, "+20 ms round trip"),
}
CLOUD = "cloud"
CLOUD_LABEL = "managed cloud Postgres"
# The last two are policies from practice: a 5% overhead budget (CheckFreq) and a fixed 1 s interval.
STRATEGIES = ["every_k:1", "every_k:8", "restart", "adaptive", "budget:0.05", "every_t:1"]
MTBFS = [None, 4]


def _places(quick: bool):
    places = ["local", "region"] if quick else list(DISTANCES)
    return places + ([CLOUD] if external_dsn() else [])


def configs(quick: bool):
    out = []
    for place in _places(quick):
        for mtbf in ([4] if quick else MTBFS):
            for strategy in (["every_k:1", "adaptive"] if quick else STRATEGIES):
                cloud = place == CLOUD
                out.append(RunConfig(
                    name=f"q10-{place}-mtbf{mtbf or 'none'}-{strategy.replace(':', '').replace('.', '')}",
                    workflow="chain", args=[[0.05] * (60 if quick else 200)],
                    # The cloud database is far away (hundreds of ms per round trip), so its runs are
                    # one round of workflows with a longer lease, or they would take hours.
                    count=3 if quick or cloud else 12, lease_seconds=5 if cloud else 2,
                    strategy=strategy, workers=3, failure="crash", mtbf=mtbf, downtime=1,
                    db_delay_ms=DISTANCES.get(place, (0, ""))[0], external_db=cloud, timeout_seconds=1800 if cloud else 600,
                ))
    return out


def place_of(result) -> str:
    return result["config"]["name"].split("-")[1]


def place_label(place: str) -> str:
    return CLOUD_LABEL if place == CLOUD else DISTANCES[place][1]


def _key(result):
    return place_of(result), result["config"]["mtbf"], result["config"]["strategy"]


def _failures(mtbf) -> str:
    return "no failures" if mtbf is None else f"a kill every {mtbf:g} s"


def _ms(result):
    value = result["metrics"].get("save_seconds_mean")
    return None if value is None else value * 1000


def summary(results) -> str:
    time = aggregate(results, by=_key, value="run_seconds.mean")
    p95 = aggregate(results, by=_key, value="run_seconds.p95")
    cost = aggregate(results, by=_key, value=_ms)
    saves = aggregate(results, by=_key, value="saves")
    rows = []
    for place in [*DISTANCES, CLOUD]:
        for mtbf in MTBFS:
            group = {k[2]: v for k, v in time.items() if k[:2] == (place, mtbf)}
            if not group:
                continue
            best = min(v["mean"] for v in group.values())
            for strategy in STRATEGIES:
                key = (place, mtbf, strategy)
                if key in time:
                    rows.append([place_label(place), _failures(mtbf), strategy_label(strategy), fmt(time[key], 2), fmt(p95.get(key), 2),
                                 f"+{(time[key]['mean'] / best - 1) * 100:.0f}%", fmt(cost.get(key), 1), f"{saves[key]['mean']:.0f}"])
    return markdown_table(["database", "failures", "strategy", "time per workflow (s)", "95th percentile (s)",
                           "behind the best", "one save (ms)", "saves per run"], rows)


def plot(results, out_dir):
    time = aggregate(results, by=_key, value="run_seconds.mean")
    places = [p for p in [*DISTANCES, CLOUD] if any(k[0] == p for k in time)]
    mtbfs = [m for m in MTBFS if any(k[1] == m for k in time)]
    fig, axes = new_figure(columns=len(places), rows=len(mtbfs), width=4.6, height=3.2)
    for row, mtbf in zip(axes, mtbfs):
        for ax, place in zip(row, places):
            table = {k[2]: v for k, v in time.items() if k[:2] == (place, mtbf)}
            strategy_bars(ax, table, STRATEGIES, f"{place_label(place)}, {_failures(mtbf)}",
                          ylabel="Seconds per workflow" if place == places[0] else "")
    return [save_figure(fig, out_dir / "q10_distance.png", "Q10. The same workload as the database moves away",
                        "200 steps of 50 ms. Bars: mean of repeated runs; whiskers: standard deviation. Lower is better.")]
