"""Run an experiment and draw its figures.

    python -m experiments.run q1 --quick          a small grid, a few minutes
    python -m experiments.run q2 --reps 5         the full grid, five repetitions
    python -m experiments.run all                 everything (well over an hour)
    python -m experiments.run q3 --plot-only      redraw from results already on disk

Results go to results/<experiment>/ (results/quick/<experiment>/ with --quick):
one JSON file and one raw trace per run, summary.md, and the figures.
Interrupted runs can be started again; finished configurations are skipped.
"""
import argparse
from pathlib import Path

from durable.bench import Bench

from . import q1_overhead, q2_interval, q3_fencing, q4_lease, q5_robustness, q6_shift, q7_failures, q8_ablation, q9_baseline, q10_distance
from .common import load_results, run_grid

EXPERIMENTS = {"q1": q1_overhead, "q2": q2_interval, "q3": q3_fencing, "q4": q4_lease,
               "q5": q5_robustness, "q6": q6_shift, "q7": q7_failures, "q8": q8_ablation, "q9": q9_baseline, "q10": q10_distance}


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("experiment", choices=[*EXPERIMENTS, "all"])
    parser.add_argument("--quick", action="store_true", help="a small grid to check that everything works")
    parser.add_argument("--reps", type=int, help="repetitions per configuration (default 3, or 1 with --quick)")
    parser.add_argument("--plot-only", action="store_true", help="do not run anything; redraw from saved results")
    parser.add_argument("--out", type=Path, default=Path("results"))
    args = parser.parse_args(argv)

    names = list(EXPERIMENTS) if args.experiment == "all" else [args.experiment]
    reps = args.reps or (1 if args.quick else 3)
    root = args.out / "quick" if args.quick else args.out
    benches = {}   # one per kind of bench, built the first time an experiment needs it
    try:
        for name in names:
            module, out_dir = EXPERIMENTS[name], root / name
            if args.plot_only:
                results = load_results(out_dir)
            else:
                make_bench = getattr(module, "make_bench", Bench)   # Q9 brings its own: two systems
                if make_bench not in benches:
                    benches[make_bench] = make_bench()
                    benches[make_bench].build()
                bench = benches[make_bench]
                configs = module.configs(args.quick)
                print(f"== {name}: {len(configs)} configurations x {reps} repetitions")
                results = run_grid(bench, configs, out_dir, reps=reps)
            if not results:
                print(f"== {name}: no results in {out_dir}")
                continue
            (out_dir / "summary.md").write_text(module.summary(results))
            for path in module.plot(results, out_dir):
                print(f"   wrote {path}")
            print(f"   wrote {out_dir / 'summary.md'}")
    finally:
        for bench in benches.values():
            bench.down()


if __name__ == "__main__":
    main()
