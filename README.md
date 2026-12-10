# Durable Workflow Runtime

CS G527 Cloud Computing term project. This repository contains a small workflow runtime and a study of checkpointing and recovery under failures.

## What it does

Workflows run as ordered steps. The runtime records completed step results in PostgreSQL. If a worker stops, another worker claims the expired workflow, replays its journal, skips completed work, and continues. Leases and fencing prevent stale workers from changing workflow state; idempotency keys protect external side effects such as payments.

The project compares fixed checkpoint strategies with an adaptive policy that estimates checkpoint cost and failure rate. The experiments cover worker crashes, freezes, preemption, network partitions, database distance, and a simulator.

## Run the local system

Requirements: Docker Engine with Compose, and Python 3.11+ for local tools and tests.

```bash
docker compose up -d --build --scale worker=3
docker compose logs -f worker
```

Stop the services and remove the local database volume with:

```bash
docker compose down -v
```

## Development

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt
.venv/bin/pytest -m "not docker"
```

The experiment runner supports quick runs and plotting from saved results:

```bash
.venv/bin/python -m experiments.run q1 --quick
.venv/bin/python -m experiments.run q2 --plot-only
.venv/bin/python -m experiments.sim_study --quick
```

Generated results, run logs, video assets, course materials, local credentials, and secondary Markdown notes are excluded from Git by `.gitignore`. The report and detailed project notes remain available in the working copy.
