"""Housekeeping commands.

    python -m durable.admin init     create the tables (safe to run again)
"""
from __future__ import annotations

import argparse
import os
import time

import psycopg

from .store import Store


def init(dsn: str, wait_seconds: float = 30.0) -> None:
    """Create the tables, waiting for Postgres to come up first."""
    deadline = time.monotonic() + wait_seconds
    while True:
        try:
            store = Store(dsn)
            break
        except psycopg.OperationalError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.5)
    try:
        store.init_schema()
    finally:
        store.close()


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description="Durable runtime housekeeping.")
    parser.add_argument("command", choices=["init"])
    parser.add_argument("--dsn", default=os.environ.get("DURABLE_DSN"))
    args = parser.parse_args(argv)
    if not args.dsn:
        parser.error("give --dsn or set DURABLE_DSN")
    if args.command == "init":
        init(args.dsn)
        print("tables are ready")


if __name__ == "__main__":
    main()
