"""Shared test setup: one Postgres for the whole test run, clean tables per test."""
import os
from datetime import datetime, timedelta, timezone

import psycopg
import pytest

from durable.store import Store


@pytest.fixture(scope="session")
def dsn(tmp_path_factory):
    """Address of a Postgres to test against.

    Uses DURABLE_TEST_DSN if set, otherwise starts an embedded server.
    """
    external = os.environ.get("DURABLE_TEST_DSN")
    if external:
        yield external
        return
    import pixeltable_pgserver as pgserver

    server = pgserver.get_server(tmp_path_factory.mktemp("pgdata"), cleanup_mode="stop")
    try:
        yield server.get_uri()
    finally:
        server.cleanup()


@pytest.fixture
def make_store(dsn):
    """Build extra stores (each is its own database connection), closed after the test."""
    stores = []

    def make(clock=None, **options):
        s = Store(dsn, clock=clock, **options)
        stores.append(s)
        return s

    first = make()
    first.init_schema()
    first.reset()
    yield make
    for s in stores:
        s.close()


@pytest.fixture
def store(make_store):
    return make_store()


class FakeClock:
    """A clock the test moves by hand, so lease tests need no sleeping."""

    def __init__(self):
        self.now = datetime(2026, 1, 1, tzinfo=timezone.utc)

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += timedelta(seconds=seconds)


@pytest.fixture
def clock():
    return FakeClock()
