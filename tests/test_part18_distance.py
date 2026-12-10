"""Part 18: a database that is not next door (delay relay, external database mode, Q10's grid)."""
import asyncio
import time

import pytest

from durable.bench import RunConfig, compose_environment, compose_files, external_dsn
from durable.delay_proxy import serve
from experiments import q10_distance


def test_the_relay_delays_each_direction_and_keeps_the_bytes_in_order():
    async def scenario():
        async def echo(reader, writer):
            while data := await reader.read(1024):
                writer.write(data)
                await writer.drain()
            writer.close()

        target = await asyncio.start_server(echo, "127.0.0.1", 0)
        port = target.sockets[0].getsockname()[1]
        relay = await serve(0, "127.0.0.1", port, delay=0.05, host="127.0.0.1")
        relay_port = relay.sockets[0].getsockname()[1]
        reader, writer = await asyncio.open_connection("127.0.0.1", relay_port)
        started = time.perf_counter()
        writer.write(b"one,")
        writer.write(b"two,")
        writer.write(b"three")
        await writer.drain()
        got = await reader.readexactly(len(b"one,two,three"))
        took = time.perf_counter() - started
        writer.close()
        relay.close()
        target.close()
        return got, took

    got, took = asyncio.run(scenario())
    assert got == b"one,two,three"
    assert 0.1 <= took < 0.5      # two directions of 50 ms, and chunks do not queue behind each other


def test_compose_files_follow_the_run():
    plain = RunConfig("a", "chain", 1)
    assert compose_files(plain) == "docker-compose.yml"
    assert "docker-compose.delay.yml" in compose_files(RunConfig("a", "chain", 1, db_delay_ms=5))
    assert "docker-compose.external.yml" in compose_files(RunConfig("a", "chain", 1, external_db=True))
    env = compose_environment(RunConfig("a", "chain", 1, db_delay_ms=5), "run", 1, 2, "/tmp/x")
    assert env["DB_DELAY_MS"] == "5" and env["EXTERNAL_DSN"] == ""


def test_the_external_database_comes_from_the_environment(monkeypatch):
    monkeypatch.setenv("DURABLE_EXTERNAL_DSN", "postgresql://user:secret@example.invalid/db")
    assert external_dsn() == "postgresql://user:secret@example.invalid/db"
    env = compose_environment(RunConfig("a", "chain", 1, external_db=True), "run", 1, 2, "/tmp/x")
    assert env["EXTERNAL_DSN"].endswith("example.invalid/db")


def test_q10_grid_adds_the_cloud_database_only_when_one_is_configured(monkeypatch, tmp_path):
    monkeypatch.delenv("DURABLE_EXTERNAL_DSN", raising=False)
    monkeypatch.setattr("durable.bench.ROOT", tmp_path)
    without = q10_distance.configs(False)
    assert len(without) == 3 * 2 * 6 and not any(c.external_db for c in without)
    assert {c.db_delay_ms for c in without} == {0, 1, 10}
    monkeypatch.setenv("DURABLE_EXTERNAL_DSN", "postgresql://u:p@example.invalid/db")
    with_cloud = q10_distance.configs(False)
    assert len(with_cloud) == 4 * 2 * 6 and sum(c.external_db for c in with_cloud) == 12
    assert len({c.name for c in with_cloud}) == len(with_cloud)


def test_the_relay_drops_the_database_side_when_the_client_is_reset():
    """A killed worker resets its socket; the session behind the relay must end too, or its locks stay."""
    import socket
    import struct

    async def scenario():
        closed = asyncio.Event()

        async def target_side(reader, writer):
            writer.write(b"x" * 1024)          # traffic towards a client that is about to vanish
            while await reader.read(1024):
                pass
            closed.set()
            writer.close()

        target = await asyncio.start_server(target_side, "127.0.0.1", 0)
        relay = await serve(0, "127.0.0.1", target.sockets[0].getsockname()[1], delay=0.01, host="127.0.0.1")
        client = socket.create_connection(("127.0.0.1", relay.sockets[0].getsockname()[1]))
        client.sendall(b"begin")
        await asyncio.sleep(0.1)
        client.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))   # close with a reset
        client.close()
        try:
            await asyncio.wait_for(closed.wait(), 2)
        finally:
            relay.close()
            target.close()

    asyncio.run(scenario())
