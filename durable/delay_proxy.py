"""A TCP relay that holds every chunk back for a fixed time.

Put between the workers and Postgres, it stands in for the network distance
to a database that is not on the same machine: each direction is delayed by
`--delay-ms`, so a round trip costs twice that.

    python -m durable.delay_proxy --listen 5432 --target postgres:5432 --delay-ms 5
"""
from __future__ import annotations

import argparse
import asyncio


async def _pump(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, delay: float) -> None:
    """Copy reader to writer, each chunk `delay` seconds late, without holding up the chunks behind it."""
    loop = asyncio.get_running_loop()
    queue: asyncio.Queue = asyncio.Queue()

    async def read():
        while True:
            try:
                data = await reader.read(65536)
            except (ConnectionError, OSError):
                data = b""      # a reset counts as the end, or the other side would wait for ever
            await queue.put((loop.time() + delay, data))
            if not data:
                return

    async def write():
        while True:
            due, data = await queue.get()
            wait = due - loop.time()
            if wait > 0:
                await asyncio.sleep(wait)
            if not data:
                return
            writer.write(data)
            await writer.drain()

    reading = asyncio.create_task(read())
    try:
        await write()
    except (ConnectionError, OSError):
        pass
    finally:
        reading.cancel()
        try:
            writer.close()
        except OSError:
            pass


async def serve(listen_port: int, target_host: str, target_port: int, delay: float, host: str = "0.0.0.0") -> asyncio.AbstractServer:
    async def handle(client_reader, client_writer):
        try:
            server_reader, server_writer = await asyncio.open_connection(target_host, target_port)
        except OSError:
            client_writer.close()
            return
        # When either direction ends, the whole connection ends. A killed worker must not
        # leave its database session open: an open transaction there keeps its row locks.
        pumps = [asyncio.create_task(_pump(client_reader, server_writer, delay)),
                 asyncio.create_task(_pump(server_reader, client_writer, delay))]
        try:
            await asyncio.wait(pumps, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for pump in pumps:
                pump.cancel()
            for writer in (client_writer, server_writer):
                try:
                    writer.close()
                except OSError:
                    pass

    return await asyncio.start_server(handle, host, listen_port)


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--listen", type=int, default=5432)
    parser.add_argument("--target", default="postgres:5432")
    parser.add_argument("--delay-ms", type=float, default=0.0)
    args = parser.parse_args(argv)
    target_host, _, target_port = args.target.partition(":")

    async def run():
        server = await serve(args.listen, target_host, int(target_port or 5432), args.delay_ms / 1000)
        async with server:
            await server.serve_forever()

    asyncio.run(run())


if __name__ == "__main__":
    main()
