#!yeet
"""Temporary: wall and CPU time per sequential request on each transport, on this machine,
against `examples/server.py` in a process of its own (so its CPU time isn't counted).
"""

import asyncio
import socket
import subprocess
import sys
import time
from contextlib import suppress

from lothc import HTTPClient, NativeMode, SyncHTTPClient


def _wait_for_server(port: int) -> None:
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        with suppress(OSError), socket.create_connection(("127.0.0.1", port), timeout=1):
            return
        time.sleep(0.1)
    raise RuntimeError("the example server didn't start")


def _report(label: str, requests: int, wall: float, cpu: float) -> None:
    print(f"{label:<16} wall {wall / requests * 1e6:8.1f}us  cpu {cpu / requests * 1e6:8.1f}us")


async def _time_async(base_url: str, native: NativeMode, requests: int) -> None:
    async with HTTPClient(base_url=base_url, native=native) as client:
        for _ in range(200):
            await client.get("items/7", into=dict)
        wall, cpu = time.perf_counter(), time.process_time()
        for _ in range(requests):
            await client.get("items/7", into=dict)
        _report(
            f"async native={native}",
            requests,
            time.perf_counter() - wall,
            time.process_time() - cpu,
        )


def _time_sync(base_url: str, native: NativeMode, requests: int) -> None:
    with SyncHTTPClient(base_url=base_url, native=native) as client:
        for _ in range(200):
            client.get("items/7", into=dict)
        wall, cpu = time.perf_counter(), time.process_time()
        for _ in range(requests):
            client.get("items/7", into=dict)
        _report(
            f"sync native={native}", requests, time.perf_counter() - wall, time.process_time() - cpu
        )


async def main(*, port: int = 8701, requests: int = 3000) -> None:
    serve = "import sys; sys.path.insert(0, 'examples'); import server; server.main()"
    server = subprocess.Popen([sys.executable, "-c", serve])  # noqa: S603
    try:
        _wait_for_server(port)
        base_url = f"http://127.0.0.1:{port}/"
        for _ in range(2):
            for native in ("on", "off"):
                await _time_async(base_url, native, requests)
                await asyncio.to_thread(_time_sync, base_url, native, requests)
    finally:
        server.terminate()
