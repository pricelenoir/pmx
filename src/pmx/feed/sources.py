"""`pmx serve --replay`: a recorded day replayed into a hub in this process (live `pmx serve` is the engine
without strategies: `engine/run.py`)."""

from __future__ import annotations

import asyncio
from datetime import date
from pathlib import Path

from pmx.connectors.base import Decoder
from pmx.feed.hub import FeedHub
from pmx.recorder.replay import replay


async def run_replay(
    root: Path, venue: str, decoder: Decoder, day: date, hub: FeedHub, stop: asyncio.Event, *, speed: float = 1.0
) -> None:
    """Recorded `day` through the live decoder, paced at `speed`x (0 = as fast as possible), conflated
    by recorded receive time like a live feed."""
    from pmx.feed.publisher import Publisher

    pub = Publisher(hub)
    hub.set_status(True, f"replaying {day} at {speed:g}x")
    prev: int | None = None
    for n, (recv_ns, ev) in enumerate(replay(root, venue, decoder, day, day)):
        if stop.is_set():
            return
        gap = (recv_ns - prev) / 1e9 / speed if prev is not None and speed > 0 else 0.0
        prev = recv_ns
        if gap > 0.001:
            await asyncio.sleep(min(gap, 5.0))
        elif n % 500 == 0:
            await asyncio.sleep(0)
        pub.on_event(ev, recv_ns // 1_000_000)
    if prev is not None:
        pub.flush(prev // 1_000_000 + 60_000)
    hub.set_status(False, f"replay of {day} finished")
    await stop.wait()
