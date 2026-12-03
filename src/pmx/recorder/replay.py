"""Replay a recorded source through its live decoder, in recorded order (the backtest runner merges sources by
receive time: `backtest/runner.py`)."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date
from pathlib import Path

from pmx.connectors.base import Decoder
from pmx.recorder.rawlog import Record, decode_contract, decode_event, iter_records, log_files, to_stream_item


def _decode(rec: Record, decoder: Decoder | None) -> list:
    ns, kind, payload = rec
    if kind == "m":
        return [decode_contract(payload)]
    if kind == "e":
        return [decode_event(payload)]
    item = to_stream_item(rec)
    return [] if item is None or decoder is None else decoder(item)


def replay(root: Path, source: str, decoder: Decoder, start: date | None = None,
           end: date | None = None) -> Iterator[tuple[int, object]]:
    """(recv_ns, event) for one source in recorded order. Contract metadata records come through as
    `Contract`s, `e` records as the events they hold."""
    for rec in iter_records(log_files(root, source, start, end)):
        for ev in _decode(rec, decoder):
            yield rec[0], ev

