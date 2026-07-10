"""Regression tests for the completed-radar pointer contract.

``latest.json`` is both a high-water mark and the frontend's manifest of
renderable animation frames.  Those are subtly different concerns: an older
grid may finish after a newer one, and a coalescing worker can intentionally
skip a middle grid.  The payload therefore has to keep the newest completed
grid pinned while naming the exact file keys that really completed.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterable
from typing import Any
from unittest.mock import MagicMock

import pytest

import aeroza.tiles.prewarm as prewarm_module
from aeroza.ingest.mrms_zarr import MrmsGridLocator
from aeroza.stream.subscriber import InMemoryMrmsGridSubscriber
from aeroza.tiles.prewarm import PrewarmStats, run_prewarm_consumer
from aeroza.tiles.r2 import R2Client

pytestmark = pytest.mark.unit


def _file_key(timestamp: str) -> str:
    day = timestamp[:8]
    return (
        f"CONUS/MergedReflectivityComposite_00.50/{day}/"
        f"MRMS_MergedReflectivityComposite_00.50_{timestamp}.grib2.gz"
    )


def _locator(timestamp: str) -> MrmsGridLocator:
    return MrmsGridLocator(
        file_key=_file_key(timestamp),
        zarr_uri="unused.zarr",
        variable="reflectivity",
        dims=("latitude", "longitude"),
        shape=(32, 32),
        dtype="float32",
        nbytes=32 * 32 * 4,
    )


class _PointerRecordingR2:
    """R2-shaped fake that captures the complete pointer write contract."""

    def __init__(self) -> None:
        self.pointer_calls: list[dict[str, Any]] = []

    async def put_latest_pointer(
        self,
        *,
        file_key: str,
        valid_at: str,
        product: str,
        level: str,
        completed_file_keys: Iterable[str] = (),
    ) -> None:
        self.pointer_calls.append(
            {
                "file_key": file_key,
                "valid_at": valid_at,
                "product": product,
                "level": level,
                "completed_file_keys": list(completed_file_keys),
            }
        )


async def _wait_for_pointer_count(fake: _PointerRecordingR2, count: int) -> None:
    deadline = asyncio.get_running_loop().time() + 1.0
    while len(fake.pointer_calls) < count:
        if asyncio.get_running_loop().time() >= deadline:
            pytest.fail(f"expected {count} pointer writes, saw {len(fake.pointer_calls)}")
        await asyncio.sleep(0)


async def test_latest_pointer_does_not_move_backward_when_older_grid_finishes_later(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A late completion may enrich the manifest but cannot lower latest."""

    async def complete_grid(*_args: object, **_kwargs: object) -> PrewarmStats:
        return PrewarmStats(rendered=1, failed=0, skipped_existing=0)

    monkeypatch.setattr(prewarm_module, "prewarm_tiles_for_grid", complete_grid)
    newer = _locator("20260604-172242")
    older = _locator("20260604-172042")
    fake = _PointerRecordingR2()
    subscriber = InMemoryMrmsGridSubscriber()
    consumer = asyncio.create_task(
        run_prewarm_consumer(
            subscriber=subscriber,
            r2_client=fake,  # type: ignore[arg-type]
            zooms=(0,),
            formats=("webp",),
        )
    )

    await subscriber.wait_for_subscriber_count(1)
    await subscriber.push(newer)
    await _wait_for_pointer_count(fake, 1)
    await subscriber.push(older)
    await subscriber.close()
    await asyncio.wait_for(consumer, timeout=1.0)

    final_pointer = fake.pointer_calls[-1]
    assert final_pointer["file_key"] == newer.file_key
    assert set(final_pointer["completed_file_keys"]) == {newer.file_key, older.file_key}


async def test_latest_pointer_lists_completed_keys_without_implying_coalesced_middle_grid(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If A and C render while B is coalesced, the manifest is exactly A/C."""
    first = _locator("20260604-172042")
    skipped = _locator("20260604-172242")
    latest = _locator("20260604-172442")
    first_started = asyncio.Event()
    release_first = asyncio.Event()
    processed: list[str] = []

    async def gated_complete(
        locator: MrmsGridLocator, *_args: object, **_kwargs: object
    ) -> PrewarmStats:
        processed.append(locator.file_key)
        if locator.file_key == first.file_key:
            first_started.set()
            await release_first.wait()
        return PrewarmStats(rendered=1, failed=0, skipped_existing=0)

    monkeypatch.setattr(prewarm_module, "prewarm_tiles_for_grid", gated_complete)
    fake = _PointerRecordingR2()
    subscriber = InMemoryMrmsGridSubscriber()
    consumer = asyncio.create_task(
        run_prewarm_consumer(
            subscriber=subscriber,
            r2_client=fake,  # type: ignore[arg-type]
            zooms=(0,),
            formats=("webp",),
        )
    )

    await subscriber.wait_for_subscriber_count(1)
    await subscriber.push(first)
    await asyncio.wait_for(first_started.wait(), timeout=1.0)
    await subscriber.push(skipped)
    await subscriber.push(latest)

    # Wait until the ingest side has moved both pending events into its
    # single-slot mailbox; the second put supersedes the middle grid.
    queue = subscriber._queues[0]
    deadline = asyncio.get_running_loop().time() + 1.0
    while not queue.empty():
        if asyncio.get_running_loop().time() >= deadline:
            pytest.fail("ingest did not drain the coalesced events")
        await asyncio.sleep(0)

    release_first.set()
    await subscriber.close()
    await asyncio.wait_for(consumer, timeout=1.0)

    assert processed == [first.file_key, latest.file_key]
    completed = fake.pointer_calls[-1]["completed_file_keys"]
    assert completed == [first.file_key, latest.file_key]
    assert skipped.file_key not in completed


async def test_r2_latest_payload_serializes_exact_completed_file_keys() -> None:
    """The JSON contract must carry the manifest, not just internal state."""
    fake_client = MagicMock()
    fake_client.put_object.return_value = {"ETag": '"deadbeef"'}
    r2 = R2Client(bucket="radar", endpoint="https://r2.example", _client=fake_client)
    first = _file_key("20260604-172042")
    latest = _file_key("20260604-172442")

    await r2.put_latest_pointer(
        file_key=latest,
        valid_at="2026-06-04T17:24:42+00:00",
        product="MergedReflectivityComposite",
        level="00.50",
        completed_file_keys=(first, latest),
    )

    payload = json.loads(fake_client.put_object.call_args.kwargs["Body"])
    assert payload["completedFileKeys"] == [first, latest]
