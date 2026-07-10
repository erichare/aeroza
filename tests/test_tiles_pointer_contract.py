"""Regression tests for the completed-radar pointer contract.

``latest.json`` is both a high-water mark and the frontend's manifest of
renderable animation frames.  Those are subtly different concerns: an older
grid may finish after a newer one, and a coalescing worker can intentionally
skip a middle grid.  The payload therefore has to keep the newest completed
grid pinned while naming the exact file keys that really completed.
"""

from __future__ import annotations

import asyncio
import io
import json
from collections.abc import Iterable
from typing import Any
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError

import aeroza.tiles.prewarm as prewarm_module
from aeroza.ingest.mrms_zarr import MrmsGridLocator
from aeroza.stream.subscriber import InMemoryMrmsGridSubscriber
from aeroza.tiles.prewarm import PrewarmStats, _LatestGridMailbox, run_prewarm_consumer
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


class _RestartPointerR2(_PointerRecordingR2):
    """Fake whose bucket already contains a newer completion pointer."""

    def __init__(self, existing_pointer: dict[str, Any]) -> None:
        super().__init__()
        self.existing_pointer = existing_pointer

    async def get_latest_pointer(self) -> dict[str, Any]:
        return self.existing_pointer


class _FailingReadR2(_PointerRecordingR2):
    async def get_latest_pointer(self) -> dict[str, Any]:
        raise OSError("temporary R2 read failure")


class _FailOncePointerR2(_PointerRecordingR2):
    def __init__(self) -> None:
        super().__init__()
        self.put_attempts = 0

    async def put_latest_pointer(self, **kwargs: Any) -> None:
        self.put_attempts += 1
        if self.put_attempts == 1:
            raise OSError("temporary pointer PUT failure")
        await super().put_latest_pointer(**kwargs)


async def _wait_for_pointer_count(fake: _PointerRecordingR2, count: int) -> None:
    deadline = asyncio.get_running_loop().time() + 1.0
    while len(fake.pointer_calls) < count:
        if asyncio.get_running_loop().time() >= deadline:
            pytest.fail(f"expected {count} pointer writes, saw {len(fake.pointer_calls)}")
        await asyncio.sleep(0)


async def test_consumer_does_not_render_or_regress_to_older_late_arrival(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Once a newer grid completes, stale backlog work is discarded."""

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
    assert final_pointer["completed_file_keys"] == [newer.file_key]


async def test_consumer_seeds_monotonic_pointer_from_existing_r2_manifest(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A worker restart must not replace an existing newer pointer with old work."""

    async def complete_grid(*_args: object, **_kwargs: object) -> PrewarmStats:
        raise AssertionError("older backlog grid must not be rendered after restart")

    monkeypatch.setattr(prewarm_module, "prewarm_tiles_for_grid", complete_grid)
    newer = _locator("20260604-172442")
    older = _locator("20260604-172242")
    fake = _RestartPointerR2(
        {
            "fileKey": newer.file_key,
            "validAt": "2026-06-04T17:24:42+00:00",
            "product": "MergedReflectivityComposite",
            "level": "00.50",
            "completedFileKeys": [newer.file_key],
        }
    )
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
    await subscriber.push(older)
    await subscriber.close()
    await asyncio.wait_for(consumer, timeout=1.0)

    # The existing latest.json remains authoritative; no stale rewrite occurs.
    assert fake.pointer_calls == []


async def test_mailbox_keeps_newest_valid_time_when_events_arrive_out_of_order() -> None:
    mailbox = _LatestGridMailbox()
    newer = _locator("20260604-172442")
    older = _locator("20260604-172242")

    mailbox.put(newer)
    mailbox.put(older)

    item = await mailbox.get()
    assert item is not None
    assert item[0].file_key == newer.file_key
    assert item[1] == 1


async def test_mailbox_does_not_redeliver_stale_grid_after_newer_item_was_taken() -> None:
    mailbox = _LatestGridMailbox()
    newer = _locator("20260604-172442")
    older = _locator("20260604-172242")

    mailbox.put(newer)
    first = await mailbox.get()
    assert first is not None and first[0].file_key == newer.file_key

    mailbox.put(older)
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(mailbox.get(), timeout=0.02)


async def test_consumer_fails_closed_when_existing_pointer_cannot_be_read() -> None:
    subscriber = InMemoryMrmsGridSubscriber()

    with pytest.raises(OSError, match="temporary R2 read failure"):
        await asyncio.wait_for(
            run_prewarm_consumer(
                subscriber=subscriber,
                r2_client=_FailingReadR2(),  # type: ignore[arg-type]
                zooms=(0,),
                formats=("webp",),
            ),
            timeout=0.1,
        )

    assert subscriber.subscriber_count == 0


async def test_consumer_reconciles_and_retries_latest_catalog_grid_without_nats_event(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The database backstop repairs both a missed event and a failed attempt."""
    locator = _locator("20260604-172442")
    attempts = 0

    async def fail_once_then_complete(
        *_args: object,
        **_kwargs: object,
    ) -> PrewarmStats:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return PrewarmStats(rendered=0, failed=1, skipped_existing=0)
        return PrewarmStats(rendered=1, failed=0, skipped_existing=0)

    async def load_latest_catalog_grid() -> tuple[MrmsGridLocator, ...]:
        return (locator,)

    monkeypatch.setattr(
        prewarm_module,
        "prewarm_tiles_for_grid",
        fail_once_then_complete,
    )
    fake = _PointerRecordingR2()
    consumer = asyncio.create_task(
        run_prewarm_consumer(
            subscriber=InMemoryMrmsGridSubscriber(),
            r2_client=fake,  # type: ignore[arg-type]
            zooms=(0,),
            formats=("webp",),
            catalog_loader=load_latest_catalog_grid,
            reconcile_interval_s=0.01,
        )
    )
    try:
        await _wait_for_pointer_count(fake, 1)
    finally:
        consumer.cancel()
        await asyncio.gather(consumer, return_exceptions=True)

    assert attempts >= 2
    assert fake.pointer_calls[-1]["file_key"] == locator.file_key


async def test_catalog_reconciliation_retries_failed_latest_pointer_write(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Complete tiles are not enough: a failed public pointer must retry."""
    locator = _locator("20260604-172442")

    async def complete_grid(*_args: object, **_kwargs: object) -> PrewarmStats:
        return PrewarmStats(rendered=1, failed=0, skipped_existing=0)

    async def load_latest_catalog_grid() -> tuple[MrmsGridLocator, ...]:
        return (locator,)

    monkeypatch.setattr(prewarm_module, "prewarm_tiles_for_grid", complete_grid)
    fake = _FailOncePointerR2()
    consumer = asyncio.create_task(
        run_prewarm_consumer(
            subscriber=InMemoryMrmsGridSubscriber(),
            r2_client=fake,  # type: ignore[arg-type]
            zooms=(0,),
            formats=("webp",),
            catalog_loader=load_latest_catalog_grid,
            reconcile_interval_s=0.01,
        )
    )
    try:
        await _wait_for_pointer_count(fake, 1)
    finally:
        consumer.cancel()
        await asyncio.gather(consumer, return_exceptions=True)

    assert fake.put_attempts >= 2
    assert fake.pointer_calls[-1]["file_key"] == locator.file_key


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


async def test_r2_reads_existing_pointer_to_seed_restart_state() -> None:
    existing = {
        "fileKey": _file_key("20260604-172442"),
        "validAt": "2026-06-04T17:24:42+00:00",
        "product": "MergedReflectivityComposite",
        "level": "00.50",
        "completedFileKeys": [
            _file_key("20260604-172042"),
            _file_key("20260604-172442"),
        ],
    }
    fake_client = MagicMock()
    body = io.BytesIO(json.dumps(existing).encode("utf-8"))
    fake_client.get_object.return_value = {"Body": body}
    r2 = R2Client(bucket="radar", endpoint="https://r2.example", _client=fake_client)

    pointer = await r2.get_latest_pointer()

    assert pointer == existing
    assert body.closed


async def test_r2_missing_pointer_is_safe_empty_restart_state() -> None:
    fake_client = MagicMock()
    fake_client.exceptions.ClientError = ClientError
    fake_client.get_object.side_effect = ClientError(
        {"Error": {"Code": "NoSuchKey", "Message": "missing"}},
        "GetObject",
    )
    r2 = R2Client(bucket="radar", endpoint="https://r2.example", _client=fake_client)

    assert await r2.get_latest_pointer() is None
