"""Regression coverage for bounded prewarm task scheduling."""

from __future__ import annotations

import asyncio
from collections.abc import Coroutine
from typing import Any

import pytest

import aeroza.tiles.prewarm as prewarm_module
from aeroza.ingest.mrms_zarr import MrmsGridLocator
from aeroza.tiles.prewarm import (
    DEFAULT_PREWARM_ZOOMS,
    PrewarmStats,
    conus_tile_coords,
    prewarm_tiles_for_grid,
)
from aeroza.tiles.render_pool import set_render_semaphore

pytestmark = pytest.mark.unit


async def test_prewarm_creates_only_a_bounded_number_of_worker_tasks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The 128-tile pyramid must not become 128 resident asyncio tasks."""
    worker_count = 3
    set_render_semaphore(asyncio.Semaphore(worker_count))
    monkeypatch.setattr(prewarm_module, "load_grid", lambda *_args: object())
    monkeypatch.setattr(
        prewarm_module,
        "render_tile_from_loaded_grid",
        lambda *_args, **_kwargs: b"tile",
    )

    class _R2:
        async def object_exists(self, **_kwargs: object) -> bool:
            return False

        async def put_tile(self, **_kwargs: object) -> None:
            return None

    locator = MrmsGridLocator(
        file_key="grid",
        zarr_uri="unused.zarr",
        variable="reflectivity",
        dims=("latitude", "longitude"),
        shape=(32, 32),
        dtype="float32",
        nbytes=32 * 32 * 4,
    )

    loop = asyncio.get_running_loop()
    previous_factory = loop.get_task_factory()
    created_tasks = 0

    def counting_factory(
        event_loop: asyncio.AbstractEventLoop,
        coroutine: Coroutine[Any, Any, Any],
        context: Any = None,
    ) -> asyncio.Task[Any]:
        nonlocal created_tasks
        created_tasks += 1
        if previous_factory is not None:
            return previous_factory(event_loop, coroutine, context=context)
        return asyncio.Task(coroutine, loop=event_loop, context=context)

    loop.set_task_factory(counting_factory)
    try:
        stats = await prewarm_tiles_for_grid(
            locator,
            r2_client=_R2(),  # type: ignore[arg-type]
            lru_cache=None,
            zooms=DEFAULT_PREWARM_ZOOMS,
            formats=("webp",),
        )
    finally:
        loop.set_task_factory(previous_factory)

    assert stats == PrewarmStats(
        rendered=sum(len(conus_tile_coords(zoom)) for zoom in DEFAULT_PREWARM_ZOOMS),
        failed=0,
        skipped_existing=0,
    )
    assert created_tasks <= worker_count
