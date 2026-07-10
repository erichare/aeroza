"""Pre-render and publish the CONUS tile pyramid for every new MRMS grid.

Previous shape (PR #66, deprecated): rendered z=4..6 into the in-process
LRU on each NATS event. That was a band-aid — the LRU lives inside the
API process and dies on every restart, the coverage stopped at z=6 so
real user zoom-ins fell back to on-demand renders, and "warm one
process's LRU" doesn't help when the API has multiple replicas.

Current shape: render the pyramid (``z=0..6``) over the CONUS
bbox and **upload every tile to Cloudflare R2** under the deterministic
key ``{file_key}/{z}/{x}/{y}.{webp|png}``. The frontend points
``tiles.aeroza.app`` at that bucket via a Cloudflare custom domain;
``Cache-Control: public, max-age=31536000, immutable`` lets the edge
cache the response forever. The on-demand FastAPI tile route stays as
a local-development and manual-backfill path; a production build configured
with the static origin waits on ``latest.json`` and should hit R2 100% of the
time.

When R2 isn't configured (local dev, tests without monkeypatched env)
direct prewarm API can still target an in-process LRU for tests and local
smoke runs. The production CLI requires R2 for externally useful output.

Strategy:

* Listen for ``aeroza.mrms.grids.new`` events on NATS and periodically
  reconcile the newest durable Postgres locator so ephemeral event loss is
  repaired.
* For each event, render every CONUS tile coord in ``z=0..6`` (~128
  tiles per grid). Re-use the shared render semaphore so prewarm
  cannot starve any live request handling that still hits the
  fallback route.
* Skip tiles that already exist in R2 (HEAD probe). NATS delivers
  at-least-once, so re-publishing the same event must be a no-op.

Failure mode: per-tile render or upload errors are logged and keep the public
pointer on the last complete frame. The catalog backstop retries the newest
incomplete grid. Startup pointer/read failures terminate the worker so its
process manager restarts it rather than leaving a silently dead service.
"""

from __future__ import annotations

import asyncio
import math
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Final

import structlog

from aeroza.ingest.mrms import parse_mrms_key
from aeroza.ingest.mrms_zarr import MrmsGridLocator
from aeroza.stream.subscriber import MrmsGridSubscriber
from aeroza.tiles.cache import CacheKey, TilePngCache
from aeroza.tiles.r2 import R2Client
from aeroza.tiles.raster import TileFormat, load_grid, render_tile_from_loaded_grid
from aeroza.tiles.render_pool import get_render_concurrency, get_render_semaphore

log = structlog.get_logger(__name__)

# CONUS bounding box (lng_w, lat_s, lng_e, lat_n). Mirrors the
# ``DEFAULT_BOUNDS`` MapLibre uses on the live map page so the prewarm
# covers exactly the viewport every cold visitor lands on.
CONUS_BBOX: Final[tuple[float, float, float, float]] = (-125.0, 24.0, -66.0, 50.0)

# Zoom levels to prewarm. ``z=0..6`` covers MapLibre's low-resolution
# ancestors, the page's fit-bounds camera (z=4 on first paint), and
# metro-level zoom. We deliberately stop at
# z=6 for throughput: across the CONUS bbox z=7 (~286 tiles) and z=8
# (~1075) are ~1360 of the ~1489 tiles in a full z=0..8 pyramid, and on the
# shared production worker each tile can take about 1s — so prewarming them
# can run far past the ~2-min grid cadence, and the CDN
# could never catch up to "now". Trimming to z=0..6 (~128 tiles) lets
# prewarm finish a grid in time so the live pin tracks real time. z>=7 is
# handled by MapLibre overzooming the completed z=6 source, bounding
# deep-zoom cost independently of viewer behaviour. Re-add z=7/8 here if
# the box is scaled up and the source's advertised ``maxzoom`` advances.
#
# Effective tile count after the bbox-intersect shaving below, per zoom:
# {z=0: 1, z=1: 1, z=2: 2, z=3: 4, z=4: 8, z=5: 28, z=6: 84}
# → ~128 tiles for z=0..6.
DEFAULT_PREWARM_ZOOMS: Final[tuple[int, ...]] = (0, 1, 2, 3, 4, 5, 6)

# Formats to prewarm. WebP is what every modern browser asks for and
# what the deployed dashboard requests by default. PNG is kept for the
# rare curl-with-Accept-image/png-only case the fallback FastAPI route
# still handles natively — at the R2 layer we *don't* upload PNG, to
# halve the storage and write-op footprint. Any PNG request falls
# through to the on-demand route (essentially never hit in production).
DEFAULT_PREWARM_FORMATS: Final[tuple[TileFormat, ...]] = ("webp",)

# The map currently requests at most 200 catalog frames. Keep a little more
# restart-safe completion history than that without allowing ``latest.json``
# to grow forever on a long-lived worker.
MAX_COMPLETED_POINTER_KEYS: Final[int] = 256

# Core NATS delivery is intentionally lightweight but ephemeral. The worker
# also polls the durable grid catalog on this cadence so a deploy race or a
# swallowed publish failure cannot leave the current grid unprewarmed forever.
DEFAULT_CATALOG_RECONCILE_INTERVAL_SECONDS: Final[float] = 30.0

CatalogLoader = Callable[[], Awaitable[Iterable[MrmsGridLocator]]]


@dataclass(frozen=True, slots=True)
class PrewarmStats:
    """Tally returned from :func:`prewarm_tiles_for_grid`. Useful for
    tests and for the structured log line the consumer emits per grid.

    ``rendered`` counts tiles successfully encoded *and* uploaded (or
    LRU-cached, when R2 is disabled). ``skipped_existing`` counts
    tiles that were already in R2 (or the LRU) before this event.
    ``failed`` counts probe, render, or upload exceptions; the loop logs each
    and keeps going.
    """

    rendered: int
    failed: int
    skipped_existing: int


@dataclass(frozen=True, slots=True)
class _PointerTarget:
    """Metadata for the newest completed grid the public pointer may expose."""

    file_key: str
    valid_at: datetime
    product: str
    level: str


def conus_tile_coords(zoom: int) -> tuple[tuple[int, int], ...]:
    """Return the (x, y) tile coords covering CONUS at ``zoom``.

    Uses the standard slippy-map tile math: ``2^z`` total tiles per
    axis, x uniform in longitude, y the Mercator latitude formula.
    Returns an immutable tuple so callers can freely cache it.
    """
    if zoom < 0:
        raise ValueError(f"zoom must be non-negative, got {zoom}")
    n = 1 << zoom
    lng_w, lat_s, lng_e, lat_n = CONUS_BBOX

    def lng_to_x(lng: float) -> int:
        return int((lng + 180.0) / 360.0 * n)

    def lat_to_y(lat: float) -> int:
        clamped = max(-85.0511, min(85.0511, lat))
        rad = math.radians(clamped)
        return int((1.0 - math.log(math.tan(rad) + 1.0 / math.cos(rad)) / math.pi) / 2.0 * n)

    x_min = max(0, min(n - 1, lng_to_x(lng_w)))
    x_max = max(0, min(n - 1, lng_to_x(lng_e)))
    # Mercator y grows southward; north is the smaller index.
    y_min = max(0, min(n - 1, lat_to_y(lat_n)))
    y_max = max(0, min(n - 1, lat_to_y(lat_s)))

    coords: list[tuple[int, int]] = []
    for x in range(x_min, x_max + 1):
        for y in range(y_min, y_max + 1):
            coords.append((x, y))
    return tuple(coords)


async def prewarm_tiles_for_grid(
    locator: MrmsGridLocator,
    *,
    r2_client: R2Client | None,
    lru_cache: TilePngCache | None,
    zooms: Iterable[int] = DEFAULT_PREWARM_ZOOMS,
    formats: Iterable[TileFormat] = DEFAULT_PREWARM_FORMATS,
) -> PrewarmStats:
    """Render the full pyramid for ``locator`` and publish each tile.

    Publication target depends on the caller-supplied context:

    * ``r2_client is not None``: each tile is uploaded to R2. The
      ``Cache-Control: immutable`` directive lets Cloudflare hold the
      response at every edge for the bucket's lifetime. This is the
      production path.
    * ``r2_client is None and lru_cache is not None``: tiles populate
      the in-process LRU. Useful in local dev (no R2 configured) so
      the on-demand FastAPI route still benefits from pre-rendered
      bytes.
    * Both ``None``: the function still runs (useful for tests) but
      every rendered tile is dropped on the floor.

    Each render goes through :func:`asyncio.to_thread` (Pillow + numpy
    are GIL-heavy) and acquires the shared render semaphore so a
    prewarm burst back-pressures the same way live tile renders do.
    Already-uploaded tiles are skipped via HEAD probe (R2 path) or
    LRU lookup (fallback path) — re-running the same event is a
    no-op.
    """
    semaphore = get_render_semaphore()
    zooms = tuple(zooms)
    formats = tuple(formats)

    # Load the grid into memory once and render every tile from it. The
    # per-tile alternative (``render_tile_image`` re-opening the Zarr store
    # each call) makes 128 store-opens even for the bounded default pyramid
    # (and nearly 1500 for the former z0..8 range). That I/O dominated the
    # grid cadence; one load plus in-memory slicing removes it.
    # A load failure (bad/absent store) fails the whole grid at once.
    try:
        grid = await asyncio.to_thread(load_grid, locator.zarr_uri, locator.variable)
    except Exception as exc:
        total = sum(len(conus_tile_coords(z)) for z in zooms) * len(formats)
        log.warning(
            "tiles.prewarm.grid_load_failed",
            file_key=locator.file_key,
            error=str(exc),
        )
        return PrewarmStats(rendered=0, failed=total, skipped_existing=0)

    async def _prewarm_tile(zoom: int, x: int, y: int, fmt: TileFormat) -> PrewarmStats:
        # Bound the whole per-tile pipeline, not only the CPU render. This
        # overlaps useful R2 I/O while preventing a full pyramid from fanning
        # out into an unbounded burst of HEADs/uploads. Sharing the render
        # semaphore also preserves capacity for live tile requests.
        async with semaphore:
            try:
                already_published = await _already_published(
                    r2_client=r2_client,
                    lru_cache=lru_cache,
                    file_key=locator.file_key,
                    z=zoom,
                    x=x,
                    y=y,
                    fmt=fmt,
                )
            except Exception as exc:
                log.warning(
                    "tiles.prewarm.probe_failed",
                    file_key=locator.file_key,
                    z=zoom,
                    x=x,
                    y=y,
                    format=fmt,
                    error=str(exc),
                )
                return PrewarmStats(rendered=0, failed=1, skipped_existing=0)

            # Skip if we've already published this tile (NATS at-least-once
            # delivery + Railway redeploys mean duplicate events are normal).
            if already_published:
                return PrewarmStats(rendered=0, failed=0, skipped_existing=1)

            try:
                body = await asyncio.to_thread(
                    render_tile_from_loaded_grid,
                    grid,
                    z=zoom,
                    x=x,
                    y=y,
                    format=fmt,
                )
            except Exception as exc:
                log.warning(
                    "tiles.prewarm.render_failed",
                    file_key=locator.file_key,
                    z=zoom,
                    x=x,
                    y=y,
                    format=fmt,
                    error=str(exc),
                )
                return PrewarmStats(rendered=0, failed=1, skipped_existing=0)

            try:
                await _publish_tile(
                    r2_client=r2_client,
                    lru_cache=lru_cache,
                    file_key=locator.file_key,
                    z=zoom,
                    x=x,
                    y=y,
                    fmt=fmt,
                    body=body,
                )
            except Exception as exc:
                log.warning(
                    "tiles.prewarm.publish_failed",
                    file_key=locator.file_key,
                    z=zoom,
                    x=x,
                    y=y,
                    format=fmt,
                    error=str(exc),
                )
                return PrewarmStats(rendered=0, failed=1, skipped_existing=0)

            return PrewarmStats(rendered=1, failed=0, skipped_existing=0)

    work_items = iter(
        (zoom, x, y, fmt) for zoom in zooms for x, y in conus_tile_coords(zoom) for fmt in formats
    )
    total_tiles = sum(len(conus_tile_coords(zoom)) for zoom in zooms) * len(formats)
    if total_tiles == 0:
        return PrewarmStats(rendered=0, failed=0, skipped_existing=0)

    # A semaphore around 128 eagerly-scheduled coroutines bounds active work
    # but still leaves 128 resident tasks. Instead, create at most one worker
    # per configured shared render permit; workers pull synchronously
    # from the shared iterator and retain the same end-to-end semaphore guard.
    worker_count = min(total_tiles, get_render_concurrency())

    async def _worker() -> PrewarmStats:
        rendered = 0
        failed = 0
        skipped = 0
        for zoom, x, y, fmt in work_items:
            result = await _prewarm_tile(zoom, x, y, fmt)
            rendered += result.rendered
            failed += result.failed
            skipped += result.skipped_existing
        return PrewarmStats(rendered=rendered, failed=failed, skipped_existing=skipped)

    worker_results = await asyncio.gather(*(_worker() for _ in range(worker_count)))
    return PrewarmStats(
        rendered=sum(result.rendered for result in worker_results),
        failed=sum(result.failed for result in worker_results),
        skipped_existing=sum(result.skipped_existing for result in worker_results),
    )


async def _already_published(
    *,
    r2_client: R2Client | None,
    lru_cache: TilePngCache | None,
    file_key: str,
    z: int,
    x: int,
    y: int,
    fmt: TileFormat,
) -> bool:
    """Return True when the tile is already at the publication target.

    R2 path takes precedence — if R2 is enabled, we check it
    regardless of whether an LRU is also present. (The LRU is just a
    secondary cache anyway; the R2 object is the source of truth for
    the frontend.)
    """
    if r2_client is not None:
        return await r2_client.object_exists(file_key=file_key, z=z, x=x, y=y, fmt=fmt)
    if lru_cache is not None:
        return lru_cache.get(CacheKey(file_key=file_key, z=z, x=x, y=y, format=fmt)) is not None
    return False


async def _publish_tile(
    *,
    r2_client: R2Client | None,
    lru_cache: TilePngCache | None,
    file_key: str,
    z: int,
    x: int,
    y: int,
    fmt: TileFormat,
    body: bytes,
) -> None:
    """Send a rendered tile to its publication target(s).

    When R2 is enabled this is a single upload. When it isn't, the
    tile populates the in-process LRU so the on-demand route still
    benefits — the local-dev compromise.
    """
    if r2_client is not None:
        await r2_client.put_tile(file_key=file_key, z=z, x=x, y=y, fmt=fmt, body=body)
        return
    if lru_cache is not None:
        lru_cache.put(CacheKey(file_key=file_key, z=z, x=x, y=y, format=fmt), body)


class _LatestGridMailbox:
    """Single-slot, conflating mailbox that keeps only the newest grid.

    Rendering one grid's full CONUS pyramid (~128 tiles by default) takes
    material time on a shared Railway box. If grids arrive during that work,
    the core-NATS client buffers them FIFO, so a naive ``async for`` can
    march through stale history instead of catching up to "now" — which left
    ``tiles.aeroza.app`` 404ing the *latest* grid, the only one the map
    ever requests.

    This mailbox closes that gap: :meth:`put` retains the greatest parsed
    valid time (falling back to arrival order for local/unparseable keys),
    and :meth:`get` returns the freshest grid plus the number of stale grids
    it superseded. The
    render loop therefore always works on "now" and can fall at most
    one render cycle behind, no matter how far the FIFO buffer piled up
    while it was busy.
    """

    __slots__ = ("_closed", "_latest", "_newest_valid_at", "_ready", "_superseded")

    def __init__(self, *, newest_valid_at: datetime | None = None) -> None:
        self._latest: MrmsGridLocator | None = None
        self._newest_valid_at = newest_valid_at
        self._superseded = 0
        self._ready = asyncio.Event()
        self._closed = False

    def put(self, locator: MrmsGridLocator) -> None:
        """Store the newest pending grid by parsed MRMS valid time.

        Broker delivery is not guaranteed to be chronological during a
        reconnect/backlog drain. When both keys parse, an older late arrival
        is counted as superseded but cannot displace the newer pending grid.
        Unparseable test/local keys retain last-arrival-wins behaviour until
        a parseable high-water mark exists.
        """
        if self._closed:
            return
        candidate = parse_mrms_key(locator.file_key)
        if self._newest_valid_at is not None and (
            candidate is None or candidate.valid_at < self._newest_valid_at
        ):
            # Keep the high-water mark even after its item has been taken from
            # the slot; reconnect backlogs must not make the worker render old
            # history one event at a time.
            self._superseded += 1
            return
        if candidate is not None and (
            self._newest_valid_at is None or candidate.valid_at > self._newest_valid_at
        ):
            self._newest_valid_at = candidate.valid_at
        if self._latest is not None:
            self._superseded += 1
        self._latest = locator
        self._ready.set()

    def close(self) -> None:
        """Signal the producer has ended. A pending grid is still
        delivered by the next :meth:`get`; subsequent gets return
        ``None`` so the consumer loop can exit."""
        self._closed = True
        self._ready.set()

    async def get(self) -> tuple[MrmsGridLocator, int] | None:
        """Wait for and return ``(newest_grid, superseded_count)``.

        Returns ``None`` once the producer has closed and the slot is
        empty. The slot read + reset below runs without an ``await``,
        so a concurrent :meth:`put` cannot interleave and be lost.
        """
        await self._ready.wait()
        if self._latest is None:
            return None  # closed with an empty slot
        locator = self._latest
        superseded = self._superseded
        self._latest = None
        self._superseded = 0
        if not self._closed:
            self._ready.clear()
        return locator, superseded


def _pointer_target_for(locator: MrmsGridLocator) -> _PointerTarget | None:
    parsed = parse_mrms_key(locator.file_key)
    if parsed is None:
        return None
    return _PointerTarget(
        file_key=locator.file_key,
        valid_at=parsed.valid_at,
        product=parsed.product,
        level=parsed.level,
    )


async def _load_latest_pointer_state(
    r2_client: R2Client,
) -> tuple[_PointerTarget | None, list[str]]:
    """Seed monotonic pointer state from R2 when the client supports reads."""
    getter = getattr(r2_client, "get_latest_pointer", None)
    if not callable(getter):
        # Test doubles and older alternative clients may only implement writes.
        return None, []
    try:
        payload = await getter()
    except Exception as exc:
        log.warning("tiles.prewarm.pointer.read_failed", error=str(exc))
        raise
    if payload is None:
        return None, []
    if not isinstance(payload, Mapping):
        raise ValueError("latest pointer payload is not an object")

    file_key = payload.get("fileKey")
    if not isinstance(file_key, str) or not file_key:
        raise ValueError("latest pointer payload is missing fileKey")
    parsed = parse_mrms_key(file_key)
    if parsed is None:
        raise ValueError("latest pointer payload has an unparseable fileKey")

    target = _PointerTarget(
        file_key=file_key,
        valid_at=parsed.valid_at,
        product=parsed.product,
        level=parsed.level,
    )
    raw_completed = payload.get("completedFileKeys", ())
    if not isinstance(raw_completed, (list, tuple)) or not all(
        isinstance(key, str) and key for key in raw_completed
    ):
        raise ValueError("latest pointer completedFileKeys must be a string array")
    completed = list(dict.fromkeys(raw_completed))
    if target.file_key not in completed:
        completed.append(target.file_key)
    return target, completed[-MAX_COMPLETED_POINTER_KEYS:]


async def _publish_latest_pointer(
    r2_client: R2Client,
    target: _PointerTarget,
    completed_file_keys: Iterable[str],
) -> bool:
    """Publish the monotonic high-water mark and exact completion manifest.

    Best-effort: the pyramid is already in R2, so a parse miss or a failed
    pointer write only delays the frontend advancing by one grid — never a
    reason to tear down the consumer. The frontend reads this pointer to pin
    the live radar, so it never requests a grid whose tiles aren't uploaded
    yet (the ~render-cycle 404 window after a fresher grid materialises).
    """
    try:
        await r2_client.put_latest_pointer(
            file_key=target.file_key,
            valid_at=target.valid_at.isoformat(),
            product=target.product,
            level=target.level,
            completed_file_keys=completed_file_keys,
        )
    except Exception as exc:
        log.warning(
            "tiles.prewarm.pointer.failed",
            file_key=target.file_key,
            error=str(exc),
        )
        return False
    log.info(
        "tiles.prewarm.pointer.updated",
        file_key=target.file_key,
        valid_at=target.valid_at.isoformat(),
    )
    return True


async def run_prewarm_consumer(
    *,
    subscriber: MrmsGridSubscriber,
    r2_client: R2Client | None = None,
    lru_cache: TilePngCache | None = None,
    zooms: Iterable[int] = DEFAULT_PREWARM_ZOOMS,
    formats: Iterable[TileFormat] = DEFAULT_PREWARM_FORMATS,
    catalog_loader: CatalogLoader | None = None,
    reconcile_interval_s: float = DEFAULT_CATALOG_RECONCILE_INTERVAL_SECONDS,
) -> None:
    """Long-lived consumer: drain ``aeroza.mrms.grids.new`` and prewarm.

    Runs forever until cancelled. Grids are funnelled through a
    :class:`_LatestGridMailbox`, so while one grid's pyramid is
    rendering any grids that arrive behind it are **coalesced to the
    newest** — the loop always picks up "now" instead of grinding
    through a stale FIFO backlog it can never clear (the bug that left
    the CDN 404ing the latest grid). Per-event errors are logged and
    swallowed so a single bad grid doesn't tear down the subscription.
    When ``catalog_loader`` is supplied, a periodic durable-catalog scan also
    offers the latest locator to the same mailbox. This repairs missed Core
    NATS events and retries incomplete prewarms without creating a second
    rendering pipeline. Cancellation propagates cleanly.

    The caller decides the publication target (R2 / LRU / both) by
    passing the appropriate clients; this function is purely event-
    loop machinery.
    """
    zooms = tuple(zooms)
    formats = tuple(formats)
    expected_tiles = sum(len(conus_tile_coords(zoom)) for zoom in zooms) * len(formats)

    log.info(
        "tiles.prewarm.consumer.start",
        zooms=zooms,
        formats=formats,
        target="r2" if r2_client is not None else ("lru" if lru_cache is not None else "noop"),
    )

    latest_target: _PointerTarget | None = None
    completed_file_keys: list[str] = []
    pointer_dirty = False
    if r2_client is not None:
        latest_target, completed_file_keys = await _load_latest_pointer_state(r2_client)

    mailbox = _LatestGridMailbox(
        newest_valid_at=latest_target.valid_at if latest_target is not None else None
    )

    async def _ingest() -> None:
        # Drain the subscription as fast as grids arrive, conflating
        # them into the single-slot mailbox. This loop never renders,
        # so it keeps pace with the broker no matter how slow the
        # render side is.
        try:
            async for locator in subscriber.subscribe_new_grids():
                mailbox.put(locator)
        finally:
            mailbox.close()

    async def _reconcile_catalog() -> None:
        assert catalog_loader is not None
        interval = max(float(reconcile_interval_s), 0.01)
        while True:
            try:
                locators = tuple(await catalog_loader())
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                # NATS remains the fast path while a transient database error
                # clears. The next interval retries the durable backstop.
                log.warning(
                    "tiles.prewarm.catalog_reconcile_failed",
                    error=str(exc),
                )
            else:
                completed = set(completed_file_keys)
                for locator in locators:
                    retries_dirty_pointer = (
                        pointer_dirty
                        and latest_target is not None
                        and locator.file_key == latest_target.file_key
                    )
                    if locator.file_key not in completed or retries_dirty_pointer:
                        mailbox.put(locator)
            await asyncio.sleep(interval)

    ingest_task = asyncio.create_task(_ingest(), name="tiles.prewarm.ingest")
    reconcile_task = (
        asyncio.create_task(
            _reconcile_catalog(),
            name="tiles.prewarm.catalog_reconcile",
        )
        if catalog_loader is not None
        else None
    )
    try:
        while True:
            item = await mailbox.get()
            if item is None:
                break  # producer closed (NATS dropped) and the slot drained
            locator, superseded = item
            retries_dirty_pointer = (
                pointer_dirty
                and latest_target is not None
                and locator.file_key == latest_target.file_key
            )
            if locator.file_key in completed_file_keys and not retries_dirty_pointer:
                log.debug(
                    "tiles.prewarm.consumer.already_completed",
                    file_key=locator.file_key,
                )
                continue
            try:
                stats = await prewarm_tiles_for_grid(
                    locator,
                    r2_client=r2_client,
                    lru_cache=lru_cache,
                    zooms=zooms,
                    formats=formats,
                )
            except Exception as exc:
                log.exception(
                    "tiles.prewarm.consumer.event_failed",
                    file_key=locator.file_key,
                    error=str(exc),
                )
                continue
            log.info(
                "tiles.prewarm.consumer.event_done",
                file_key=locator.file_key,
                rendered=stats.rendered,
                failed=stats.failed,
                skipped_existing=stats.skipped_existing,
                coalesced_stale=superseded,
            )
            # Advance the frontend's live pin only when every expected tile
            # is actually in R2 (rendered now or already present). Any failed
            # or incomplete pyramid leaves the pointer on the last good grid.
            completed_tiles = stats.rendered + stats.skipped_existing
            if (
                r2_client is not None
                and expected_tiles > 0
                and stats.failed == 0
                and completed_tiles == expected_tiles
            ):
                completed_target = _pointer_target_for(locator)
                if completed_target is None:
                    log.warning(
                        "tiles.prewarm.pointer.unparseable_key",
                        file_key=locator.file_key,
                    )
                    continue
                if completed_target.file_key not in completed_file_keys:
                    completed_file_keys.append(completed_target.file_key)
                    completed_file_keys = completed_file_keys[-MAX_COMPLETED_POINTER_KEYS:]
                if latest_target is None or completed_target.valid_at > latest_target.valid_at:
                    latest_target = completed_target
                if latest_target.file_key not in completed_file_keys:
                    completed_file_keys.append(latest_target.file_key)
                    completed_file_keys = completed_file_keys[-MAX_COMPLETED_POINTER_KEYS:]
                pointer_dirty = not await _publish_latest_pointer(
                    r2_client, latest_target, completed_file_keys
                )
    except asyncio.CancelledError:
        log.info("tiles.prewarm.consumer.cancelled")
        raise
    finally:
        tasks = [ingest_task]
        if reconcile_task is not None:
            tasks.append(reconcile_task)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        log.info("tiles.prewarm.consumer.stop")


__all__ = [
    "CONUS_BBOX",
    "DEFAULT_PREWARM_FORMATS",
    "DEFAULT_PREWARM_ZOOMS",
    "PrewarmStats",
    "conus_tile_coords",
    "prewarm_tiles_for_grid",
    "run_prewarm_consumer",
]
