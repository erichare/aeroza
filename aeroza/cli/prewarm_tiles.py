"""``aeroza-prewarm-tiles`` worker.

Long-lived worker that subscribes to ``aeroza.mrms.grids.new`` and
periodically reconciles the durable materialised-grid catalog. It renders
the CONUS tile pyramid (z=0..6) for the freshest pending grid, uploading
every tile to Cloudflare R2 so the static
``tiles.aeroza.app`` origin serves them sub-100ms at 100% hit rate.

Without this process and valid R2 credentials, the production static origin
has no complete pyramids or safe latest pointer. The result is the 404 storm
this CLI exists to close out.

Same shape as ``aeroza-nowcast-mrms`` — long-lived NATS consumer
process with SIGTERM/SIGINT handling. Falls back gracefully when R2
isn't configured (warns and exits 0 in prod, or populates the
in-process LRU in dev) so the worker never crash-loops a deploy that
hasn't been given R2 creds yet.
"""

from __future__ import annotations

import argparse
import asyncio
import signal
import sys
from collections.abc import Iterable
from contextlib import suppress
from typing import Final

import structlog

from aeroza.config import Settings, get_settings
from aeroza.ingest.mrms_zarr import MrmsGridLocator
from aeroza.query.mrms_grids import find_latest_mrms_grid
from aeroza.shared.db import Database, create_engine_and_session
from aeroza.stream.nats import NatsMrmsGridSubscriber, nats_connection
from aeroza.stream.subscriber import MrmsGridSubscriber
from aeroza.tiles.cache import TilePngCache
from aeroza.tiles.prewarm import (
    DEFAULT_CATALOG_RECONCILE_INTERVAL_SECONDS,
    DEFAULT_PREWARM_FORMATS,
    DEFAULT_PREWARM_ZOOMS,
    CatalogLoader,
    run_prewarm_consumer,
)
from aeroza.tiles.r2 import R2Client, build_r2_client
from aeroza.tiles.raster import TileFormat

log = structlog.get_logger(__name__)

_VALID_FORMATS: Final[frozenset[str]] = frozenset({"webp", "png"})
DEFAULT_PRODUCT: Final[str] = "MergedReflectivityComposite"
DEFAULT_LEVEL: Final[str] = "00.50"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="aeroza-prewarm-tiles",
        description=(
            "Subscribe to materialised-grid events and pre-render the "
            "CONUS tile pyramid (z=0..6) into Cloudflare R2. Steady-state "
            "this is what makes 'tiles.aeroza.app/{fileKey}/{z}/{x}/{y}.webp' "
            "a 100% R2 hit instead of falling back to the on-demand "
            "FastAPI tile route."
        ),
    )
    parser.add_argument(
        "--zooms",
        type=int,
        nargs="+",
        default=list(DEFAULT_PREWARM_ZOOMS),
        help=(
            "Zoom levels to prewarm "
            f"(default: {' '.join(map(str, DEFAULT_PREWARM_ZOOMS))}). "
            "z>=7 is overzoomed from z6 by the map client — its native tile "
            "count is too high to prewarm reliably within the grid cadence "
            "under the deployment's bounded worker budget."
        ),
    )
    parser.add_argument(
        "--reconcile-interval",
        type=float,
        default=DEFAULT_CATALOG_RECONCILE_INTERVAL_SECONDS,
        help=(
            "Seconds between durable latest-grid catalog checks "
            f"(default: {DEFAULT_CATALOG_RECONCILE_INTERVAL_SECONDS:g})."
        ),
    )
    parser.add_argument(
        "--formats",
        nargs="+",
        choices=sorted(_VALID_FORMATS),
        default=list(DEFAULT_PREWARM_FORMATS),
        help=(
            "Tile formats to upload "
            f"(default: {' '.join(DEFAULT_PREWARM_FORMATS)}). "
            "PNG is rarely requested in production; staying webp-only "
            "halves R2 storage + write-op cost."
        ),
    )
    parser.add_argument(
        "--no-r2",
        action="store_true",
        help=(
            "Disable the R2 upload path even when creds are configured. "
            "Falls back to populating an in-process LRU — useful for "
            "local smoke tests where R2 must not be touched."
        ),
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    settings = get_settings()
    log.info(
        "prewarm_tiles.start",
        zooms=args.zooms,
        formats=args.formats,
        env=settings.env,
        r2_enabled=not args.no_r2,
    )
    return asyncio.run(_run(args=args, settings=settings))


async def _run(*, args: argparse.Namespace, settings: Settings) -> int:
    r2_client: R2Client | None = None if args.no_r2 else build_r2_client(settings)
    lru_cache: TilePngCache | None = None
    db: Database | None = None
    catalog_loader: CatalogLoader | None = None

    if r2_client is None:
        # Fall back to the in-process LRU so local dev / smoke tests
        # still benefit. In production this branch is a misconfiguration —
        # warn loudly so the operator notices, but don't crash-loop the
        # process (Railway would burn deploy budget restart-loop-pulling
        # the image while the operator is still typing the R2 creds).
        if settings.env == "production":
            log.warning(
                "prewarm_tiles.r2_disabled_in_production",
                hint=(
                    "Set AEROZA_R2_ENDPOINT, AEROZA_R2_BUCKET, "
                    "AEROZA_R2_ACCESS_KEY_ID, AEROZA_R2_SECRET_ACCESS_KEY "
                    "so prewarm can populate the CDN-backed tile origin. "
                    "Without these, the static tiles.aeroza.app origin and "
                    "latest.json pointer cannot be populated."
                ),
            )
            print(
                "\n[prewarm-tiles] R2 not configured in production — "
                "tiles.aeroza.app will keep returning 404 until creds are "
                "set. See docs/DEPLOY-RAILWAY.md for the env var list.\n",
                file=sys.stderr,
            )
        lru_cache = TilePngCache()

    if r2_client is not None:
        # Core NATS gives low-latency fan-out but no durable replay. A
        # single-connection catalog probe repairs missed latest-grid events.
        db = create_engine_and_session(
            settings.database_url,
            pool_size=1,
            max_overflow=0,
        )

        async def load_latest_catalog_grid() -> tuple[MrmsGridLocator, ...]:
            assert db is not None
            return await _load_latest_catalog_grid(db)

        catalog_loader = load_latest_catalog_grid

    try:
        async with nats_connection(settings.nats_url) as nats_client:
            subscriber = NatsMrmsGridSubscriber(nats_client)
            await _drive(
                subscriber=subscriber,
                r2_client=r2_client,
                lru_cache=lru_cache,
                zooms=tuple(args.zooms),
                formats=tuple(args.formats),
                catalog_loader=catalog_loader,
                reconcile_interval_s=args.reconcile_interval,
            )
    finally:
        if db is not None:
            await db.dispose()
    return 0


async def _load_latest_catalog_grid(db: Database) -> tuple[MrmsGridLocator, ...]:
    """Return the current durable materialised grid as a prewarm locator."""
    async with db.sessionmaker() as session:
        view = await find_latest_mrms_grid(
            session,
            product=DEFAULT_PRODUCT,
            level=DEFAULT_LEVEL,
        )
    if view is None:
        return ()
    return (
        MrmsGridLocator(
            file_key=view.file_key,
            zarr_uri=view.zarr_uri,
            variable=view.variable,
            dims=view.dims,
            shape=view.shape,
            dtype=view.dtype,
            nbytes=view.nbytes,
        ),
    )


async def _drive(
    *,
    subscriber: MrmsGridSubscriber,
    r2_client: R2Client | None,
    lru_cache: TilePngCache | None,
    zooms: Iterable[int],
    formats: Iterable[TileFormat],
    catalog_loader: CatalogLoader | None = None,
    reconcile_interval_s: float = DEFAULT_CATALOG_RECONCILE_INTERVAL_SECONDS,
) -> None:
    stopper = asyncio.Event()
    _install_signal_handlers(stopper)
    consumer_task = asyncio.create_task(
        run_prewarm_consumer(
            subscriber=subscriber,
            r2_client=r2_client,
            lru_cache=lru_cache,
            zooms=zooms,
            formats=formats,
            catalog_loader=catalog_loader,
            reconcile_interval_s=reconcile_interval_s,
        ),
        name="tiles.prewarm.event_consumer",
    )
    stopper_task = asyncio.create_task(
        stopper.wait(),
        name="tiles.prewarm.shutdown_waiter",
    )
    try:
        done, _pending = await asyncio.wait(
            {consumer_task, stopper_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
        if stopper_task in done:
            return

        # Propagate failures so the process manager can restart a worker whose
        # only consumer died. A clean return is also unexpected: without the
        # subscription there is no useful service left to keep alive.
        await consumer_task
        raise RuntimeError("tile prewarm consumer stopped unexpectedly")
    finally:
        for task in (consumer_task, stopper_task):
            if not task.done():
                task.cancel()
        await asyncio.gather(consumer_task, stopper_task, return_exceptions=True)


def _install_signal_handlers(stopper: asyncio.Event) -> None:
    """SIGTERM / SIGINT → set the stopper event."""
    asyncio_loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        with suppress(NotImplementedError):
            asyncio_loop.add_signal_handler(sig, stopper.set)


if __name__ == "__main__":  # pragma: no cover - module-as-script entry
    raise SystemExit(main())
