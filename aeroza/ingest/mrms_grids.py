"""End-to-end materialisation: an MRMS catalog row → Zarr on disk.

Composes the four primitives that already exist in their own modules:

    download_grib2_payload   (S3 + gzip)
    decode_grib2_to_dataarray (cfgrib via xarray)
    write_dataarray_to_zarr   (xarray.to_zarr)
    upsert_mrms_grid          (Postgres catalog)

into a single async orchestrator that turns one :class:`MrmsFile` into a
durable :class:`MrmsGridLocator`. The synchronous, CPU-bound steps
(download + decode + Zarr write) all run on a worker thread via
``asyncio.to_thread`` so the event loop stays responsive — multiple
materialisations can overlap on the I/O wait of S3 or Postgres.
"""

from __future__ import annotations

import asyncio
from dataclasses import replace
from pathlib import Path
from typing import Any

import structlog
from sqlalchemy import select

from aeroza.ingest.mrms import MRMS_BUCKET, MrmsFile
from aeroza.ingest.mrms_decode import (
    decode_grib2_to_dataarray,
    download_grib2_payload,
)
from aeroza.ingest.mrms_grids_models import MrmsGridRow
from aeroza.ingest.mrms_grids_store import upsert_mrms_grid_with_outcome
from aeroza.ingest.mrms_zarr import (
    MrmsGridLocator,
    remove_zarr_store,
    write_dataarray_to_zarr,
)
from aeroza.shared.db import Database

log = structlog.get_logger(__name__)


async def materialise_mrms_file(
    *,
    db: Database,
    s3_client: Any,
    file: MrmsFile,
    target_root: str | Path,
    bucket: str = MRMS_BUCKET,
    variable_filter: str | None = None,
) -> MrmsGridLocator:
    """Decode ``file`` from S3 to Zarr and record the locator in Postgres.

    Returns the published :class:`MrmsGridLocator` after the transaction
    commits. Each decode writes an immutable candidate URI. A real source or
    metadata change advances the catalog to that URI; a duplicate candidate is
    discarded and the existing locator is returned with ``catalog_changed``
    false. Database failures also discard the unpublished candidate.
    """
    log.info(
        "mrms.materialise.start",
        key=file.key,
        product=file.product,
        target_root=str(target_root),
    )

    writer_task = asyncio.create_task(
        asyncio.to_thread(
            _download_decode_and_write,
            s3_client=s3_client,
            bucket=bucket,
            file=file,
            target_root=target_root,
            variable_filter=variable_filter,
        ),
        name=f"mrms.materialise.write:{file.key}",
    )
    try:
        # Shield the worker task so cancelling this coroutine does not discard
        # its eventual locator while the underlying thread keeps writing.
        candidate = await asyncio.shield(writer_task)
    except asyncio.CancelledError:
        # ``to_thread`` cannot stop a running function. Wait for its immutable
        # candidate to finish, remove it before it can become an undiscoverable
        # orphan, then preserve the caller's cancellation.
        candidate = await writer_task
        await asyncio.to_thread(remove_zarr_store, candidate.zarr_uri)
        raise

    upsert_completed = False
    commit_succeeded = False
    try:
        async with db.sessionmaker() as session:
            upsert = await upsert_mrms_grid_with_outcome(session, candidate)
            upsert_completed = True
            await session.commit()
            commit_succeeded = True
    except BaseException:
        if not commit_succeeded:
            # Before the upsert returns, context-manager rollback makes the
            # candidate definitely unpublished. A commit exception is
            # ambiguous (the server may have committed before the connection
            # failed), so resolve the current row before deleting anything.
            publication_state = (
                await _candidate_publication_state(db=db, candidate=candidate)
                if upsert_completed
                else False
            )
            if publication_state is False:
                await asyncio.to_thread(remove_zarr_store, candidate.zarr_uri)
            elif publication_state is None:
                # A recoverable orphan is safer than a committed catalog row
                # pointing at a deleted Zarr. Retention removes its family.
                log.warning(
                    "mrms.materialise.commit_state_unknown",
                    key=file.key,
                    zarr_uri=candidate.zarr_uri,
                )
        raise

    if upsert.changed:
        locator = replace(candidate, catalog_changed=True)
    else:
        # A concurrent worker (or stale event scan) already committed the same
        # source/metadata. The unique candidate must not leak, and callers get
        # the still-readable catalog locator rather than a deleted URI.
        await asyncio.to_thread(remove_zarr_store, candidate.zarr_uri)
        if upsert.persisted_locator is None:  # defensive: conflict implies a row
            raise RuntimeError(f"no persisted locator after no-op upsert: {file.key}")
        locator = replace(upsert.persisted_locator, catalog_changed=False)

    log.info(
        "mrms.materialise.done",
        key=file.key,
        zarr_uri=locator.zarr_uri,
        variable=locator.variable,
        inserted=upsert.inserted,
        catalog_changed=upsert.changed,
    )
    return locator


async def _candidate_publication_state(
    *,
    db: Database,
    candidate: MrmsGridLocator,
) -> bool | None:
    """Return whether the catalog currently points at ``candidate``.

    ``None`` means the commit outcome could not be resolved. Callers retain the
    candidate in that case because filesystem leakage is safer than deleting a
    store that Postgres may already have published.
    """
    try:
        async with db.sessionmaker() as session:
            stmt = select(MrmsGridRow.zarr_uri).where(MrmsGridRow.file_key == candidate.file_key)
            published_uri = (await session.execute(stmt)).scalar_one_or_none()
    except BaseException as exc:
        log.warning(
            "mrms.materialise.commit_state_check_failed",
            key=candidate.file_key,
            error=str(exc),
        )
        return None
    return published_uri == candidate.zarr_uri


def _download_decode_and_write(
    *,
    s3_client: Any,
    bucket: str,
    file: MrmsFile,
    target_root: str | Path,
    variable_filter: str | None,
) -> MrmsGridLocator:
    """Synchronous core of the materialiser. Runs on a worker thread.

    Lifted out of :func:`materialise_mrms_file` so a single
    ``asyncio.to_thread`` call covers the whole CPU+I/O sequence; if any
    step raises, the orchestrator's ``async`` frame sees the exception
    directly and the DB upsert is skipped.
    """
    payload = download_grib2_payload(s3_client, bucket=bucket, key=file.key)
    da = decode_grib2_to_dataarray(payload, variable_filter=variable_filter)
    return write_dataarray_to_zarr(
        da,
        target_root=target_root,
        file_key=file.key,
    )
