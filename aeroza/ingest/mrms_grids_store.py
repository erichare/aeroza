"""Persistence for the materialised MRMS grids catalog.

Single-row upserts on ``file_key``: re-materialising an updated source
file replaces the previous Zarr metadata in place. ``materialised_at``
is bumped on every real change via the same ``IS DISTINCT FROM`` filter
the alerts and file-catalog upserts use.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Final

import structlog
from sqlalchemy import func, literal_column, or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from aeroza.ingest.mrms import MrmsFile
from aeroza.ingest.mrms_grids_models import MrmsGridRow
from aeroza.ingest.mrms_models import MrmsFileRow
from aeroza.ingest.mrms_zarr import MrmsGridLocator, locator_to_row_dict

log = structlog.get_logger(__name__)

_MUTABLE_COLUMNS: Final[tuple[str, ...]] = (
    "zarr_uri",
    "variable",
    "dims_json",
    "shape_json",
    "dtype",
    "nbytes",
)

_SEMANTIC_COLUMNS: Final[tuple[str, ...]] = (
    "variable",
    "dims_json",
    "shape_json",
    "dtype",
    "nbytes",
)


@dataclass(frozen=True, slots=True)
class MrmsGridUpsertOutcome:
    """Whether a grid upsert inserted a row and whether it changed the catalog."""

    inserted: bool
    changed: bool
    persisted_locator: MrmsGridLocator | None = None


async def upsert_mrms_grid(session: AsyncSession, locator: MrmsGridLocator) -> bool:
    """Upsert the row for ``locator``. Returns ``True`` if it was a fresh insert.

    The session is **not** committed; the caller owns the transaction.
    No-op upserts (locator identical to the existing row) are filtered
    out by the ``WHERE`` clause and don't bump ``materialised_at``.
    """
    outcome = await upsert_mrms_grid_with_outcome(session, locator)
    return outcome.inserted


async def upsert_mrms_grid_with_outcome(
    session: AsyncSession,
    locator: MrmsGridLocator,
) -> MrmsGridUpsertOutcome:
    """Upsert ``locator`` and distinguish real updates from filtered no-ops.

    ``upsert_mrms_grid`` retains its historical insert-only boolean contract.
    Materialisation needs the extra ``changed`` bit so a racing second worker
    does not publish a duplicate event after an identical upsert is filtered.
    """
    row = locator_to_row_dict(locator)
    insert_stmt = pg_insert(MrmsGridRow).values(row)
    update_set: dict[str, Any] = {col: insert_stmt.excluded[col] for col in _MUTABLE_COLUMNS}
    update_set["materialised_at"] = func.now()

    upsert_stmt: Any = insert_stmt.on_conflict_do_update(
        index_elements=[MrmsGridRow.file_key],
        set_=update_set,
        where=_changed_predicate(insert_stmt),
    ).returning(
        MrmsGridRow.file_key,
        literal_column("(xmax = 0)").label("inserted"),
    )

    result = await session.execute(upsert_stmt)
    affected = result.first()
    if affected is None:
        # Existing row was unchanged — WHERE filtered the update.
        existing = await session.get(MrmsGridRow, locator.file_key)
        persisted = _row_to_locator(existing) if existing is not None else None
        log.debug("mrms.grids.upsert.noop", file_key=locator.file_key)
        return MrmsGridUpsertOutcome(
            inserted=False,
            changed=False,
            persisted_locator=persisted,
        )
    inserted = bool(affected.inserted)
    log.info(
        "mrms.grids.upsert",
        file_key=locator.file_key,
        inserted=inserted,
        zarr_uri=locator.zarr_uri,
    )
    return MrmsGridUpsertOutcome(inserted=inserted, changed=True)


def _changed_predicate(stmt: Any) -> Any:
    excluded = stmt.excluded
    table = MrmsGridRow.__table__
    # A unique Zarr URI is a publication candidate, not semantic identity.
    # MRMS file keys are immutable object identities, so an identical decode
    # must remain a no-op even though it was staged at a fresh versioned path.
    return or_(*(table.c[col].is_distinct_from(excluded[col]) for col in _SEMANTIC_COLUMNS))


async def find_unmaterialised_files(
    session: AsyncSession,
    *,
    product: str,
    level: str,
    limit: int = 16,
) -> tuple[MrmsFile, ...]:
    """Return MRMS catalog rows that have no matching grid.

    Ordered by ``valid_at`` descending so the most-recent files
    materialise first — matches the user-visible "what's the latest grid?"
    expectation when the worker is catching up after downtime.

    MRMS keys encode their timestamp and are treated as immutable source
    identities. Same-key object replacement is intentionally unsupported until
    the static tile namespace also carries a source version; otherwise a new
    Zarr could incorrectly reuse year-immutable CDN URLs from the old bytes.
    """
    stmt = (
        select(MrmsFileRow)
        .outerjoin(MrmsGridRow, MrmsGridRow.file_key == MrmsFileRow.key)
        .where(
            MrmsFileRow.product == product,
            MrmsFileRow.level == level,
            MrmsGridRow.file_key.is_(None),
        )
        .order_by(MrmsFileRow.valid_at.desc())
        .limit(limit)
    )
    rows = (await session.execute(stmt)).scalars().all()
    return tuple(_row_to_file(row) for row in rows)


def _row_to_file(row: MrmsFileRow) -> MrmsFile:
    return MrmsFile(
        key=row.key,
        product=row.product,
        level=row.level,
        valid_at=row.valid_at,
        size_bytes=row.size_bytes,
        etag=row.etag,
    )


def parse_dims_shape(row: MrmsGridRow) -> tuple[tuple[str, ...], tuple[int, ...]]:
    """Recover the original ``dims`` and ``shape`` tuples from a stored row.

    JSONB columns come back as Python ``list`` from SQLAlchemy + asyncpg;
    callers wanting the original tuple shape go through this helper rather
    than re-implementing the JSON parsing.
    """
    dims_raw = row.dims_json
    shape_raw = row.shape_json
    dims = json.loads(dims_raw) if isinstance(dims_raw, str) else dims_raw
    shape = json.loads(shape_raw) if isinstance(shape_raw, str) else shape_raw
    return tuple(str(d) for d in dims), tuple(int(s) for s in shape)


def _row_to_locator(row: MrmsGridRow) -> MrmsGridLocator:
    """Rehydrate the currently published locator after a filtered no-op."""
    dims, shape = parse_dims_shape(row)
    return MrmsGridLocator(
        file_key=row.file_key,
        zarr_uri=row.zarr_uri,
        variable=row.variable,
        dims=dims,
        shape=shape,
        dtype=row.dtype,
        nbytes=row.nbytes,
    )
