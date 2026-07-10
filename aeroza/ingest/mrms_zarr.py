"""Zarr materialisation for MRMS grids.

This slice covers **storage** only — given an :class:`xarray.DataArray`,
write it to an immutable, versioned Zarr store under a logical path
derived from the source S3 key. The next slice plugs in :mod:`cfgrib`
to produce that DataArray from a real MRMS GRIB2 payload.

Path layout
-----------
We mirror the source S3 layout, swapping the trailing ``.grib2(.gz)``
suffix for ``.zarr``::

    CONUS/MergedReflectivityComposite_00.50/20260501/MRMS_..._120000.grib2.gz
    →
    <target_root>/CONUS/MergedReflectivityComposite_00.50/20260501/
        MRMS_..._120000.version-<uuid>.zarr

That preserves traceability: strip the version marker and reverse the
suffix swap to recover the source S3 key layout.
"""

from __future__ import annotations

import json
import os
import shutil
import tempfile
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import structlog

if TYPE_CHECKING:  # pragma: no cover - typing only
    import xarray as xr

log = structlog.get_logger(__name__)

_VERSION_MARKER = ".version-"
_VERSION_HEX_LENGTH = 32


@dataclass(frozen=True, slots=True)
class MrmsGridLocator:
    """Metadata describing one materialised Zarr grid.

    The locator is the wire/persistence shape; it carries everything a
    downstream consumer needs to find the grid (``zarr_uri``) and reason
    about its shape without re-opening it.
    """

    file_key: str
    zarr_uri: str
    variable: str
    dims: tuple[str, ...]
    shape: tuple[int, ...]
    dtype: str
    nbytes: int
    # Runtime-only materialisation metadata. It is intentionally excluded
    # from equality/hash and from ``locator_to_row_dict`` / NATS payloads.
    catalog_changed: bool = field(default=True, compare=False, hash=False, repr=False)


def zarr_path_for(target_root: str | Path, file_key: str) -> Path:
    """Return the Zarr path that ``file_key`` materialises to under ``target_root``.

    Strips ``.gz`` and ``.grib2`` suffixes (in that order) before appending
    ``.zarr`` so the layout mirrors the source S3 key. The trailing
    ``.zarr`` is appended to the *name* rather than swapped in via
    :meth:`Path.with_suffix`, because MRMS filenames carry product-level
    dots (``MRMS_..._00.50_…``) that Path would otherwise mistake for a
    suffix and chop off.
    """
    base = Path(target_root)
    rel = Path(file_key)
    if rel.suffix == ".gz":
        rel = rel.with_suffix("")
    if rel.suffix == ".grib2":
        rel = rel.with_suffix("")
    return base / rel.parent / (rel.name + ".zarr")


def write_dataarray_to_zarr(
    da: xr.DataArray,
    *,
    target_root: str | Path,
    file_key: str,
) -> MrmsGridLocator:
    """Write ``da`` to a Zarr store and return its :class:`MrmsGridLocator`.

    The logical path is derived from ``file_key`` via :func:`zarr_path_for`,
    then a UUID version is inserted before ``.zarr``. The array is fully
    written to a hidden sibling and only then renamed to that immutable URI,
    so readers never observe partial chunks and a previous catalog locator is
    never mutated while its replacement transaction is in flight.
    """
    logical_path = zarr_path_for(target_root, file_key)
    target_path = _versioned_zarr_path(logical_path)
    target_path.parent.mkdir(parents=True, exist_ok=True)

    variable = str(da.name) if da.name else "value"
    # ``DataArray.to_zarr`` requires a name; ensure one is set.
    da_named = da if da.name else da.rename(variable)
    staged_path = Path(
        tempfile.mkdtemp(
            prefix=f".{target_path.name}.staging-",
            dir=target_path.parent,
        )
    )
    try:
        da_named.to_zarr(str(staged_path), mode="w")
        _publish_staged_store(staged_path, target_path)
    finally:
        # Covers write failures and publication failures. After a successful
        # os.replace the staging path no longer exists, so this is a no-op.
        _remove_store(staged_path)

    locator = MrmsGridLocator(
        file_key=file_key,
        zarr_uri=str(target_path),
        variable=variable,
        dims=tuple(str(d) for d in da_named.dims),
        shape=tuple(int(s) for s in da_named.shape),
        dtype=str(da_named.dtype),
        nbytes=int(da_named.nbytes),
    )
    log.info(
        "mrms.zarr.write",
        file_key=file_key,
        zarr_uri=locator.zarr_uri,
        variable=variable,
        shape=locator.shape,
        nbytes=locator.nbytes,
    )
    return locator


def _publish_staged_store(staged_path: Path, target_path: Path) -> None:
    """Atomically publish a completed staging directory at a new immutable URI."""
    if target_path.exists() or target_path.is_symlink():
        # A UUID collision is extraordinarily unlikely, but overwriting here
        # would violate the immutable-locator contract. Fail closed instead.
        raise FileExistsError(f"refusing to replace published Zarr: {target_path}")
    os.replace(staged_path, target_path)


def _versioned_zarr_path(logical_path: Path) -> Path:
    """Return a unique immutable destination next to ``logical_path``."""
    return logical_path.with_name(
        f"{logical_path.stem}{_VERSION_MARKER}{uuid4().hex}{logical_path.suffix}"
    )


def _version_family(path: Path) -> tuple[str, str] | None:
    """Return ``(base, version)`` for an Aeroza versioned Zarr name."""
    if path.suffix != ".zarr":
        return None
    base, marker, version = path.stem.rpartition(_VERSION_MARKER)
    if (
        marker != _VERSION_MARKER
        or not base
        or len(version) != _VERSION_HEX_LENGTH
        or any(char not in "0123456789abcdef" for char in version)
    ):
        return None
    return base, version


def zarr_version_family_paths(zarr_uri: str | Path) -> tuple[Path, ...]:
    """Return every existing immutable sibling belonging to ``zarr_uri``.

    Superseded versions intentionally survive catalog updates for in-flight
    readers. Retention calls this after deleting the source row, when removing
    the whole family is safe. Legacy/non-versioned paths remain a one-item
    family so existing stores retain their historical cleanup behavior.
    """
    path = Path(zarr_uri)
    parsed = _version_family(path)
    if parsed is None or not path.parent.is_dir():
        return (path,)
    base, _version = parsed
    siblings = [
        candidate
        for candidate in path.parent.iterdir()
        if (candidate_family := _version_family(candidate)) is not None
        and candidate_family[0] == base
    ]
    # The first replacement after deploying versioned paths leaves the old
    # deterministic ``<base>.zarr`` readable. It belongs to the same retention
    # family and is safe to remove only when the source itself expires.
    legacy_path = path.parent / f"{base}.zarr"
    if legacy_path.exists() or legacy_path.is_symlink():
        siblings.append(legacy_path)
    # Preserve the retention worker's missing-path-is-success contract when
    # the volume or the entire family has already disappeared.
    return tuple(sorted(siblings)) or (path,)


def remove_zarr_store(zarr_uri: str | Path) -> None:
    """Best-effort cleanup of one unpublished candidate version."""
    path = Path(zarr_uri)
    _remove_store(path)
    if path.exists():
        log.warning("mrms.zarr.cleanup_failed", zarr_uri=str(path))


def _remove_store(path: Path) -> None:
    """Remove a Zarr directory or unexpected file without masking its caller."""
    if path.is_dir() and not path.is_symlink():
        shutil.rmtree(path, ignore_errors=True)
    else:
        # Cleanup is best-effort; the original materialisation exception is
        # more useful than a secondary unlink failure.
        with suppress(OSError):
            path.unlink(missing_ok=True)


def locator_to_row_dict(locator: MrmsGridLocator) -> dict[str, Any]:
    """Convert a locator to the column dict used by the persistence layer.

    Lives next to the writer rather than the store so the on-disk shape
    of ``dims`` / ``shape`` (JSONB-serialised) is decided in one place.
    """
    return {
        "file_key": locator.file_key,
        "zarr_uri": locator.zarr_uri,
        "variable": locator.variable,
        "dims_json": json.dumps(list(locator.dims)),
        "shape_json": json.dumps(list(locator.shape)),
        "dtype": locator.dtype,
        "nbytes": locator.nbytes,
    }
