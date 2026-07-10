"""Keep the one-shot backfill aligned with the live prewarm pyramid."""

from __future__ import annotations

import runpy
from pathlib import Path
from typing import Any

import pytest

from aeroza.tiles.prewarm import DEFAULT_PREWARM_ZOOMS

pytestmark = pytest.mark.unit


def test_backfill_defaults_to_exact_z0_through_z6_128_tile_pyramid() -> None:
    script_path = Path(__file__).parents[1] / "scripts" / "backfill-prewarm.py"
    script: dict[str, Any] = runpy.run_path(str(script_path))
    default_zooms = tuple(script["DEFAULT_ZOOMS"])
    parser_zooms = tuple(script["build_parser"]().parse_args([]).zooms)
    tile_count = sum(len(script["conus_tile_coords"](z)) for z in default_zooms)

    assert default_zooms == tuple(range(7))
    assert parser_zooms == default_zooms
    assert default_zooms == DEFAULT_PREWARM_ZOOMS
    assert tile_count == 128
    assert 7 not in default_zooms and 8 not in default_zooms
