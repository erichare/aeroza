"""Deployment contracts that protect the shared Railway container."""

from __future__ import annotations

from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_docker_runtime_caps_native_numeric_threads() -> None:
    """Each Python worker must not create a host-sized native thread pool."""
    dockerfile = (REPO_ROOT / "Dockerfile").read_text()

    for variable in (
        "OMP_NUM_THREADS",
        "OPENBLAS_NUM_THREADS",
        "MKL_NUM_THREADS",
        "NUMEXPR_NUM_THREADS",
        "VECLIB_MAXIMUM_THREADS",
        "BLIS_NUM_THREADS",
    ):
        assert f"{variable}=1" in dockerfile
