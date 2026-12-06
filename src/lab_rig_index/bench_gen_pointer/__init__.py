"""Optimistic-locked schedule generation pointer manager."""

from lab_rig_index.bench_gen_pointer.contracts import (
    GenerationRecord,
    GenerationSwitchResult,
    PointerParityStatus,
    StaleGenerationError,
)
from lab_rig_index.bench_gen_pointer.service import BenchGenPointerService

__all__ = [
    "BenchGenPointerService",
    "GenerationRecord",
    "GenerationSwitchResult",
    "PointerParityStatus",
    "StaleGenerationError",
]
