"""Data contracts for half-open [start, end) laboratory machine-hour intervals."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class TimeSlotInterval:
    """Half-open minute interval [start, end) where duration = end - start."""

    start: int
    end: int

    @property
    def minutes(self) -> int:
        """Exact minute duration of [start, end) without double-counting endpoints."""
        return max(0, self.end - self.start)

    def overlaps(self, other: TimeSlotInterval) -> bool:
        """Return True iff [start, end) intersects other's [start, end) with positive length."""
        return max(self.start, other.start) < min(self.end, other.end)


@dataclass(frozen=True)
class EffectiveWindow:
    """Version effective interval [start, end) declared for an instrument schedule."""

    eff_id: str
    start: int
    end: int
    version: int = 1


@dataclass(frozen=True)
class WindowOverlapDiagnostic:
    """Detected overlap between two effective windows on the same instrument."""

    rig_id: str
    left_eff_id: str
    right_eff_id: str
    overlap_start: int
    overlap_end: int
    reason_code: str = "OVERLAPPING_EFFECTIVE_WINDOW"


@dataclass(frozen=True)
class RigCalendarRecord:
    """Normalized schedule record for one laboratory instrument."""

    rig_id: str
    shard_id: str
    certs: tuple[str, ...]
    free_intervals: tuple[TimeSlotInterval, ...]
    effective_windows: tuple[EffectiveWindow, ...]
    total_free_minutes: int
    pass_log_odds: float
    exposure_rank: int
    overlap_diagnostics: tuple[WindowOverlapDiagnostic, ...] = field(default_factory=tuple)
    rejected_intervals: tuple[tuple[int, int, str], ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class IngestBatchResult:
    """Aggregated outcome of ingesting an incremental rig calendar batch."""

    records: dict[str, RigCalendarRecord]
    total_free_minutes: int
    rejected_count: int
    overlap_conflict_count: int
    diagnostics: tuple[str, ...]
