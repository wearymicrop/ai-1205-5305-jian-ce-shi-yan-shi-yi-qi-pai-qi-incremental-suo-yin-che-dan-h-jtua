"""Data contracts for expired-hold and calibration-tombstone booking reclamation."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class BookingRecord:
    """Normalized booking slot record."""

    booking_id: str
    rig_id: str
    shard_id: str
    assay_code: str
    start_min: int
    end_min: int
    status: str
    gen_id: str
    ttl_minutes: int
    elapsed_minutes: int


@dataclass(frozen=True)
class ReapCandidate:
    """Candidate booking selected by mark phase for reclamation or quarantine."""

    booking_id: str
    rig_id: str
    minutes: int
    disposition: str  # "RECLAIM_TO_FREE" | "QUARANTINE_TOMBSTONE"
    reason_code: str


@dataclass(frozen=True)
class ReapSummary:
    """Summary of two-phase dead booking sweep."""

    gen_id: str
    scanned_count: int
    reclaimed_bookings: tuple[str, ...]
    quarantined_bookings: tuple[str, ...]
    reclaimed_minutes_by_rig: dict[str, int]
    quarantined_minutes_by_rig: dict[str, int]
    overlap_conflicts: tuple[str, ...] = field(default_factory=tuple)
