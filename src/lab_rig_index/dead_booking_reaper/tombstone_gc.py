"""Two-phase mark-and-sweep booking reaper with effective-window overlap checks."""

from __future__ import annotations

from collections import defaultdict
from typing import Any

from lab_rig_index.dead_booking_reaper.contracts import BookingRecord, ReapCandidate
from lab_rig_index.rig_calendar_ingest.contracts import RigCalendarRecord, TimeSlotInterval


def to_booking_record(row: dict[str, Any]) -> BookingRecord:
    """Convert raw SQLite booking row to BookingRecord dataclass."""
    return BookingRecord(
        booking_id=str(row["booking_id"]),
        rig_id=str(row["rig_id"]),
        shard_id=str(row["shard_id"]),
        assay_code=str(row["assay_code"]),
        start_min=int(row["start_min"]),
        end_min=int(row["end_min"]),
        status=str(row["status"]),
        gen_id=str(row["gen_id"]),
        ttl_minutes=int(row.get("ttl_minutes", 60)),
        elapsed_minutes=int(row.get("elapsed_minutes", 0)),
    )


def mark_reap_candidates(
    bookings: list[BookingRecord],
    tombstoned_rigs: set[str],
    default_ttl_minutes: int = 45,
) -> list[ReapCandidate]:
    """Mark EXPIRED_HOLD and REVOKED_DRIFT bookings for reclamation or tombstone quarantine."""
    candidates: list[ReapCandidate] = []
    for bk in sorted(bookings, key=lambda b: (b.start_min, b.booking_id)):
        mins = max(0, bk.end_min - bk.start_min)
        if bk.status == "REVOKED_DRIFT":
            candidates.append(
                ReapCandidate(
                    booking_id=bk.booking_id,
                    rig_id=bk.rig_id,
                    minutes=mins,
                    disposition="QUARANTINE_TOMBSTONE",
                    reason_code="CALIBRATION_DRIFT_QUARANTINE",
                )
            )
            continue

        ttl = bk.ttl_minutes if bk.ttl_minutes > 0 else default_ttl_minutes
        is_expired = bk.status == "EXPIRED_HOLD" or (bk.status == "HOLD" and bk.elapsed_minutes >= ttl)
        if is_expired:
            if bk.rig_id in tombstoned_rigs:
                candidates.append(
                    ReapCandidate(
                        booking_id=bk.booking_id,
                        rig_id=bk.rig_id,
                        minutes=mins,
                        disposition="QUARANTINE_TOMBSTONE",
                        reason_code="EXPIRED_ON_TOMBSTONED_RIG",
                    )
                )
            else:
                candidates.append(
                    ReapCandidate(
                        booking_id=bk.booking_id,
                        rig_id=bk.rig_id,
                        minutes=mins,
                        disposition="RECLAIM_TO_FREE",
                        reason_code="EXPIRED_TTL_RECLAIM",
                    )
                )
    return candidates


def verify_record_effective_fences(rig_records: dict[str, RigCalendarRecord]) -> list[str]:
    """Collect any overlapping effective window conflict strings across active rig records."""
    conflicts: list[str] = []
    for rig_id in sorted(rig_records):
        for ov in rig_records[rig_id].overlap_diagnostics:
            conflicts.append(f"{rig_id}:{ov.reason_code}:[{ov.overlap_start},{ov.overlap_end})")
    return conflicts


def group_reclaimed_intervals(
    bookings_by_id: dict[str, BookingRecord],
    candidates: list[ReapCandidate],
) -> tuple[dict[str, list[TimeSlotInterval]], dict[str, int], dict[str, int]]:
    """Group reclaimed intervals and minute totals per instrument."""
    reclaimed_ivs: dict[str, list[TimeSlotInterval]] = defaultdict(list)
    reclaimed_mins: dict[str, int] = defaultdict(int)
    quarantined_mins: dict[str, int] = defaultdict(int)

    for cand in candidates:
        bk = bookings_by_id[cand.booking_id]
        if cand.disposition == "RECLAIM_TO_FREE":
            reclaimed_ivs[bk.rig_id].append(TimeSlotInterval(bk.start_min, bk.end_min))
            reclaimed_mins[bk.rig_id] += cand.minutes
        else:
            quarantined_mins[bk.rig_id] += cand.minutes
    return reclaimed_ivs, dict(reclaimed_mins), dict(quarantined_mins)
