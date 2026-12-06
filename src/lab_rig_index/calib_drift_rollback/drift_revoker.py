"""Half-open downtime matching and deterministic booking revocation builder."""

from __future__ import annotations

from typing import Any

from lab_rig_index.calib_drift_rollback.contracts import (
    CalibrationAlert,
    RevokedBookingEntry,
)
from lab_rig_index.rig_calendar_ingest.contracts import TimeSlotInterval


def should_trigger_rollback(alert: CalibrationAlert, drift_sigma_threshold: float) -> bool:
    """Decide whether calibration alert requires rig quarantine and booking rollback."""
    return (not alert.check_standard_passed) or (abs(alert.drift_sigma) > drift_sigma_threshold)


def compute_quarantine_window(alert: CalibrationAlert, buffer_minutes: int = 30) -> TimeSlotInterval:
    """Build half-open [drift_since, downtime_end + buffer) quarantine interval."""
    start = max(0, alert.drift_since)
    end = max(start, alert.downtime_end + max(0, buffer_minutes))
    return TimeSlotInterval(start, end)


def match_affected_bookings(
    bookings: list[dict[str, Any]],
    rig_id: str,
    quarantine_iv: TimeSlotInterval,
) -> list[RevokedBookingEntry]:
    """Identify ACTIVE bookings on rig_id intersecting quarantine half-open interval."""
    affected: list[RevokedBookingEntry] = []
    for row in sorted(bookings, key=lambda r: (int(r["start_min"]), str(r["booking_id"]))):
        if str(row["rig_id"]) != rig_id or str(row["status"]) != "ACTIVE":
            continue
        b_iv = TimeSlotInterval(int(row["start_min"]), int(row["end_min"]))
        if b_iv.overlaps(quarantine_iv):
            affected.append(
                RevokedBookingEntry(
                    booking_id=str(row["booking_id"]),
                    rig_id=rig_id,
                    assay_code=str(row["assay_code"]),
                    start_min=b_iv.start,
                    end_min=b_iv.end,
                    revoked_minutes=b_iv.minutes,
                    previous_status=str(row["status"]),
                )
            )
    return affected
