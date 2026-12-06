"""Data contracts for metrology calibration drift alerts and rollback manifests."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class CalibrationAlert:
    """Metrology drift or check-standard failure alert for a laboratory rig."""

    alert_id: str
    rig_id: str
    shard_id: str
    drift_sigma: float
    check_standard_passed: bool
    drift_since: int
    downtime_end: int
    reason: str


@dataclass(frozen=True)
class RevokedBookingEntry:
    """Single booking invalidated by calibration drift within [drift_since, downtime_end)."""

    booking_id: str
    rig_id: str
    assay_code: str
    start_min: int
    end_min: int
    revoked_minutes: int
    previous_status: str


@dataclass(frozen=True)
class RollbackManifest:
    """Auditable calibration-drift rollback manifest and generation transition record."""

    manifest_id: str
    alert_id: str
    rig_id: str
    shard_id: str
    triggered: bool
    from_gen_id: str
    to_gen_id: str
    quarantined_window: tuple[int, int]
    quarantined_free_minutes: int
    revoked_bookings: tuple[RevokedBookingEntry, ...]
    manifest_sha256: str
    diagnostics: tuple[str, ...] = field(default_factory=tuple)
