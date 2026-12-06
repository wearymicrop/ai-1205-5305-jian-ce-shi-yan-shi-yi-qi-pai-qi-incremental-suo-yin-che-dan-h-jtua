"""Persistence + ledger reconciliation contracts for coordinated batch scheduling."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from lab_rig_index.assay_slot_planner.batch import BatchPlanResult
from lab_rig_index.lab_snapshot_audit.contracts import ConservationReport
from lab_rig_index.rig_calendar_ingest.contracts import RigCalendarRecord


@dataclass(frozen=True)
class BatchRigReconciliation:
    """Per-instrument minute ledger for one committed batch."""

    rig_id: str
    free_before_minutes: int
    batch_booked_minutes: int
    free_after_minutes: int
    expected_free_after_minutes: int
    ledger_active_booked_minutes: int
    persisted_batch_minutes: int
    balanced: bool


@dataclass(frozen=True)
class BatchReconciliation:
    """Exact batch machine-hour reconciliation between plan, WAL bookings, and records."""

    batch_id: str
    reconciled: bool
    requested_count: int
    accepted_count: int
    rejected_count: int
    booked_minutes_total: int
    free_before_total: int
    free_after_total: int
    per_rig: tuple[BatchRigReconciliation, ...]
    overlap_violations: tuple[str, ...] = field(default_factory=tuple)
    conservation_conserved: bool | None = None
    pointer_parity_ok: bool | None = None
    diagnostics: tuple[str, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class BatchScheduleReceipt:
    """Result of a persisted batch schedule: allocation plan plus ledger/audit outcome."""

    batch_id: str
    gen_id: str
    persisted: bool
    plan: BatchPlanResult
    booking_ids: tuple[str, ...]
    bookings: tuple[dict[str, Any], ...]
    updated_records: dict[str, RigCalendarRecord]
    reconciliation: BatchReconciliation | None = None
    conservation: ConservationReport | None = None

    def to_json_dict(self) -> dict[str, Any]:
        """JSON-safe projection (internal records are exposed as minute summaries)."""
        plan_dict = self.plan.to_dict()
        recon = self.reconciliation
        recon_dict = None
        if recon is not None:
            recon_dict = {
                "batch_id": recon.batch_id,
                "reconciled": recon.reconciled,
                "requested_count": recon.requested_count,
                "accepted_count": recon.accepted_count,
                "rejected_count": recon.rejected_count,
                "booked_minutes_total": recon.booked_minutes_total,
                "free_before_total": recon.free_before_total,
                "free_after_total": recon.free_after_total,
                "per_rig": [r.__dict__ for r in recon.per_rig],
                "overlap_violations": list(recon.overlap_violations),
                "conservation_conserved": recon.conservation_conserved,
                "pointer_parity_ok": recon.pointer_parity_ok,
                "diagnostics": list(recon.diagnostics),
            }
        conservation_dict = None
        if self.conservation is not None:
            conservation_dict = {
                "audit_id": self.conservation.audit_id,
                "gen_id": self.conservation.gen_id,
                "conserved": self.conservation.conserved,
                "pointer_parity_ok": self.conservation.pointer_parity_ok,
                "total_initial_minutes": self.conservation.total_initial_minutes,
                "total_accounted_minutes": self.conservation.total_accounted_minutes,
                "diagnostics": list(self.conservation.diagnostics),
                "rig_balances": [b.__dict__ for b in self.conservation.rig_balances],
                "report_sha256": self.conservation.report_sha256,
            }
        return {
            **plan_dict,
            "gen_id": self.gen_id,
            "persisted": self.persisted,
            "booking_ids": list(self.booking_ids),
            "bookings": [dict(b) for b in self.bookings],
            "remaining_free_minutes_by_rig": {
                rid: rec.total_free_minutes for rid, rec in sorted(self.updated_records.items())
            },
            "reconciliation": recon_dict,
            "conservation": conservation_dict,
        }
