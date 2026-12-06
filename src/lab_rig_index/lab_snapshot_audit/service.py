"""Service facade for laboratory machine-hour conservation and snapshot parity auditing."""

from __future__ import annotations

from typing import Any

from lab_rig_index.bench_gen_pointer.service import BenchGenPointerService
from lab_rig_index.core.generation_store import GenerationSnapshotStore
from lab_rig_index.lab_snapshot_audit.conservation_verifier import (
    compute_rig_hour_balances,
    summarize_parity_diagnostics,
    verify_interval_disjointness,
)
from lab_rig_index.lab_snapshot_audit.contracts import ConservationReport
from lab_rig_index.rig_calendar_ingest.contracts import RigCalendarRecord


class LabSnapshotAuditService:
    """Verify machine-hour conservation and WAL-to-JSON generation snapshot parity."""

    def __init__(
        self,
        store: GenerationSnapshotStore,
        gen_pointer: BenchGenPointerService,
    ) -> None:
        self.store = store
        self.gen_pointer = gen_pointer

    def verify_conservation(
        self,
        audit_id: str,
        initial_records: dict[str, RigCalendarRecord],
        current_records: dict[str, RigCalendarRecord],
        initial_bookings: list[dict[str, Any]],
    ) -> ConservationReport:
        """Audit machine-hour conservation and generation snapshot parity, persisting report to WAL."""
        gen_id = self.gen_pointer.current_gen_id()
        parity = self.gen_pointer.verify_parity()
        snap_payload = self.gen_pointer.load_active_snapshot() if gen_id else {}
        bookings = self.store.list_bookings()

        balances, all_balanced = compute_rig_hour_balances(
            initial_records=initial_records,
            current_records=current_records,
            bookings=bookings,
            initial_bookings=initial_bookings,
            snapshot_payload=snap_payload,
        )
        disjoint_errors = verify_interval_disjointness(current_records)
        diags = summarize_parity_diagnostics(parity, all_balanced) + disjoint_errors
        effective_conserved = all_balanced and not disjoint_errors
        total_init = sum(b.initial_total_minutes for b in balances)
        total_acct = sum(b.accounted_minutes for b in balances)

        report_dict = {
            "audit_id": audit_id,
            "gen_id": gen_id,
            "conserved": effective_conserved,
            "pointer_parity": parity.parity_ok,
            "total_initial_minutes": total_init,
            "total_accounted_minutes": total_acct,
            "balances": [b.__dict__ for b in balances],
            "diagnostics": diags,
        }
        sha = self.store.save_audit_log(report_dict)
        return ConservationReport(
            audit_id=audit_id,
            gen_id=gen_id,
            conserved=effective_conserved,
            pointer_parity_ok=parity.parity_ok,
            total_initial_minutes=total_init,
            total_accounted_minutes=total_acct,
            rig_balances=tuple(balances),
            report_sha256=sha,
            diagnostics=tuple(diags),
        )

    def list_audit_history(self) -> list[dict[str, Any]]:
        """Retrieve all persisted conservation audit records ordered chronologically."""
        with self.store.wal_conn() as conn:
            rows = conn.execute(
                "SELECT audit_id, gen_id, conserved, pointer_parity, report_sha256, created_at "
                "FROM lab_audit_log ORDER BY created_at ASC, audit_id ASC;"
            ).fetchall()
            return [dict(r) for r in rows]
