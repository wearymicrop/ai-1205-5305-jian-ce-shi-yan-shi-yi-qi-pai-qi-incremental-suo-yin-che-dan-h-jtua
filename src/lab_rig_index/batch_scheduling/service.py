"""Batch schedule orchestration: coordinated allocation -> WAL booking -> remaining
machine-hour record update -> atomic generation snapshot -> exact reconciliation.

This is the persistence-facing half of the batch scheduling feature.  The pure
allocation lives in :mod:`lab_rig_index.assay_slot_planner.batch`; this service makes
the schedule land in the SQLite WAL ledger and the atomic JSON generation snapshot in
the same critical flow so that remaining machine hours and the version pointer are
always in sync, and then verifies batch machine-hour accounting minute by minute.
"""

from __future__ import annotations

import re
import uuid
from collections import defaultdict
from typing import Any, Sequence

from lab_rig_index.assay_slot_planner.batch import (
    STRATEGY_BATCH_OPTIMAL,
    BatchOrder,
    BatchPlanResult,
    verify_assignments_disjoint,
)
from lab_rig_index.assay_slot_planner.service import AssaySlotPlannerService
from lab_rig_index.batch_scheduling.contracts import (
    BatchReconciliation,
    BatchRigReconciliation,
    BatchScheduleReceipt,
)
from lab_rig_index.bench_gen_pointer.service import BenchGenPointerService
from lab_rig_index.core.generation_store import (
    BookingOverlapError,
    GenerationSnapshotStore,
    sha256_canonical,
)
from lab_rig_index.lab_snapshot_audit.service import LabSnapshotAuditService
from lab_rig_index.rig_calendar_ingest.contracts import RigCalendarRecord, TimeSlotInterval
from lab_rig_index.rig_calendar_ingest.service import RigCalendarIngestService

# Booking statuses that count as occupying machine time in the conservation ledger.
_LEDGER_ACTIVE_STATUSES = ("ACTIVE", "HOLD", "EXPIRED_HOLD")


class BatchScheduleService:
    """Commit a cohort plan to the booking ledger and synchronise generation accounts."""

    def __init__(
        self,
        store: GenerationSnapshotStore,
        gen_pointer: BenchGenPointerService,
        planner: AssaySlotPlannerService,
        calendar_ingest: RigCalendarIngestService,
        audit: LabSnapshotAuditService | None = None,
        policy: dict[str, Any] | None = None,
    ) -> None:
        self.store = store
        self.gen_pointer = gen_pointer
        self.planner = planner
        self.calendar_ingest = calendar_ingest
        self.audit = audit
        cfg = (policy or {}).get("batch_scheduling", {})
        self.default_strategy = str(cfg.get("default_strategy", STRATEGY_BATCH_OPTIMAL))
        self.booking_ttl_minutes = int(cfg.get("booking_ttl_minutes", 180))

    def next_generation_id(self) -> str:
        """Return the next ``gen-NNNN`` id based on committed generations."""
        max_n = 1
        for row in self.store.list_generations():
            match = re.fullmatch(r"gen-(\d+)", str(row["gen_id"]))
            if match:
                max_n = max(max_n, int(match.group(1)) + 1)
        return f"gen-{max_n:04d}"

    def schedule(
        self,
        orders: Sequence[Any],
        rig_records: dict[str, RigCalendarRecord],
        *,
        batch_id: str | None = None,
        strategy: str | None = None,
        new_gen_id: str | None = None,
        persist: bool = True,
        audit_id: str | None = None,
        initial_records: dict[str, RigCalendarRecord] | None = None,
        initial_bookings: list[dict[str, Any]] | None = None,
    ) -> BatchScheduleReceipt:
        """Plan, (optionally) persist, account, and reconcile one batch cohort."""
        batch_id = batch_id or f"BATCH-{uuid.uuid4().hex[:12].upper()}"
        chosen_strategy = strategy or self.default_strategy
        batch_orders = [BatchOrder.coerce(order) for order in orders]

        existing_bookings = self.store.list_bookings() if persist else []
        plan: BatchPlanResult = self.planner.plan_batch(
            batch_orders,
            rig_records,
            strategy=chosen_strategy,
            batch_id=batch_id,
            existing_bookings=existing_bookings,
        )

        if not persist:
            return BatchScheduleReceipt(
                batch_id=batch_id,
                gen_id=plan.gen_id,
                persisted=False,
                plan=plan,
                booking_ids=(),
                bookings=(),
                updated_records=dict(rig_records),
                reconciliation=None,
                conservation=None,
            )

        # Defence in depth: the allocator must never emit overlapping assignments.
        violations = verify_assignments_disjoint(plan.assignments)
        if violations:
            raise BookingOverlapError(
                batch_id,
                "*",
                f"Batch {batch_id} produced overlapping assignments: {'; '.join(violations)}",
            )

        current_gen = self.gen_pointer.current_gen_id()
        target_gen = new_gen_id or self.next_generation_id()

        booking_rows: list[dict[str, Any]] = []
        booking_ids: list[str] = []
        for index, assignment in enumerate(plan.assignments, start=1):
            booking_id = assignment.booking_id or f"BK-{batch_id}-{index:03d}"
            booking_ids.append(booking_id)
            booking_rows.append(
                {
                    "booking_id": booking_id,
                    "rig_id": assignment.rig_id,
                    "shard_id": assignment.shard_id,
                    "assay_code": assignment.assay_code,
                    "start": assignment.start_min,
                    "end": assignment.end_min,
                    "status": "ACTIVE",
                    "ttl_minutes": self.booking_ttl_minutes,
                }
            )

        # Atomic WAL commit with same-rig overlap guard (batch + persisted bookings).
        committed_ids = self.store.commit_batch_bookings(booking_rows, gen_id=target_gen)

        # Derive remaining machine hours by subtracting the booked half-open intervals.
        cuts_by_rig: dict[str, list[TimeSlotInterval]] = defaultdict(list)
        booked_minutes_by_rig: dict[str, int] = defaultdict(int)
        for row in booking_rows:
            cuts_by_rig[row["rig_id"]].append(
                TimeSlotInterval(int(row["start"]), int(row["end"]))
            )
            booked_minutes_by_rig[row["rig_id"]] += int(row["end"]) - int(row["start"])

        updated_records: dict[str, RigCalendarRecord] = dict(rig_records)
        free_before_by_rig: dict[str, int] = {
            rid: rec.total_free_minutes for rid, rec in rig_records.items()
        }
        for rig_id, cuts in cuts_by_rig.items():
            rec = updated_records.get(rig_id)
            if rec is None:
                continue
            remaining, _removed = self.calendar_ingest.subtract_intervals(
                rec.free_intervals, cuts
            )
            updated_records[rig_id] = RigCalendarRecord(
                rig_id=rec.rig_id,
                shard_id=rec.shard_id,
                certs=rec.certs,
                free_intervals=tuple(remaining),
                effective_windows=rec.effective_windows,
                total_free_minutes=sum(iv.minutes for iv in remaining),
                pass_log_odds=rec.pass_log_odds,
                exposure_rank=rec.exposure_rank,
                overlap_diagnostics=rec.overlap_diagnostics,
                rejected_intervals=rec.rejected_intervals,
            )
        free_after_by_rig = {rid: rec.total_free_minutes for rid, rec in updated_records.items()}

        # Synchronise the version snapshot with the remaining machine-hour ledger.
        prev_snapshot = {}
        if current_gen:
            prev_snapshot = self.gen_pointer.load_active_snapshot()
        next_snapshot: dict[str, Any] = {
            **prev_snapshot,
            "batch_schedule": {
                "batch_id": batch_id,
                "strategy": plan.strategy,
                "accepted_count": plan.accepted_count,
                "rejected_count": plan.rejected_count,
                "booking_ids": list(committed_ids),
                "booked_minutes_by_rig": dict(sorted(booked_minutes_by_rig.items())),
                "plan_sha256": sha256_canonical(plan.to_dict()),
            },
            "free_minutes_by_rig": {
                rid: free_after_by_rig.get(rid, free_before_by_rig.get(rid, 0))
                for rid in sorted(free_before_by_rig)
            },
        }
        self.gen_pointer.advance_generation(
            gen_id=target_gen,
            snapshot_payload=next_snapshot,
            expected_active_gen_id=current_gen or None,
            state="ACTIVE",
        )

        reconciliation = self._build_reconciliation(
            batch_id=batch_id,
            orders=batch_orders,
            plan=plan,
            booking_rows=booking_rows,
            booking_ids=committed_ids,
            free_before_by_rig=free_before_by_rig,
            free_after_by_rig=free_after_by_rig,
            booked_minutes_by_rig=dict(booked_minutes_by_rig),
            overlap_violations=plan.overlap_violations,
        )

        conservation = None
        if self.audit is not None and initial_records is not None:
            conservation = self.audit.verify_conservation(
                audit_id=audit_id or f"AUD-BATCH-{batch_id}",
                initial_records=initial_records,
                current_records=updated_records,
                initial_bookings=initial_bookings or [],
            )
            reconciliation = self._attach_audit(reconciliation, conservation)

        return BatchScheduleReceipt(
            batch_id=batch_id,
            gen_id=target_gen,
            persisted=True,
            plan=plan,
            booking_ids=tuple(committed_ids),
            bookings=tuple(booking_rows),
            updated_records=updated_records,
            reconciliation=reconciliation,
            conservation=conservation,
        )

    def _build_reconciliation(
        self,
        *,
        batch_id: str,
        orders: Sequence[BatchOrder],
        plan: BatchPlanResult,
        booking_rows: list[dict[str, Any]],
        booking_ids: list[str],
        free_before_by_rig: dict[str, int],
        free_after_by_rig: dict[str, int],
        booked_minutes_by_rig: dict[str, int],
        overlap_violations: tuple[str, ...],
    ) -> BatchReconciliation:
        ledger_rows = self.store.list_bookings()
        ledger_active_by_rig: dict[str, int] = defaultdict(int)
        persisted_batch_by_rig: dict[str, int] = defaultdict(int)
        id_set = set(booking_ids)
        for row in ledger_rows:
            rid = str(row["rig_id"])
            mins = max(0, int(row["end_min"]) - int(row["start_min"]))
            if str(row["status"]) in _LEDGER_ACTIVE_STATUSES:
                ledger_active_by_rig[rid] += mins
            if str(row["booking_id"]) in id_set:
                persisted_batch_by_rig[rid] += mins

        rig_ids = sorted(
            set(free_before_by_rig) | set(booked_minutes_by_rig) | set(free_after_by_rig)
        )
        per_rig: list[BatchRigReconciliation] = []
        all_balanced = True
        for rid in rig_ids:
            before = int(free_before_by_rig.get(rid, 0))
            booked = int(booked_minutes_by_rig.get(rid, 0))
            after = int(free_after_by_rig.get(rid, before - booked))
            expected_after = before - booked
            persisted = int(persisted_batch_by_rig.get(rid, 0))
            ledger_active = int(ledger_active_by_rig.get(rid, 0))
            balanced = (
                after == expected_after
                and persisted == booked
                and booked == sum(
                    int(b["end"]) - int(b["start"]) for b in booking_rows if b["rig_id"] == rid
                )
            )
            all_balanced = all_balanced and balanced
            per_rig.append(
                BatchRigReconciliation(
                    rig_id=rid,
                    free_before_minutes=before,
                    batch_booked_minutes=booked,
                    free_after_minutes=after,
                    expected_free_after_minutes=expected_after,
                    ledger_active_booked_minutes=ledger_active,
                    persisted_batch_minutes=persisted,
                    balanced=balanced,
                )
            )

        booked_total = sum(booked_minutes_by_rig.values())
        free_before_total = sum(free_before_by_rig.values())
        free_after_total = sum(free_after_by_rig.values())
        reconciled = (
            all_balanced
            and not overlap_violations
            and plan.accepted_count == len(plan.assignments)
            and booked_total == sum(a.end_min - a.start_min for a in plan.assignments)
            and free_after_total == free_before_total - booked_total
            and len(booking_ids) == plan.accepted_count
        )
        diagnostics: list[str] = []
        if not reconciled:
            diagnostics.append("BATCH_RECONCILIATION_MISMATCH")
        return BatchReconciliation(
            batch_id=batch_id,
            reconciled=reconciled,
            requested_count=len(orders),
            accepted_count=plan.accepted_count,
            rejected_count=plan.rejected_count,
            booked_minutes_total=booked_total,
            free_before_total=free_before_total,
            free_after_total=free_after_total,
            per_rig=tuple(per_rig),
            overlap_violations=overlap_violations,
            diagnostics=tuple(diagnostics),
        )

    @staticmethod
    def _attach_audit(
        reconciliation: BatchReconciliation,
        conservation: Any,
    ) -> BatchReconciliation:
        return BatchReconciliation(
            batch_id=reconciliation.batch_id,
            reconciled=reconciliation.reconciled and bool(conservation.conserved) and bool(
                conservation.pointer_parity_ok
            ),
            requested_count=reconciliation.requested_count,
            accepted_count=reconciliation.accepted_count,
            rejected_count=reconciliation.rejected_count,
            booked_minutes_total=reconciliation.booked_minutes_total,
            free_before_total=reconciliation.free_before_total,
            free_after_total=reconciliation.free_after_total,
            per_rig=reconciliation.per_rig,
            overlap_violations=reconciliation.overlap_violations,
            conservation_conserved=bool(conservation.conserved),
            pointer_parity_ok=bool(conservation.pointer_parity_ok),
            diagnostics=reconciliation.diagnostics
            + (() if conservation.conserved and conservation.pointer_parity_ok else ("CONSERVATION_MISMATCH",)),
        )
