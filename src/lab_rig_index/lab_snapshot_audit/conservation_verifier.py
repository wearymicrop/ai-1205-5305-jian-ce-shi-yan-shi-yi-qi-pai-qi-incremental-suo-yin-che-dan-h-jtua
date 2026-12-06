"""Minute-level machine-hour conservation checker and WAL parity verifier."""

from __future__ import annotations

from typing import Any

from lab_rig_index.bench_gen_pointer.contracts import PointerParityStatus
from lab_rig_index.lab_snapshot_audit.contracts import RigHourBalance
from lab_rig_index.rig_calendar_ingest.contracts import RigCalendarRecord


def compute_rig_hour_balances(
    initial_records: dict[str, RigCalendarRecord],
    current_records: dict[str, RigCalendarRecord],
    bookings: list[dict[str, Any]],
    initial_bookings: list[dict[str, Any]],
    snapshot_payload: dict[str, Any],
) -> tuple[list[RigHourBalance], bool]:
    """Verify total initial capacity (free + initial_bookings) equals current free + active + quarantined."""
    init_booked_by_rig: dict[str, int] = {}
    for b in initial_bookings:
        rid = str(b["rig_id"])
        init_booked_by_rig[rid] = init_booked_by_rig.get(rid, 0) + max(0, int(b["end"]) - int(b["start"]))

    active_booked_by_rig: dict[str, int] = {}
    reclaimed_by_rig: dict[str, int] = {}
    revoked_booked_by_rig: dict[str, int] = {}
    for row in bookings:
        rid = str(row["rig_id"])
        mins = max(0, int(row["end_min"]) - int(row["start_min"]))
        status = str(row["status"])
        if status in {"ACTIVE", "HOLD", "EXPIRED_HOLD"}:
            active_booked_by_rig[rid] = active_booked_by_rig.get(rid, 0) + mins
        elif status == "REAPED_RECLAIMED":
            reclaimed_by_rig[rid] = reclaimed_by_rig.get(rid, 0) + mins
        elif status in {"REVOKED_DRIFT", "TOMBSTONED_COMPACTED"}:
            revoked_booked_by_rig[rid] = revoked_booked_by_rig.get(rid, 0) + mins

    quarantined_free_map = dict(snapshot_payload.get("quarantined_minutes", {}))
    balances: list[RigHourBalance] = []
    all_balanced = True

    for rig_id in sorted(initial_records):
        init_rec = initial_records[rig_id]
        cur_rec = current_records.get(rig_id, init_rec)
        init_total = init_rec.total_free_minutes + init_booked_by_rig.get(rig_id, 0)
        cur_free = cur_rec.total_free_minutes
        act_booked = active_booked_by_rig.get(rig_id, 0)
        q_total = int(quarantined_free_map.get(rig_id, 0)) + revoked_booked_by_rig.get(rig_id, 0)
        reclaimed = reclaimed_by_rig.get(rig_id, 0)
        accounted = cur_free + act_booked + q_total
        balanced = (accounted == init_total)
        if not balanced:
            all_balanced = False
        balances.append(
            RigHourBalance(
                rig_id=rig_id,
                initial_total_minutes=init_total,
                current_free_minutes=cur_free,
                active_booked_minutes=act_booked,
                quarantined_minutes=q_total,
                reaped_reclaimed_minutes=reclaimed,
                accounted_minutes=accounted,
                balanced=balanced,
            )
        )
    return balances, all_balanced


def summarize_parity_diagnostics(parity: PointerParityStatus, conserved: bool) -> list[str]:
    """Collect audit diagnostic codes."""
    diags: list[str] = []
    if not conserved:
        diags.append("CONSERVATION_MISMATCH")
    if not parity.parity_ok:
        diags.append("POINTER_SNAPSHOT_PARITY_ERROR")
    return diags


def verify_interval_disjointness(records: dict[str, RigCalendarRecord]) -> list[str]:
    """Verify every rig's normalized free intervals are strictly disjoint and ordered."""
    violations: list[str] = []
    for rig_id in sorted(records):
        ivs = records[rig_id].free_intervals
        for idx in range(len(ivs) - 1):
            cur = ivs[idx]
            nxt = ivs[idx + 1]
            if cur.end > nxt.start:
                violations.append(f"{rig_id}:OVERLAPPING_FREE_SLOT:[{cur.start},{cur.end})~[{nxt.start},{nxt.end})")
            if cur.end <= cur.start:
                violations.append(f"{rig_id}:DEGENERATE_FREE_SLOT:[{cur.start},{cur.end})")
        if ivs and ivs[-1].end <= ivs[-1].start:
            last = ivs[-1]
            violations.append(f"{rig_id}:DEGENERATE_FREE_SLOT:[{last.start},{last.end})")
    return violations
