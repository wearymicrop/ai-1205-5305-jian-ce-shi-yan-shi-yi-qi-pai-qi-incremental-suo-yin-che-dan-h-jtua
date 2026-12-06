"""Service facade for calibration drift rollback across pointer, postings, and WAL."""

from __future__ import annotations

import json
from typing import Any

from lab_rig_index.bench_gen_pointer.service import BenchGenPointerService
from lab_rig_index.calib_drift_rollback.contracts import (
    CalibrationAlert,
    RevokedBookingEntry,
    RollbackManifest,
)
from lab_rig_index.calib_drift_rollback.drift_revoker import (
    compute_quarantine_window,
    match_affected_bookings,
    should_trigger_rollback,
)
from lab_rig_index.cert_shard_posting.service import CertShardPostingService
from lab_rig_index.core.generation_store import GenerationSnapshotStore
from lab_rig_index.rig_calendar_ingest.contracts import RigCalendarRecord
from lab_rig_index.rig_calendar_ingest.service import RigCalendarIngestService


class CalibDriftRollbackService:
    """Coordinate rig tombstoning, booking revocation, and optimistic generation switch."""

    def __init__(
        self,
        store: GenerationSnapshotStore,
        gen_pointer: BenchGenPointerService,
        shard_posting: CertShardPostingService,
        calendar_ingest: RigCalendarIngestService,
        policy: dict[str, Any] | None = None,
    ) -> None:
        self.store = store
        self.gen_pointer = gen_pointer
        self.shard_posting = shard_posting
        self.calendar_ingest = calendar_ingest
        cfg = (policy or {}).get("drift_rollback", {})
        self.drift_sigma_threshold = float(cfg.get("drift_sigma_threshold", 2.5))
        self.buffer_minutes = int(cfg.get("quarantine_buffer_minutes", 30))

    def execute_rollback(
        self,
        alert: CalibrationAlert,
        rig_records: dict[str, RigCalendarRecord],
        new_gen_id: str,
        expected_active_gen_id: str,
        manifest_id: str | None = None,
    ) -> tuple[RollbackManifest, dict[str, RigCalendarRecord]]:
        """Execute calibration drift quarantine, revoke overlapping bookings, and switch generation."""
        from_gen = self.gen_pointer.current_gen_id()
        m_id = manifest_id or f"RB-{alert.alert_id}-{new_gen_id}"
        if not should_trigger_rollback(alert, self.drift_sigma_threshold):
            noop = RollbackManifest(
                manifest_id=m_id,
                alert_id=alert.alert_id,
                rig_id=alert.rig_id,
                shard_id=alert.shard_id,
                triggered=False,
                from_gen_id=from_gen,
                to_gen_id=from_gen,
                quarantined_window=(0, 0),
                quarantined_free_minutes=0,
                revoked_bookings=(),
                manifest_sha256="",
                diagnostics=("WITHIN_DRIFT_TOLERANCE",),
            )
            return noop, dict(rig_records)

        q_window = compute_quarantine_window(alert, buffer_minutes=self.buffer_minutes)
        bookings = self.store.list_bookings(rig_id=alert.rig_id, status="ACTIVE")
        affected = match_affected_bookings(bookings, alert.rig_id, q_window)
        revoked_ids = [b.booking_id for b in affected]

        updated_records = dict(rig_records)
        quarantined_free = 0
        if alert.rig_id in updated_records:
            rec = updated_records[alert.rig_id]
            remaining_iv, removed_iv = self.calendar_ingest.subtract_intervals(
                rec.free_intervals,
                [q_window],
            )
            quarantined_free = sum(iv.minutes for iv in removed_iv)
            updated_records[alert.rig_id] = RigCalendarRecord(
                rig_id=rec.rig_id,
                shard_id=rec.shard_id,
                certs=rec.certs,
                free_intervals=tuple(remaining_iv),
                effective_windows=rec.effective_windows,
                total_free_minutes=sum(iv.minutes for iv in remaining_iv),
                pass_log_odds=rec.pass_log_odds,
                exposure_rank=rec.exposure_rank,
                overlap_diagnostics=rec.overlap_diagnostics,
                rejected_intervals=rec.rejected_intervals,
            )

        prev_snap = self.gen_pointer.load_active_snapshot()
        tombstones = set(prev_snap.get("tombstoned_rigs", []))
        tombstones.add(alert.rig_id)
        quarantined_map = dict(prev_snap.get("quarantined_minutes", {}))
        quarantined_map[alert.rig_id] = int(quarantined_map.get(alert.rig_id, 0)) + quarantined_free

        next_snapshot = {
            **prev_snap,
            "tombstoned_rigs": sorted(tombstones),
            "quarantined_minutes": quarantined_map,
            "last_alert_id": alert.alert_id,
            "free_minutes_by_rig": {
                rid: r.total_free_minutes for rid, r in sorted(updated_records.items())
            },
        }

        # Optimistic generation pointer switch happens before mutating shard postings and booking state
        self.gen_pointer.advance_generation(
            gen_id=new_gen_id,
            snapshot_payload=next_snapshot,
            expected_active_gen_id=expected_active_gen_id,
            state="ACTIVE",
        )
        self.shard_posting.tombstone_rig(alert.shard_id, alert.rig_id, new_gen_id)
        self.store.update_booking_statuses(revoked_ids, "REVOKED_DRIFT", new_gen_id)

        manifest_dict = {
            "manifest_id": m_id,
            "alert_id": alert.alert_id,
            "rig_id": alert.rig_id,
            "shard_id": alert.shard_id,
            "triggered": True,
            "from_gen_id": from_gen,
            "to_gen_id": new_gen_id,
            "quarantined_window": [q_window.start, q_window.end],
            "quarantined_free_minutes": quarantined_free,
            "revoked_bookings": [
                {
                    "booking_id": b.booking_id,
                    "rig_id": b.rig_id,
                    "assay_code": b.assay_code,
                    "start_min": b.start_min,
                    "end_min": b.end_min,
                    "revoked_minutes": b.revoked_minutes,
                }
                for b in affected
            ],
        }
        sha = self.store.save_rollback_manifest(manifest_dict)
        manifest = RollbackManifest(
            manifest_id=m_id,
            alert_id=alert.alert_id,
            rig_id=alert.rig_id,
            shard_id=alert.shard_id,
            triggered=True,
            from_gen_id=from_gen,
            to_gen_id=new_gen_id,
            quarantined_window=(q_window.start, q_window.end),
            quarantined_free_minutes=quarantined_free,
            revoked_bookings=tuple(affected),
            manifest_sha256=sha,
            diagnostics=("RIG_TOMBSTONED_DRIFT",),
        )
        return manifest, updated_records

    def list_manifests(self) -> list[dict[str, Any]]:
        """Load persisted rollback manifests from WAL."""
        rows = self.store.list_rollback_manifests()
        return [
            {
                "manifest_id": str(r["manifest_id"]),
                "manifest_sha256": str(r["manifest_sha256"]),
                **json.loads(str(r["revoked_json"])),
            }
            for r in rows
        ]
