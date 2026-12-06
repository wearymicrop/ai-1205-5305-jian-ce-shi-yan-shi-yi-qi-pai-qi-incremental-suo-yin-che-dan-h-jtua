"""Service facade for dead booking reclamation and tombstone compaction."""

from __future__ import annotations

from typing import Any

from lab_rig_index.bench_gen_pointer.service import BenchGenPointerService
from lab_rig_index.core.generation_store import GenerationSnapshotStore
from lab_rig_index.dead_booking_reaper.contracts import ReapSummary
from lab_rig_index.dead_booking_reaper.tombstone_gc import (
    group_reclaimed_intervals,
    mark_reap_candidates,
    to_booking_record,
    verify_record_effective_fences,
)
from lab_rig_index.rig_calendar_ingest.contracts import RigCalendarRecord
from lab_rig_index.rig_calendar_ingest.service import RigCalendarIngestService


class DeadBookingReaperService:
    """Reclaim expired holds on healthy rigs while isolating tombstoned drifted slots."""

    def __init__(
        self,
        store: GenerationSnapshotStore,
        gen_pointer: BenchGenPointerService,
        calendar_ingest: RigCalendarIngestService,
        policy: dict[str, Any] | None = None,
    ) -> None:
        self.store = store
        self.gen_pointer = gen_pointer
        self.calendar_ingest = calendar_ingest
        cfg = (policy or {}).get("reaper", {})
        self.default_ttl_minutes = int(cfg.get("default_ttl_minutes", 45))

    def sweep_dead_bookings(
        self,
        rig_records: dict[str, RigCalendarRecord],
        tombstoned_rigs: set[str] | None = None,
    ) -> tuple[ReapSummary, dict[str, RigCalendarRecord]]:
        """Run mark-and-sweep over WAL bookings, restoring non-drifted free machine-hours."""
        active_gen = self.gen_pointer.current_gen_id()
        snap = self.gen_pointer.load_active_snapshot()
        tomb_set = set(snap.get("tombstoned_rigs", [])) | (tombstoned_rigs or set())

        raw_rows = self.store.list_bookings()
        records = [to_booking_record(r) for r in raw_rows]
        by_id = {b.booking_id: b for b in records}

        candidates = mark_reap_candidates(records, tomb_set, default_ttl_minutes=self.default_ttl_minutes)
        reclaimed_ivs, reclaimed_mins, quarantined_mins = group_reclaimed_intervals(by_id, candidates)

        reclaim_ids = [c.booking_id for c in candidates if c.disposition == "RECLAIM_TO_FREE"]
        quarantine_ids = [c.booking_id for c in candidates if c.disposition == "QUARANTINE_TOMBSTONE"]

        if reclaim_ids:
            self.store.update_booking_statuses(reclaim_ids, "REAPED_RECLAIMED", active_gen)
        if quarantine_ids:
            self.store.update_booking_statuses(quarantine_ids, "TOMBSTONED_COMPACTED", active_gen)

        updated_records = dict(rig_records)
        for rig_id, add_ivs in reclaimed_ivs.items():
            if rig_id not in updated_records:
                continue
            rec = updated_records[rig_id]
            merged = self.calendar_ingest.merge_intervals(list(rec.free_intervals) + add_ivs)
            updated_records[rig_id] = RigCalendarRecord(
                rig_id=rec.rig_id,
                shard_id=rec.shard_id,
                certs=rec.certs,
                free_intervals=tuple(merged),
                effective_windows=rec.effective_windows,
                total_free_minutes=sum(iv.minutes for iv in merged),
                pass_log_odds=rec.pass_log_odds,
                exposure_rank=rec.exposure_rank,
                overlap_diagnostics=rec.overlap_diagnostics,
                rejected_intervals=rec.rejected_intervals,
            )

        overlaps = verify_record_effective_fences(updated_records)
        summary = ReapSummary(
            gen_id=active_gen,
            scanned_count=len(records),
            reclaimed_bookings=tuple(reclaim_ids),
            quarantined_bookings=tuple(quarantine_ids),
            reclaimed_minutes_by_rig=reclaimed_mins,
            quarantined_minutes_by_rig=quarantined_mins,
            overlap_conflicts=tuple(overlaps),
        )
        return summary, updated_records
