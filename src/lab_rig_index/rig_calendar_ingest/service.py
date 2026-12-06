"""Service facade for half-open laboratory instrument calendar ingestion."""

from __future__ import annotations

from typing import Any

from lab_rig_index.rig_calendar_ingest.contracts import (
    EffectiveWindow,
    IngestBatchResult,
    RigCalendarRecord,
    TimeSlotInterval,
)
from lab_rig_index.rig_calendar_ingest.interval_algebra import (
    detect_effective_overlaps,
    intersect_half_open,
    merge_half_open,
    subtract_half_open,
    validate_and_partition_intervals,
)


class RigCalendarIngestService:
    """Normalize half-open [start, end) instrument slots and flag effective window overlaps."""

    def __init__(self, policy: dict[str, Any] | None = None) -> None:
        cfg = (policy or {}).get("calendar_ingest", {})
        self.min_slot_minutes = int(cfg.get("min_slot_minutes", 15))
        self.horizon_minutes = int(cfg.get("horizon_minutes", 1440))

    def ingest_rigs(self, rig_dicts: list[dict[str, Any]]) -> IngestBatchResult:
        """Ingest instrument schedule records into normalized half-open intervals."""
        records: dict[str, RigCalendarRecord] = {}
        total_free = 0
        rejected_total = 0
        overlap_total = 0
        diags: list[str] = []

        for raw in rig_dicts:
            rig_id = str(raw["rig_id"])
            shard_id = str(raw["shard_id"])
            certs = tuple(sorted(str(c).upper() for c in raw.get("certs", [])))
            raw_pairs = [(int(iv["start"]), int(iv["end"])) for iv in raw.get("free_intervals", [])]
            merged_free, rejected = validate_and_partition_intervals(raw_pairs, self.horizon_minutes)

            effs = [
                EffectiveWindow(
                    eff_id=str(w["eff_id"]),
                    start=int(w["start"]),
                    end=int(w["end"]),
                    version=int(w.get("version", 1)),
                )
                for w in raw.get("effective_windows", [])
            ]
            overlaps = detect_effective_overlaps(rig_id, effs)
            free_mins = sum(iv.minutes for iv in merged_free)
            total_free += free_mins
            rejected_total += len(rejected)
            overlap_total += len(overlaps)
            for rej in rejected:
                diags.append(f"{rig_id}:{rej[2]}:[{rej[0]},{rej[1]})")
            for ov in overlaps:
                diags.append(f"{rig_id}:{ov.reason_code}:{ov.left_eff_id}~{ov.right_eff_id}")

            records[rig_id] = RigCalendarRecord(
                rig_id=rig_id,
                shard_id=shard_id,
                certs=certs,
                free_intervals=tuple(merged_free),
                effective_windows=tuple(effs),
                total_free_minutes=free_mins,
                pass_log_odds=float(raw.get("pass_log_odds", 1.5)),
                exposure_rank=int(raw.get("exposure_rank", 1)),
                overlap_diagnostics=tuple(overlaps),
                rejected_intervals=tuple(rejected),
            )

        return IngestBatchResult(
            records=records,
            total_free_minutes=total_free,
            rejected_count=rejected_total,
            overlap_conflict_count=overlap_total,
            diagnostics=tuple(diags),
        )

    def find_matching_windows(
        self,
        free_intervals: tuple[TimeSlotInterval, ...],
        window_start: int,
        window_end: int,
        min_duration: int | None = None,
    ) -> list[TimeSlotInterval]:
        """Intersect rig free slots with requested half-open [window_start, window_end)."""
        req_min = self.min_slot_minutes if min_duration is None else min_duration
        if window_end <= window_start:
            return []
        hits = intersect_half_open(list(free_intervals), [TimeSlotInterval(window_start, window_end)])
        return [iv for iv in hits if iv.minutes >= req_min]

    def subtract_intervals(
        self,
        free_intervals: tuple[TimeSlotInterval, ...],
        cuts: list[TimeSlotInterval],
    ) -> tuple[list[TimeSlotInterval], list[TimeSlotInterval]]:
        """Expose half-open interval subtraction for downstream booking/rollback modules."""
        return subtract_half_open(list(free_intervals), cuts)

    def merge_intervals(self, intervals: list[TimeSlotInterval]) -> list[TimeSlotInterval]:
        """Expose half-open interval union for downstream reclamation modules."""
        return merge_half_open(intervals)
