"""Unit tests for dead_booking_reaper subpackage."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from lab_rig_index.bench_gen_pointer import BenchGenPointerService
from lab_rig_index.core import GenerationSnapshotStore
from lab_rig_index.dead_booking_reaper import DeadBookingReaperService
from lab_rig_index.rig_calendar_ingest import RigCalendarIngestService


class TestDeadBookingReaper(unittest.TestCase):
    """Tests for dead booking reclamation, tombstone compaction, and overlap fences."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = GenerationSnapshotStore(Path(self.tmp.name) / "reaper.db")
        self.ptr = BenchGenPointerService(self.store)
        self.ingest = RigCalendarIngestService()
        self.reaper = DeadBookingReaperService(self.store, self.ptr, self.ingest)
        batch = self.ingest.ingest_rigs(
            [
                {
                    "rig_id": "RIG-HEALTHY",
                    "shard_id": "CHEM-LCMS",
                    "certs": ["CNAS-01"],
                    "free_intervals": [{"start": 60, "end": 180}],
                    "effective_windows": [
                        {"eff_id": "E1", "start": 0, "end": 720},
                        {"eff_id": "E2", "start": 720, "end": 1440},
                    ],
                },
                {
                    "rig_id": "RIG-DRIFTED",
                    "shard_id": "CHEM-LCMS",
                    "certs": ["CNAS-01"],
                    "free_intervals": [{"start": 60, "end": 180}],
                    "effective_windows": [
                        {"eff_id": "E1", "start": 0, "end": 500},
                        {"eff_id": "E2", "start": 400, "end": 900},
                    ],
                },
            ]
        )
        self.records = batch.records
        self.ptr.advance_generation("gen-1", {"tombstoned_rigs": ["RIG-DRIFTED"]}, expected_active_gen_id="")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_reclaim_expired_hold_on_healthy_rig_merges_free_minutes(self) -> None:
        """Expired hold on healthy rig is reclaimed and merged into free intervals."""
        self.store.upsert_bookings(
            [{"booking_id": "BK-EXP", "rig_id": "RIG-HEALTHY", "shard_id": "CHEM-LCMS", "assay_code": "CNAS-01", "start": 180, "end": 240, "status": "EXPIRED_HOLD"}],
            gen_id="gen-1",
        )
        summary, updated = self.reaper.sweep_dead_bookings(self.records)
        self.assertEqual(summary.reclaimed_bookings, ("BK-EXP",))
        self.assertEqual(summary.reclaimed_minutes_by_rig["RIG-HEALTHY"], 60)
        self.assertEqual(updated["RIG-HEALTHY"].total_free_minutes, 180)

    def test_expired_hold_on_tombstoned_rig_stays_quarantined(self) -> None:
        """Expired hold on drifted/tombstoned rig is NOT reclaimed into free slots."""
        self.store.upsert_bookings(
            [{"booking_id": "BK-DRIFT-HOLD", "rig_id": "RIG-DRIFTED", "shard_id": "CHEM-LCMS", "assay_code": "CNAS-01", "start": 180, "end": 240, "status": "EXPIRED_HOLD"}],
            gen_id="gen-1",
        )
        summary, updated = self.reaper.sweep_dead_bookings(self.records)
        self.assertEqual(summary.quarantined_bookings, ("BK-DRIFT-HOLD",))
        self.assertEqual(summary.quarantined_minutes_by_rig["RIG-DRIFTED"], 60)
        self.assertEqual(updated["RIG-DRIFTED"].total_free_minutes, 120)

    def test_ttl_exceeded_hold_booking_gets_reaped(self) -> None:
        """HOLD booking whose elapsed_minutes >= ttl_minutes is reclaimed automatically."""
        self.store.upsert_bookings(
            [{"booking_id": "BK-TTL", "rig_id": "RIG-HEALTHY", "shard_id": "CHEM-LCMS", "assay_code": "CNAS-01", "start": 240, "end": 300, "status": "HOLD", "ttl_minutes": 30, "elapsed_minutes": 40}],
            gen_id="gen-1",
        )
        summary, _ = self.reaper.sweep_dead_bookings(self.records)
        self.assertEqual(summary.reclaimed_bookings, ("BK-TTL",))

    def test_active_booking_is_never_reaped(self) -> None:
        """ACTIVE bookings are untouched during dead booking sweeps."""
        self.store.upsert_bookings(
            [{"booking_id": "BK-ACT", "rig_id": "RIG-HEALTHY", "shard_id": "CHEM-LCMS", "assay_code": "CNAS-01", "start": 300, "end": 360, "status": "ACTIVE"}],
            gen_id="gen-1",
        )
        summary, updated = self.reaper.sweep_dead_bookings(self.records)
        self.assertEqual(summary.reclaimed_bookings, ())
        self.assertEqual(summary.quarantined_bookings, ())
        self.assertEqual(updated["RIG-HEALTHY"].total_free_minutes, 120)

    def test_revoked_drift_bookings_compact_to_tombstoned_status(self) -> None:
        """REVOKED_DRIFT bookings transition to TOMBSTONED_COMPACTED after sweep."""
        self.store.upsert_bookings(
            [{"booking_id": "BK-REV", "rig_id": "RIG-DRIFTED", "shard_id": "CHEM-LCMS", "assay_code": "CNAS-01", "start": 360, "end": 420, "status": "REVOKED_DRIFT"}],
            gen_id="gen-1",
        )
        summary, _ = self.reaper.sweep_dead_bookings(self.records)
        self.assertEqual(summary.quarantined_bookings, ("BK-REV",))
        rows = self.store.list_bookings(status="TOMBSTONED_COMPACTED")
        self.assertEqual([r["booking_id"] for r in rows], ["BK-REV"])

    def test_reaper_surfaces_overlapping_effective_window_conflicts(self) -> None:
        """Reaper reports overlapping effective windows detected on RIG-DRIFTED."""
        summary, _ = self.reaper.sweep_dead_bookings(self.records)
        self.assertTrue(any("OVERLAPPING_EFFECTIVE_WINDOW" in c for c in summary.overlap_conflicts))


if __name__ == "__main__":
    unittest.main()
