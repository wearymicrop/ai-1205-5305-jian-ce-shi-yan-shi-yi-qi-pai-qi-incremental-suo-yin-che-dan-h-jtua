"""Unit tests for calib_drift_rollback subpackage."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from lab_rig_index.bench_gen_pointer import BenchGenPointerService, StaleGenerationError
from lab_rig_index.calib_drift_rollback import CalibDriftRollbackService, CalibrationAlert
from lab_rig_index.cert_shard_posting import CertShardPostingService
from lab_rig_index.core import GenerationSnapshotStore
from lab_rig_index.rig_calendar_ingest import RigCalendarIngestService


class TestCalibDriftRollback(unittest.TestCase):
    """Tests for metrology drift rollback, booking revocation, and optimistic generation lock."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = GenerationSnapshotStore(Path(self.tmp.name) / "rb.db")
        self.ptr = BenchGenPointerService(self.store)
        self.ingest = RigCalendarIngestService()
        self.posting = CertShardPostingService(gen_pointer=self.ptr)
        self.rollback = CalibDriftRollbackService(
            store=self.store,
            gen_pointer=self.ptr,
            shard_posting=self.posting,
            calendar_ingest=self.ingest,
        )
        batch = self.ingest.ingest_rigs(
            [
                {
                    "rig_id": "RIG-LCMS-01",
                    "shard_id": "CHEM-LCMS",
                    "certs": ["CNAS-PEST-01"],
                    "free_intervals": [{"start": 60, "end": 420}, {"start": 480, "end": 720}],
                },
                {
                    "rig_id": "RIG-LCMS-02",
                    "shard_id": "CHEM-LCMS",
                    "certs": ["CNAS-PEST-01"],
                    "free_intervals": [{"start": 120, "end": 540}],
                },
            ]
        )
        self.records = batch.records
        self.ptr.advance_generation("gen-1", {"tombstoned_rigs": [], "quarantined_minutes": {}}, expected_active_gen_id="")
        self.posting.build_index(self.records, gen_id="gen-1")
        self.store.upsert_bookings(
            [
                {"booking_id": "BK-IN", "rig_id": "RIG-LCMS-01", "shard_id": "CHEM-LCMS", "assay_code": "CNAS-PEST-01", "start": 420, "end": 480, "status": "ACTIVE"},
                {"booking_id": "BK-OUT", "rig_id": "RIG-LCMS-01", "shard_id": "CHEM-LCMS", "assay_code": "CNAS-PEST-01", "start": 0, "end": 60, "status": "ACTIVE"},
            ],
            gen_id="gen-1",
        )

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_drift_alert_revokes_overlapping_bookings_and_tombstones_rig(self) -> None:
        """High drift_sigma revokes overlapping bookings, quarantines free slots, and updates postings."""
        alert = CalibrationAlert("ALT-1", "RIG-LCMS-01", "CHEM-LCMS", 3.5, False, 360, 720, "Drift > 2.5 sigma")
        manifest, updated = self.rollback.execute_rollback(alert, self.records, "gen-2", "gen-1")
        self.assertTrue(manifest.triggered)
        self.assertEqual([b.booking_id for b in manifest.revoked_bookings], ["BK-IN"])
        self.assertEqual(manifest.quarantined_free_minutes, 300)  # [360, 420) + [480, 720) = 60 + 240
        self.assertEqual(updated["RIG-LCMS-01"].total_free_minutes, 300)  # [60, 360)
        eligible = self.posting.query_eligible_rigs("CHEM-LCMS", ("CNAS-PEST-01",)).eligible_rig_ids
        self.assertEqual(eligible, ("RIG-LCMS-02",))

    def test_alert_within_tolerance_is_noop(self) -> None:
        """Alert with passed check standard and low sigma triggers no rollback."""
        alert = CalibrationAlert("ALT-OK", "RIG-LCMS-01", "CHEM-LCMS", 1.2, True, 360, 720, "Normal")
        manifest, updated = self.rollback.execute_rollback(alert, self.records, "gen-2", "gen-1")
        self.assertFalse(manifest.triggered)
        self.assertEqual(self.ptr.current_gen_id(), "gen-1")
        self.assertEqual(updated["RIG-LCMS-01"].total_free_minutes, 600)

    def test_stale_expected_generation_aborts_rollback(self) -> None:
        """Stale expected_active_gen_id aborts rollback without tombstoning rig."""
        alert = CalibrationAlert("ALT-STALE", "RIG-LCMS-01", "CHEM-LCMS", 4.0, False, 360, 720, "Drift")
        with self.assertRaises(StaleGenerationError):
            self.rollback.execute_rollback(alert, self.records, "gen-2", "gen-wrong")
        self.assertEqual(self.ptr.current_gen_id(), "gen-1")
        self.assertEqual(len(self.store.list_bookings(rig_id="RIG-LCMS-01", status="ACTIVE")), 2)

    def test_check_standard_failure_triggers_even_with_low_sigma(self) -> None:
        """Failed check standard triggers rollback regardless of sigma magnitude."""
        alert = CalibrationAlert("ALT-STD", "RIG-LCMS-01", "CHEM-LCMS", 0.5, False, 400, 500, "QC Fail")
        manifest, _ = self.rollback.execute_rollback(alert, self.records, "gen-2", "gen-1")
        self.assertTrue(manifest.triggered)
        self.assertEqual([b.booking_id for b in manifest.revoked_bookings], ["BK-IN"])

    def test_rollback_manifest_persisted_in_wal(self) -> None:
        """Executed rollback manifest is persisted with SHA-256 and retrievable via list_manifests."""
        alert = CalibrationAlert("ALT-PERSIST", "RIG-LCMS-01", "CHEM-LCMS", 3.1, False, 360, 720, "Drift")
        manifest, _ = self.rollback.execute_rollback(alert, self.records, "gen-2", "gen-1")
        listed = self.rollback.list_manifests()
        self.assertEqual(len(listed), 1)
        self.assertEqual(listed[0]["manifest_id"], manifest.manifest_id)
        self.assertEqual(listed[0]["manifest_sha256"], manifest.manifest_sha256)

    def test_half_open_quarantine_boundary_excludes_adjacent_booking(self) -> None:
        """Half-open quarantine [360, 750) does not revoke adjacent booking [0, 60)."""
        alert = CalibrationAlert("ALT-BOUND", "RIG-LCMS-01", "CHEM-LCMS", 3.2, False, 360, 720, "Drift")
        manifest, _ = self.rollback.execute_rollback(alert, self.records, "gen-2", "gen-1")
        revoked_ids = {b.booking_id for b in manifest.revoked_bookings}
        self.assertNotIn("BK-OUT", revoked_ids)


if __name__ == "__main__":
    unittest.main()
