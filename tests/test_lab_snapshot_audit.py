"""Unit tests for lab_snapshot_audit subpackage."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from lab_rig_index.bench_gen_pointer import BenchGenPointerService
from lab_rig_index.calib_drift_rollback import CalibDriftRollbackService, CalibrationAlert
from lab_rig_index.cert_shard_posting import CertShardPostingService
from lab_rig_index.core import GenerationSnapshotStore
from lab_rig_index.dead_booking_reaper import DeadBookingReaperService
from lab_rig_index.lab_snapshot_audit import LabSnapshotAuditService
from lab_rig_index.rig_calendar_ingest import RigCalendarIngestService


class TestLabSnapshotAudit(unittest.TestCase):
    """Tests for machine-hour conservation and WAL/JSON snapshot parity auditing."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = GenerationSnapshotStore(Path(self.tmp.name) / "audit.db")
        self.ptr = BenchGenPointerService(self.store)
        self.ingest = RigCalendarIngestService()
        self.posting = CertShardPostingService(gen_pointer=self.ptr)
        self.rollback = CalibDriftRollbackService(self.store, self.ptr, self.posting, self.ingest)
        self.reaper = DeadBookingReaperService(self.store, self.ptr, self.ingest)
        self.audit = LabSnapshotAuditService(self.store, self.ptr)

        batch = self.ingest.ingest_rigs(
            [
                {
                    "rig_id": "RIG-1",
                    "shard_id": "CHEM-LCMS",
                    "certs": ["CNAS-01"],
                    "free_intervals": [{"start": 60, "end": 420}, {"start": 480, "end": 720}],
                },
                {
                    "rig_id": "RIG-2",
                    "shard_id": "CHEM-LCMS",
                    "certs": ["CNAS-01"],
                    "free_intervals": [{"start": 120, "end": 540}],
                },
            ]
        )
        self.init_recs = dict(batch.records)
        self.cur_recs = dict(batch.records)
        self.init_bookings = [
            {"booking_id": "BK-1", "rig_id": "RIG-1", "shard_id": "CHEM-LCMS", "assay_code": "CNAS-01", "start": 420, "end": 480, "status": "ACTIVE"},
            {"booking_id": "BK-2", "rig_id": "RIG-2", "shard_id": "CHEM-LCMS", "assay_code": "CNAS-01", "start": 540, "end": 600, "status": "EXPIRED_HOLD"},
        ]
        self.ptr.advance_generation("gen-1", {"tombstoned_rigs": [], "quarantined_minutes": {}}, expected_active_gen_id="")
        self.store.upsert_bookings(self.init_bookings, gen_id="gen-1")
        self.posting.build_index(self.cur_recs, gen_id="gen-1")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_baseline_conservation_and_parity_pass(self) -> None:
        """Initial state satisfies exact minute conservation and WAL/JSON parity."""
        rep = self.audit.verify_conservation("AUD-1", self.init_recs, self.cur_recs, self.init_bookings)
        self.assertTrue(rep.conserved)
        self.assertTrue(rep.pointer_parity_ok)
        self.assertEqual(rep.total_initial_minutes, rep.total_accounted_minutes)

    def test_conservation_holds_after_drift_rollback_and_reaper(self) -> None:
        """Machine-hour conservation holds strictly after rollback and dead-booking reaping."""
        alert = CalibrationAlert("ALT-1", "RIG-1", "CHEM-LCMS", 3.4, False, 360, 720, "Drift")
        _, updated = self.rollback.execute_rollback(alert, self.cur_recs, "gen-2", "gen-1")
        _, reaped = self.reaper.sweep_dead_bookings(updated)
        rep = self.audit.verify_conservation("AUD-2", self.init_recs, reaped, self.init_bookings)
        self.assertTrue(rep.conserved)
        self.assertTrue(rep.pointer_parity_ok)
        self.assertEqual(rep.total_initial_minutes, 1140)
        self.assertEqual(rep.total_accounted_minutes, 1140)

    def test_detects_missing_machine_minutes_mismatch(self) -> None:
        """Tampering with current free intervals breaks conservation and emits CONSERVATION_MISMATCH."""
        tampered = dict(self.cur_recs)
        r2 = tampered["RIG-2"]
        tampered["RIG-2"] = type(r2)(
            rig_id=r2.rig_id,
            shard_id=r2.shard_id,
            certs=r2.certs,
            free_intervals=(),
            effective_windows=r2.effective_windows,
            total_free_minutes=0,
            pass_log_odds=r2.pass_log_odds,
            exposure_rank=r2.exposure_rank,
        )
        rep = self.audit.verify_conservation("AUD-BAD", self.init_recs, tampered, self.init_bookings)
        self.assertFalse(rep.conserved)
        self.assertIn("CONSERVATION_MISMATCH", rep.diagnostics)

    def test_detects_broken_pointer_json_parity(self) -> None:
        """Deleting JSON pointer file triggers POINTER_SNAPSHOT_PARITY_ERROR."""
        self.store.pointer_file().unlink()
        rep = self.audit.verify_conservation("AUD-NOPTR", self.init_recs, self.cur_recs, self.init_bookings)
        self.assertFalse(rep.pointer_parity_ok)
        self.assertIn("POINTER_SNAPSHOT_PARITY_ERROR", rep.diagnostics)

    def test_audit_report_persisted_in_wal_log(self) -> None:
        """Conservation report is persisted to lab_audit_log with non-empty SHA-256."""
        rep = self.audit.verify_conservation("AUD-LOG", self.init_recs, self.cur_recs, self.init_bookings)
        self.assertEqual(len(rep.report_sha256), 64)
        with self.store.wal_conn() as conn:
            row = conn.execute("SELECT * FROM lab_audit_log WHERE audit_id = 'AUD-LOG';").fetchone()
            self.assertIsNotNone(row)
            self.assertEqual(int(row["conserved"]), 1)

    def test_per_rig_balance_breakdown_accuracy(self) -> None:
        """RigHourBalance lists exact per-rig initial, free, booked, and quarantined totals."""
        alert = CalibrationAlert("ALT-BRK", "RIG-1", "CHEM-LCMS", 3.4, False, 360, 720, "Drift")
        _, updated = self.rollback.execute_rollback(alert, self.cur_recs, "gen-2", "gen-1")
        rep = self.audit.verify_conservation("AUD-BRK", self.init_recs, updated, self.init_bookings)
        by_rig = {b.rig_id: b for b in rep.rig_balances}
        self.assertEqual(by_rig["RIG-1"].current_free_minutes, 300)
        self.assertEqual(by_rig["RIG-1"].quarantined_minutes, 360)
        self.assertTrue(by_rig["RIG-1"].balanced)


if __name__ == "__main__":
    unittest.main()
