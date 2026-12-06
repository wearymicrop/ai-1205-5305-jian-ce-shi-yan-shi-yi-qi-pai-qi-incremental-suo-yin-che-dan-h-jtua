"""Unit tests for bench_gen_pointer subpackage."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from lab_rig_index.bench_gen_pointer import BenchGenPointerService, StaleGenerationError
from lab_rig_index.bench_gen_pointer.epoch_pointer import validate_lineage_acyclic
from lab_rig_index.core import GenerationSnapshotStore


class TestBenchGenPointer(unittest.TestCase):
    """Tests for SQLite WAL + atomic JSON generation pointer transitions."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp.name) / "gen.db"
        self.snap_dir = Path(self.tmp.name) / "snaps"
        self.store = GenerationSnapshotStore(self.db_path, self.snap_dir)
        self.ptr = BenchGenPointerService(self.store)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_wal_mode_and_atomic_json_parity_on_commit(self) -> None:
        """Advancing generation writes WAL pointer and atomic JSON snapshot with full parity."""
        self.assertEqual(self.store.current_journal_mode(), "wal")
        res = self.ptr.advance_generation("gen-1", {"rigs": ["R1"]}, expected_active_gen_id="")
        self.assertEqual(res.gen_id, "gen-1")
        parity = self.ptr.verify_parity()
        self.assertTrue(parity.parity_ok)
        self.assertEqual(parity.wal_active_gen_id, "gen-1")
        self.assertEqual(parity.json_active_gen_id, "gen-1")

    def test_optimistic_lock_rejects_stale_expected_gen_id(self) -> None:
        """Stale expected_active_gen_id is rejected without altering active pointer."""
        self.ptr.advance_generation("gen-1", {"step": 1}, expected_active_gen_id="")
        self.ptr.advance_generation("gen-2", {"step": 2}, expected_active_gen_id="gen-1")
        with self.assertRaises(StaleGenerationError) as ctx:
            self.ptr.advance_generation("gen-3", {"step": 3}, expected_active_gen_id="gen-1")
        self.assertEqual(ctx.exception.code, "STALE_GENERATION_CONFLICT")
        self.assertEqual(self.ptr.current_gen_id(), "gen-2")

    def test_rollback_to_generation_restores_prior_snapshot(self) -> None:
        """Rollback creates new generation carrying restored snapshot payload of target generation."""
        self.ptr.advance_generation("gen-1", {"free": 500, "tombstoned_rigs": []}, expected_active_gen_id="")
        self.ptr.advance_generation("gen-2", {"free": 200, "tombstoned_rigs": ["R1"]}, expected_active_gen_id="gen-1")
        rb = self.ptr.rollback_to_generation("gen-1", "gen-3-rb", expected_active_gen_id="gen-2")
        self.assertEqual(rb.gen_id, "gen-3-rb")
        active = self.ptr.load_active_snapshot()
        self.assertEqual(active["free"], 500)
        self.assertEqual(active["restored_from_gen_id"], "gen-1")

    def test_lineage_cycle_detection_rejects_cycles(self) -> None:
        """Cyclic generation lineage raises LINEAGE_CYCLE_DETECTED."""
        parents = {"gen-2": "gen-1", "gen-1": "gen-2"}
        with self.assertRaises(StaleGenerationError) as ctx:
            validate_lineage_acyclic(parents, "gen-1", "gen-2")
        self.assertEqual(ctx.exception.code, "LINEAGE_CYCLE_DETECTED")

    def test_parity_detects_tampered_json_snapshot_file(self) -> None:
        """Modifying snapshot JSON on disk breaks parity check."""
        res = self.ptr.advance_generation("gen-1", {"free": 300}, expected_active_gen_id="")
        Path(res.snapshot_file).write_text('{"free": 999}', encoding="utf-8")
        parity = self.ptr.verify_parity()
        self.assertFalse(parity.parity_ok)
        self.assertFalse(parity.snapshot_sha_matches)

    def test_list_generations_tracks_superseded_and_active_states(self) -> None:
        """Advancing generation marks previous ACTIVE generation as SUPERSEDED."""
        self.ptr.advance_generation("gen-1", {"v": 1}, expected_active_gen_id="")
        self.ptr.advance_generation("gen-2", {"v": 2}, expected_active_gen_id="gen-1")
        gens = {g.gen_id: g.state for g in self.ptr.list_generations()}
        self.assertEqual(gens["gen-1"], "SUPERSEDED")
        self.assertEqual(gens["gen-2"], "ACTIVE")


if __name__ == "__main__":
    unittest.main()
