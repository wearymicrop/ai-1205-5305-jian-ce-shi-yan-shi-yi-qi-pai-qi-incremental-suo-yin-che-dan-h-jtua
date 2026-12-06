"""Unit tests for cert_shard_posting subpackage."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from lab_rig_index.bench_gen_pointer import BenchGenPointerService
from lab_rig_index.cert_shard_posting import CertShardPostingService
from lab_rig_index.core import GenerationSnapshotStore, sha256_canonical
from lab_rig_index.rig_calendar_ingest import RigCalendarIngestService


class TestCertShardPosting(unittest.TestCase):
    """Tests for shard-wise inverted bitmask postings and generation cache invalidation."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = GenerationSnapshotStore(Path(self.tmp.name) / "shard.db")
        self.ptr = BenchGenPointerService(self.store)
        self.ptr.advance_generation("gen-1", {"init": True}, expected_active_gen_id="")
        self.ingest = RigCalendarIngestService()
        batch = self.ingest.ingest_rigs(
            [
                {
                    "rig_id": "RIG-1",
                    "shard_id": "CHEM-LCMS",
                    "certs": ["CNAS-PEST-01", "CMA-ADD-05"],
                    "free_intervals": [{"start": 0, "end": 120}],
                },
                {
                    "rig_id": "RIG-2",
                    "shard_id": "CHEM-LCMS",
                    "certs": ["CNAS-PEST-01"],
                    "free_intervals": [{"start": 0, "end": 120}],
                },
                {
                    "rig_id": "RIG-3",
                    "shard_id": "METAL-ICP",
                    "certs": ["CNAS-HEAVY-01"],
                    "free_intervals": [{"start": 0, "end": 120}],
                },
            ]
        )
        self.records = batch.records
        self.posting = CertShardPostingService(gen_pointer=self.ptr)
        self.posting.build_index(self.records, gen_id="gen-1")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_multi_cert_bitwise_intersection(self) -> None:
        """Multi-cert query intersects shard bitmasks accurately."""
        res = self.posting.query_eligible_rigs("CHEM-LCMS", ("CNAS-PEST-01", "CMA-ADD-05"))
        self.assertEqual(res.eligible_rig_ids, ("RIG-1",))
        res_single = self.posting.query_eligible_rigs("CHEM-LCMS", ("CNAS-PEST-01",))
        self.assertEqual(res_single.eligible_rig_ids, ("RIG-1", "RIG-2"))

    def test_tombstone_excludes_rig_and_invalidates_cache(self) -> None:
        """Tombstoning a rig updates bitmask and drops stale cached queries."""
        first = self.posting.query_eligible_rigs("CHEM-LCMS", ("CNAS-PEST-01",))
        self.assertEqual(first.eligible_rig_ids, ("RIG-1", "RIG-2"))
        second = self.posting.query_eligible_rigs("CHEM-LCMS", ("CNAS-PEST-01",))
        self.assertTrue(second.cache_hit)

        self.ptr.advance_generation("gen-2", {"tomb": ["RIG-1"]}, expected_active_gen_id="gen-1")
        self.posting.tombstone_rig("CHEM-LCMS", "RIG-1", new_gen_id="gen-2")
        after = self.posting.query_eligible_rigs("CHEM-LCMS", ("CNAS-PEST-01",))
        self.assertFalse(after.cache_hit)
        self.assertEqual(after.eligible_rig_ids, ("RIG-2",))

    def test_clear_tombstone_restores_rig_eligibility(self) -> None:
        """Clearing tombstone bit restores rig into eligible bitmask results."""
        self.posting.tombstone_rig("CHEM-LCMS", "RIG-2", new_gen_id="gen-1b")
        self.assertEqual(self.posting.query_eligible_rigs("CHEM-LCMS", ("CNAS-PEST-01",)).eligible_rig_ids, ("RIG-1",))
        self.posting.clear_tombstone("CHEM-LCMS", "RIG-2", new_gen_id="gen-1c")
        self.assertEqual(self.posting.query_eligible_rigs("CHEM-LCMS", ("CNAS-PEST-01",)).eligible_rig_ids, ("RIG-1", "RIG-2"))

    def test_policy_hash_change_invalidates_posting_cache(self) -> None:
        """Changing policy hash clears cache and produces a fresh cache_key."""
        r1 = self.posting.query_eligible_rigs("METAL-ICP", ("CNAS-HEAVY-01",))
        self.assertFalse(r1.cache_hit)
        r2 = self.posting.query_eligible_rigs("METAL-ICP", ("CNAS-HEAVY-01",))
        self.assertTrue(r2.cache_hit)
        self.posting.set_policy_hash(sha256_canonical({"rrf_k": 30}))
        r3 = self.posting.query_eligible_rigs("METAL-ICP", ("CNAS-HEAVY-01",))
        self.assertFalse(r3.cache_hit)
        self.assertNotEqual(r1.cache_key, r3.cache_key)

    def test_unknown_cert_or_shard_returns_zero_bitmask(self) -> None:
        """Missing cert or unknown shard yields empty rig tuple with bitmask=0."""
        res_cert = self.posting.query_eligible_rigs("CHEM-LCMS", ("NON-EXISTENT-CERT",))
        self.assertEqual(res_cert.eligible_mask, 0)
        self.assertEqual(res_cert.eligible_rig_ids, ())
        res_shard = self.posting.query_eligible_rigs("UNKNOWN-SHARD", ("CNAS-PEST-01",))
        self.assertEqual(res_shard.eligible_rig_ids, ())

    def test_initial_tombstoned_set_applied_during_build(self) -> None:
        """Passing tombstoned_rigs to build_index masks them out immediately."""
        self.posting.build_index(self.records, gen_id="gen-1", tombstoned_rigs={"RIG-1"})
        res = self.posting.query_eligible_rigs("CHEM-LCMS", ("CNAS-PEST-01",))
        self.assertEqual(res.eligible_rig_ids, ("RIG-2",))


if __name__ == "__main__":
    unittest.main()
