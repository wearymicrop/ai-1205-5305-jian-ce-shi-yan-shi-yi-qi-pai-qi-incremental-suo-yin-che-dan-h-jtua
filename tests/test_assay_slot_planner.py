"""Unit tests for assay_slot_planner subpackage."""

from __future__ import annotations

import decimal
import math
import tempfile
import unittest
from pathlib import Path

from lab_rig_index.assay_slot_planner import (
    AssayRequest,
    AssaySlotPlannerService,
    CandidateSlot,
    PlanEvalCase,
)
from lab_rig_index.bench_gen_pointer import BenchGenPointerService
from lab_rig_index.cert_shard_posting import CertShardPostingService
from lab_rig_index.core import GenerationSnapshotStore
from lab_rig_index.rig_calendar_ingest import RigCalendarIngestService


class TestAssaySlotPlanner(unittest.TestCase):
    """Tests for LogSumExp stability, IPS scale invariance, batch invariance, and empty safety."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = GenerationSnapshotStore(Path(self.tmp.name) / "planner.db")
        self.ptr = BenchGenPointerService(self.store)
        self.ptr.advance_generation("gen-1", {"init": True}, expected_active_gen_id="")
        self.ingest = RigCalendarIngestService()
        batch = self.ingest.ingest_rigs(
            [
                {
                    "rig_id": "RIG-FRONT",
                    "shard_id": "CHEM-LCMS",
                    "certs": ["CNAS-PEST-01"],
                    "free_intervals": [{"start": 120, "end": 300}],
                    "pass_log_odds": 2.0,
                    "exposure_rank": 1,
                },
                {
                    "rig_id": "RIG-TAIL",
                    "shard_id": "CHEM-LCMS",
                    "certs": ["CNAS-PEST-01", "CMA-ADD-05"],
                    "free_intervals": [{"start": 120, "end": 420}],
                    "pass_log_odds": 3.0,
                    "exposure_rank": 9,
                },
            ]
        )
        self.records = batch.records
        self.posting = CertShardPostingService(gen_pointer=self.ptr)
        self.posting.build_index(self.records, gen_id="gen-1")
        self.planner = AssaySlotPlannerService(self.posting, self.ingest, gen_pointer=self.ptr)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_extreme_logits_logsumexp_and_decimal_parity(self) -> None:
        """LogSumExp and Softmax under +/-500 logits match Decimal oracle without NaN/Inf."""
        logits = [500.0, 499.0, -500.0, 0.0]
        res = self.planner.stabilize_logits(logits)
        lse = res["logsumexp"]
        probs = res["probabilities"]
        self.assertTrue(math.isfinite(lse))
        self.assertAlmostEqual(sum(probs), 1.0, places=6)

        with decimal.localcontext() as ctx:
            ctx.prec = 80
            d_vals = [decimal.Decimal(str(x)) for x in logits]
            peak = max(d_vals)
            ref = float(peak + sum((v - peak).exp() for v in d_vals).ln())
        self.assertLess(abs(lse - ref), 1e-6)

    def test_channel_scale_invariance_and_ips_tail_lift(self) -> None:
        """Scaling cert_fit by 100x preserves fused order and IPS boosts tail quality rig."""
        req = AssayRequest("REQ-1", "CHEM-LCMS", ("CNAS-PEST-01",), 120, 360, 60)
        base = self.planner.plan_request(req, self.records, cert_score_scale=1.0)
        scaled = self.planner.plan_request(req, self.records, cert_score_scale=100.0)
        self.assertEqual([s.rig_id for s in base.ranked_slots], [s.rig_id for s in scaled.ranked_slots])
        self.assertEqual([s.selection_prob for s in base.ranked_slots], [s.selection_prob for s in scaled.ranked_slots])
        self.assertEqual(base.ranked_slots[0].rig_id, "RIG-TAIL")

    def test_batch_invariance_single_vs_heterogeneous_padded_batch(self) -> None:
        """Scoring batch=1 matches batch=8 with padded invalid slots within 1e-6."""
        cands_target = [
            CandidateSlot("RIG-A", 60, 120, 75.0, 0.9, 2.2, 2, is_valid=True),
            CandidateSlot("RIG-B", 120, 180, 60.0, 0.7, 1.8, 5, is_valid=True),
        ]
        padded_target = cands_target + [
            CandidateSlot("PAD-1", 0, 0, 9999.0, 1.0, 99.0, 1, is_valid=False),
            CandidateSlot("PAD-2", 0, 0, -9999.0, 0.0, -99.0, 1, is_valid=False),
        ]
        single_res = self.planner.score_candidates("REQ-TARGET", "gen-1", cands_target)

        batch_items = [("REQ-TARGET", "gen-1", padded_target)]
        for i in range(7):
            batch_items.append(
                (
                    f"REQ-OTHER-{i}",
                    "gen-1",
                    [
                        CandidateSlot(f"RIG-X{i}", 60, 120, 10.0 * (i + 1), 0.3, 0.5, i + 1, is_valid=True),
                        CandidateSlot("PAD-X", 0, 0, 0.0, 0.0, 0.0, 1, is_valid=False),
                    ],
                )
            )
        batch_res = self.planner.score_batch(batch_items)
        for s1, s2 in zip(single_res.ranked_slots, batch_res[0].ranked_slots):
            self.assertEqual(s1.rig_id, s2.rig_id)
            self.assertLess(abs(s1.fused_logit - s2.fused_logit), 1e-6)
            self.assertLess(abs(s1.selection_prob - s2.selection_prob), 1e-6)

    def test_no_eligible_slots_returns_explicit_status(self) -> None:
        """Zero eligible slots returns NO_ELIGIBLE_SLOTS without exception."""
        req = AssayRequest("REQ-NONE", "CHEM-LCMS", ("NON-EXISTENT-CERT",), 120, 360, 60)
        res = self.planner.plan_request(req, self.records)
        self.assertEqual(res.status, "NO_ELIGIBLE_SLOTS")
        self.assertEqual(res.ranked_slots, ())
        self.assertIn("NO_ELIGIBLE_SLOTS", res.diagnostics)

    def test_offline_evaluation_handles_empty_positives_without_div_zero(self) -> None:
        """Empty positive queries emit EMPTY_POSITIVES and avoid ZeroDivisionError."""
        cases = [
            PlanEvalCase("Q1", ("RIG-FRONT", "RIG-TAIL"), ()),
            PlanEvalCase("Q2", ("RIG-TAIL", "RIG-FRONT"), ("RIG-TAIL",)),
        ]
        rep = self.planner.evaluate_offline(cases, k=3)
        self.assertEqual(rep.total_queries, 2)
        self.assertEqual(rep.evaluated_queries, 1)
        self.assertEqual(rep.empty_positive_queries, 1)
        self.assertEqual(rep.per_query_status["Q1"], "EMPTY_POSITIVES")
        self.assertAlmostEqual(rep.mean_mrr, 1.0, places=6)

    def test_masked_softmax_zeroes_out_invalid_positions(self) -> None:
        """Masked padding positions receive exact 0.0 probability while valid positions sum to 1.0."""
        res = self.planner.stabilize_logits([10.0, 500.0, 12.0], mask=[True, False, True])
        probs = res["probabilities"]
        self.assertEqual(probs[1], 0.0)
        self.assertAlmostEqual(probs[0] + probs[2], 1.0, places=6)


if __name__ == "__main__":
    unittest.main()
