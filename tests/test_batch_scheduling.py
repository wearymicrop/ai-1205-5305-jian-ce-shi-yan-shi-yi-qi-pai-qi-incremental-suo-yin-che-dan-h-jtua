"""Tests for cohort batch scheduling: full slot recall, collision-free allocation,
urgent-vs-optimal strategy trade-off, WAL persistence, snapshot sync, and exact
machine-hour reconciliation plus concurrency safety."""

from __future__ import annotations

import io
import json
import tempfile
import threading
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from lab_rig_index.assay_slot_planner import (
    AssayRequest,
    AssaySlotPlannerService,
    BatchOrder,
    STRATEGY_BATCH_OPTIMAL,
    STRATEGY_URGENT_FIRST,
    verify_assignments_disjoint,
)
from lab_rig_index.bench_gen_pointer import BenchGenPointerService
from lab_rig_index.cert_shard_posting import CertShardPostingService
from lab_rig_index.cli import LabIndexWorkspace, main as cli_main
from lab_rig_index.core import BookingOverlapError, GenerationSnapshotStore
from lab_rig_index.rig_calendar_ingest import RigCalendarIngestService
from lab_rig_index.rig_calendar_ingest.contracts import TimeSlotInterval
from lab_rig_index.server import handle_split_route

REPO_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_BATCH_FILE = REPO_ROOT / "sample_data" / "batch_requests.json"


class TestBatchAllocation(unittest.TestCase):
    """Pure planner-level batch recall and allocation invariants."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = GenerationSnapshotStore(Path(self.tmp.name) / "batch_planner.db")
        self.ptr = BenchGenPointerService(self.store)
        self.ptr.advance_generation("gen-1", {"init": True}, expected_active_gen_id="")
        self.ingest = RigCalendarIngestService()
        # One certified rig with two segments each exactly wide enough for one 60m job.
        batch = self.ingest.ingest_rigs(
            [
                {
                    "rig_id": "RIG-SEG",
                    "shard_id": "SH",
                    "certs": ["CNAS-BATCH-01"],
                    "free_intervals": [
                        {"start": 0, "end": 60},
                        {"start": 120, "end": 180},
                    ],
                    "pass_log_odds": 2.0,
                    "exposure_rank": 1,
                },
                {
                    "rig_id": "RIG-WIDE",
                    "shard_id": "SH",
                    "certs": ["CNAS-BATCH-01"],
                    "free_intervals": [{"start": 0, "end": 1440}],
                    "pass_log_odds": 1.5,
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

    def _use_tight_seg_only_index(self) -> None:
        """Restrict the shard index to the single two-segment rig for precise
        first-segment-vs-later-segment assertions."""
        self.posting.build_index(
            {"RIG-SEG": self.records["RIG-SEG"]}, gen_id="gen-1"
        )

    def _orders_two_tight(self) -> list[BatchOrder]:
        return [
            BatchOrder("ORD-1", "SH", ("CNAS-BATCH-01",), 0, 180, 60),
            BatchOrder("ORD-2", "SH", ("CNAS-BATCH-01",), 0, 180, 60),
        ]

    def test_single_plan_recalls_all_sufficient_segments_not_only_first_window(self) -> None:
        """The existing plan entry emits one ranked slot per recalled segment."""
        req = AssayRequest("REQ-MULTI", "SH", ("CNAS-BATCH-01",), 0, 180, 60)
        result = self.planner.plan_request(req, self.records)
        self.assertEqual(result.status, "PLANNED")
        seg_starts = sorted(
            s.start_min for s in result.ranked_slots if s.rig_id == "RIG-SEG"
        )
        self.assertEqual(seg_starts, [0, 120])

    def test_optimal_batch_uses_later_segment_for_second_order_zero_rejection(self) -> None:
        """Headline scenario: after the first segment is claimed, the second order is
        routed to the later sufficient segment instead of being rejected/double-booked."""
        self._use_tight_seg_only_index()
        plan = self.planner.plan_batch(
            self._orders_two_tight(), self.records, strategy=STRATEGY_BATCH_OPTIMAL, batch_id="B-SEG"
        )
        self.assertEqual(plan.status, "ALL_ACCEPTED")
        self.assertEqual(plan.rejected, ())
        self.assertEqual(len(plan.assignments), 2)
        self.assertEqual(plan.overlap_violations, ())

        by_id = {a.request_id: a for a in plan.assignments}
        self.assertEqual(
            (by_id["ORD-1"].rig_id, by_id["ORD-1"].start_min, by_id["ORD-1"].end_min),
            ("RIG-SEG", 0, 60),
        )
        # The yielded rank is exactly the second recalled segment.
        self.assertEqual(
            (by_id["ORD-2"].rig_id, by_id["ORD-2"].start_min, by_id["ORD-2"].end_min),
            ("RIG-SEG", 120, 180),
        )
        self.assertEqual(by_id["ORD-2"].score_rank, 2)

        self.assertEqual(verify_assignments_disjoint(plan.assignments), ())
        # Explicit half-open disjointness on the shared rig.
        self.assertTrue(
            by_id["ORD-1"].end_min <= by_id["ORD-2"].start_min
            or by_id["ORD-2"].end_min <= by_id["ORD-1"].start_min
        )
        self.assertEqual(plan.gen_id, "gen-1")

    def test_batch_assignments_never_overlap_same_rig_even_with_packing(self) -> None:
        """Eight identical orders over one long rig segment pack adjacently with no overlap."""
        orders = [
            BatchOrder(f"PACK-{i}", "SH", ("CNAS-BATCH-01",), 0, 480, 60)
            for i in range(8)
        ]
        # Restrict to the tight rig only by querying a shard that only it serves? Both
        # rigs share the shard; assert global disjointness regardless of distribution.
        plan = self.planner.plan_batch(orders, self.records, strategy=STRATEGY_BATCH_OPTIMAL)
        self.assertEqual(plan.overlap_violations, ())
        self.assertEqual(len(plan.assignments), 8)
        self.assertEqual(verify_assignments_disjoint(plan.assignments), ())
        for rig_id in {a.rig_id for a in plan.assignments}:
            items = sorted(
                (a for a in plan.assignments if a.rig_id == rig_id),
                key=lambda a: a.start_min,
            )
            for prev, nxt in zip(items, items[1:]):
                self.assertLessEqual(prev.end_min, nxt.start_min)

    def test_capacity_exhaustion_rejects_excess_order_without_overlap(self) -> None:
        """Only two exact slots exist on RIG-SEG; a third order is rejected, not overbooked."""
        self._use_tight_seg_only_index()
        orders = self._orders_two_tight() + [
            BatchOrder("ORD-3", "SH", ("CNAS-BATCH-01",), 0, 180, 60)
        ]
        plan = self.planner.plan_batch(orders, self.records, strategy=STRATEGY_BATCH_OPTIMAL)
        self.assertEqual(plan.status, "PARTIAL")
        self.assertEqual(plan.accepted_count, 2)
        self.assertEqual(plan.rejected_count, 1)
        self.assertEqual(plan.rejected[0].request_id, "ORD-3")
        self.assertEqual(plan.rejected[0].reason_code, "BATCH_CAPACITY_EXHAUSTED")
        self.assertEqual(plan.overlap_violations, ())

    def test_urgent_first_claims_early_window_for_urgent_order(self) -> None:
        """Urgent order processed first receives the earliest segment; the other takes the later."""
        self._use_tight_seg_only_index()
        orders = [
            BatchOrder("URG", "SH", ("CNAS-BATCH-01",), 0, 180, 60, urgent=True, priority=10),
            BatchOrder("NORMAL", "SH", ("CNAS-BATCH-01",), 0, 180, 60),
        ]
        plan = self.planner.plan_batch(
            orders, self.records, strategy=STRATEGY_URGENT_FIRST, batch_id="B-URG"
        )
        self.assertEqual(plan.status, "ALL_ACCEPTED")
        by_id = {a.request_id: a for a in plan.assignments}
        self.assertEqual((by_id["URG"].start_min, by_id["URG"].end_min), (0, 60))
        self.assertTrue(by_id["URG"].urgent)
        self.assertEqual((by_id["NORMAL"].start_min, by_id["NORMAL"].end_min), (120, 180))
        self.assertEqual(plan.overlap_violations, ())

    def test_urgent_first_priority_tier_rejects_low_priority_when_capacity_tight(self) -> None:
        """Under URGENT_FIRST the highest-priority orders win the scarce early slots."""
        self._use_tight_seg_only_index()
        orders = [
            BatchOrder("U-HIGH", "SH", ("CNAS-BATCH-01",), 0, 180, 60, urgent=True, priority=10),
            BatchOrder("P-MID", "SH", ("CNAS-BATCH-01",), 0, 180, 60, priority=5),
            BatchOrder("N-LOW", "SH", ("CNAS-BATCH-01",), 0, 180, 60),
        ]
        plan = self.planner.plan_batch(orders, self.records, strategy=STRATEGY_URGENT_FIRST)
        self.assertEqual(plan.status, "PARTIAL")
        assigned = {a.request_id: (a.start_min, a.end_min) for a in plan.assignments}
        self.assertEqual(assigned["U-HIGH"], (0, 60))
        self.assertEqual(assigned["P-MID"], (120, 180))
        self.assertEqual([r.request_id for r in plan.rejected], ["N-LOW"])
        self.assertEqual(plan.overlap_violations, ())

    def test_existing_persisted_booking_is_respected_as_occupancy(self) -> None:
        """Already-booked intervals shrink recall; new placements never overlap them."""
        records = self.ingest.ingest_rigs(
            [
                {
                    "rig_id": "RIG-OCC",
                    "shard_id": "SH",
                    "certs": ["CNAS-BATCH-01"],
                    "free_intervals": [{"start": 0, "end": 300}],
                }
            ]
        ).records
        self.posting.build_index(records, gen_id="gen-1")
        existing = [
            {
                "booking_id": "BK-EXIST",
                "rig_id": "RIG-OCC",
                "status": "ACTIVE",
                "start_min": 60,
                "end_min": 120,
            }
        ]
        orders = [
            BatchOrder("OCC-1", "SH", ("CNAS-BATCH-01",), 0, 300, 60),
            BatchOrder("OCC-2", "SH", ("CNAS-BATCH-01",), 0, 300, 60),
        ]
        plan = self.planner.plan_batch(
            orders, records, strategy=STRATEGY_BATCH_OPTIMAL, existing_bookings=existing
        )
        self.assertEqual(plan.status, "ALL_ACCEPTED")
        intervals = sorted((a.start_min, a.end_min) for a in plan.assignments)
        self.assertEqual(intervals, [(0, 60), (120, 180)])
        for a in plan.assignments:
            self.assertFalse(
                max(a.start_min, 60) < min(a.end_min, 120),
                "new booking overlaps existing ACTIVE booking",
            )

    def test_no_eligible_cert_returns_explicit_rejections(self) -> None:
        orders = [BatchOrder("NO-CERT", "SH", ("CNAS-MISSING",), 0, 180, 60)]
        plan = self.planner.plan_batch(orders, self.records)
        self.assertEqual(plan.status, "ALL_REJECTED")
        self.assertEqual(plan.assignments, ())
        self.assertEqual(plan.rejected[0].reason_code, "NO_ELIGIBLE_SLOTS")

    def test_unknown_strategy_raises(self) -> None:
        with self.assertRaises(ValueError):
            self.planner.plan_batch(self._orders_two_tight(), self.records, strategy="ROUND_ROBIN")

    def test_plan_batch_accepts_existing_assay_request_objects(self) -> None:
        """The batch entry also consumes the existing AssayRequest contract directly."""
        self._use_tight_seg_only_index()
        requests = [
            AssayRequest("AR-1", "SH", ("CNAS-BATCH-01",), 0, 180, 60),
            AssayRequest("AR-2", "SH", ("CNAS-BATCH-01",), 0, 180, 60),
        ]
        plan = self.planner.plan_batch(requests, self.records)
        self.assertEqual(plan.status, "ALL_ACCEPTED")
        placed = sorted((a.request_id, a.start_min) for a in plan.assignments)
        self.assertEqual(placed, [("AR-1", 0), ("AR-2", 120)])

    def test_occupied_map_reads_sqlite_rows(self) -> None:
        import sqlite3

        from lab_rig_index.assay_slot_planner.batch import build_blocking_occupied_map

        conn = sqlite3.connect(":memory:")
        conn.row_factory = sqlite3.Row
        conn.execute("CREATE TABLE b (rig_id TEXT, start_min INTEGER, end_min INTEGER, status TEXT)")
        conn.execute(
            "INSERT INTO b VALUES ('R1', 60, 120, 'ACTIVE'), ('R1', 120, 180, 'REAPED_RECLAIMED')"
        )
        rows = conn.execute("SELECT * FROM b").fetchall()
        occupied = build_blocking_occupied_map(rows)
        self.assertEqual(occupied["R1"], [TimeSlotInterval(60, 120)])
        conn.close()

    def test_verify_disjoint_helper_detects_overlap(self) -> None:
        from lab_rig_index.assay_slot_planner.batch import BatchAssignment

        overlapping = (
            BatchAssignment("A", "R1", "SH", "C", 0, 60, 60, 1.0, 0.5, 1, STRATEGY_BATCH_OPTIMAL),
            BatchAssignment("B", "R1", "SH", "C", 30, 90, 60, 1.0, 0.5, 1, STRATEGY_BATCH_OPTIMAL),
        )
        violations = verify_assignments_disjoint(overlapping)
        self.assertEqual(len(violations), 1)
        self.assertIn("BOOKING_OVERLAP", violations[0])


class TestBatchPersistenceReconciliation(unittest.TestCase):
    """Workspace-level persistence, snapshot sync, audit parity, CLI and HTTP wiring."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp.name) / "batch_ws.db"
        self.snap_dir = Path(self.tmp.name) / "snaps"
        self.ws = LabIndexWorkspace(db_path=self.db_path, snapshot_dir=self.snap_dir)
        self.sample_doc = json.loads(SAMPLE_BATCH_FILE.read_text(encoding="utf-8"))

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _sample_requests(self) -> list[dict]:
        return list(self.sample_doc["requests"])

    def test_persisted_batch_syncs_bookings_records_snapshot_and_reconciles(self) -> None:
        receipt = self.ws.schedule_batch(
            self._sample_requests(),
            batch_id="TEST-BATCH-01",
            strategy=STRATEGY_BATCH_OPTIMAL,
            new_gen_id="gen-batch-test",
            audit_id="AUD-BATCH-TEST",
        )
        self.assertTrue(receipt.persisted)
        self.assertEqual(receipt.plan.status, "ALL_ACCEPTED")
        self.assertEqual(receipt.plan.accepted_count, 5)
        self.assertEqual(len(receipt.booking_ids), 5)
        self.assertEqual(receipt.gen_id, "gen-batch-test")

        # Booking rows landed in SQLite WAL with ACTIVE status and exact intervals.
        rows = self.ws.store.list_bookings()
        batch_rows = {r["booking_id"]: r for r in rows if r["booking_id"].startswith("BK-TEST-BATCH-01-")}
        self.assertEqual(len(batch_rows), 5)
        for row in batch_rows.values():
            self.assertEqual(row["status"], "ACTIVE")
            self.assertLess(row["start_min"], row["end_min"])
            self.assertEqual(row["gen_id"], "gen-batch-test")

        # In-memory remaining machine hours were reduced exactly by batch minutes.
        recon = receipt.reconciliation
        self.assertIsNotNone(recon)
        self.assertTrue(recon.reconciled, recon.diagnostics)
        self.assertEqual(recon.booked_minutes_total, 420)
        self.assertEqual(recon.free_before_total - recon.booked_minutes_total, recon.free_after_total)
        for rig in recon.per_rig:
            self.assertTrue(rig.balanced, f"{rig.rig_id} unbalanced: {rig}")
            self.assertEqual(
                self.ws.current_records[rig.rig_id].total_free_minutes, rig.free_after_minutes
            )

        # Generation pointer + atomic JSON snapshot carry the same remaining hours.
        self.assertEqual(self.ws.gen_pointer.current_gen_id(), "gen-batch-test")
        parity = self.ws.gen_pointer.verify_parity()
        self.assertTrue(parity.parity_ok, parity)
        snapshot = self.ws.gen_pointer.load_active_snapshot()
        self.assertEqual(
            snapshot["free_minutes_by_rig"],
            {rid: rec.total_free_minutes for rid, rec in sorted(self.ws.current_records.items())},
        )
        self.assertEqual(snapshot["batch_schedule"]["batch_id"], "TEST-BATCH-01")

        # Full machine-hour conservation audit is exactly balanced and pointer parity holds.
        self.assertIsNotNone(receipt.conservation)
        self.assertTrue(receipt.conservation.conserved)
        self.assertTrue(receipt.conservation.pointer_parity_ok)
        self.assertEqual(
            receipt.conservation.total_initial_minutes,
            receipt.conservation.total_accounted_minutes,
        )
        self.assertTrue(recon.conservation_conserved)
        self.assertTrue(recon.pointer_parity_ok)

        # A fresh audit after the fact still closes the books.
        again = self.ws.snapshot_audit.verify_conservation(
            "AUD-BATCH-RECHECK", self.ws.initial_records, self.ws.current_records, self.ws.initial_bookings
        )
        self.assertTrue(again.conserved)
        self.assertTrue(again.pointer_parity_ok)

        # Every persisted batch interval is disjoint per rig.
        for rig_id in {r["rig_id"] for r in batch_rows.values()}:
            ivs = sorted(
                ((r["start_min"], r["end_min"]) for r in batch_rows.values() if r["rig_id"] == rig_id)
            )
            for prev, nxt in zip(ivs, ivs[1:]):
                self.assertLessEqual(prev[1], nxt[0])

    def test_dry_run_plans_without_persisting_or_advancing_generation(self) -> None:
        before_gen = self.ws.gen_pointer.current_gen_id()
        receipt = self.ws.schedule_batch(
            self._sample_requests()[:2], batch_id="DRY-BATCH", persist=False
        )
        self.assertFalse(receipt.persisted)
        self.assertEqual(receipt.booking_ids, ())
        self.assertIsNone(receipt.reconciliation)
        self.assertEqual(self.ws.gen_pointer.current_gen_id(), before_gen)
        self.assertEqual(
            len([b for b in self.ws.store.list_bookings() if str(b["booking_id"]).startswith("BK-DRY-BATCH-")]),
            0,
        )
        # Records untouched by a dry run.
        self.assertEqual(
            self.ws.current_records["RIG-LCMS-02"].total_free_minutes, 720
        )

    def test_store_overlap_guard_blocks_double_booking_and_rolls_back(self) -> None:
        self.ws.store.commit_batch_bookings(
            [
                {
                    "booking_id": "BK-GUARD-1",
                    "rig_id": "RIG-GUARD",
                    "shard_id": "SH",
                    "assay_code": "C1",
                    "start": 0,
                    "end": 60,
                    "status": "ACTIVE",
                }
            ],
            gen_id="gen-0001",
        )
        # Overlap with a persisted booking -> BOOKING_OVERLAP, whole tx rolls back.
        with self.assertRaises(BookingOverlapError) as ctx:
            self.ws.store.commit_batch_bookings(
                [
                    {
                        "booking_id": "BK-GUARD-2",
                        "rig_id": "RIG-GUARD",
                        "shard_id": "SH",
                        "assay_code": "C1",
                        "start": 30,
                        "end": 90,
                        "status": "ACTIVE",
                    }
                ],
                gen_id="gen-0001",
            )
        self.assertEqual(ctx.exception.reason_code, "BOOKING_OVERLAP")
        self.assertEqual(
            len(self.ws.store.list_bookings(rig_id="RIG-GUARD")), 1
        )

        # Same-batch overlap is rejected atomically on a fresh rig.
        with self.assertRaises(BookingOverlapError):
            self.ws.store.commit_batch_bookings(
                [
                    {"booking_id": "BK-SAME-1", "rig_id": "RIG-SAME", "shard_id": "SH",
                     "assay_code": "C1", "start": 0, "end": 60},
                    {"booking_id": "BK-SAME-2", "rig_id": "RIG-SAME", "shard_id": "SH",
                     "assay_code": "C1", "start": 45, "end": 105},
                ],
                gen_id="gen-0001",
            )
        self.assertEqual(self.ws.store.list_bookings(rig_id="RIG-SAME"), [])

        # Adjacent half-open intervals [0,60) and [60,120) are allowed.
        ids = self.ws.store.commit_batch_bookings(
            [
                {"booking_id": "BK-ADJ-1", "rig_id": "RIG-ADJ", "shard_id": "SH",
                 "assay_code": "C1", "start": 0, "end": 60},
                {"booking_id": "BK-ADJ-2", "rig_id": "RIG-ADJ", "shard_id": "SH",
                 "assay_code": "C1", "start": 60, "end": 120},
            ],
            gen_id="gen-0001",
        )
        self.assertEqual(len(ids), 2)

    def test_concurrent_batch_calls_never_overbook_same_rig(self) -> None:
        """8 concurrent single-order batches target RIG-PCR-01's 300-minute segment
        (exactly five 60m slots).  The workspace lock + WAL guard guarantee disjoint
        persisted intervals; excess orders are rejected rather than double-booked."""
        target_rig = "RIG-PCR-01"
        results: list[dict] = []
        errors: list[BaseException] = []
        barrier = threading.Barrier(8)

        def worker(index: int) -> None:
            try:
                barrier.wait(timeout=10)
                receipt = self.ws.schedule_batch(
                    [
                        {
                            "request_id": f"CONC-REQ-{index}",
                            "shard_id": "MICRO-PCR",
                            "required_certs": ["CNAS-BIO-09"],
                            "window_start": 90,
                            "window_end": 390,
                            "duration_minutes": 60,
                        }
                    ],
                    batch_id=f"CONC-BATCH-{index:02d}",
                )
                results.append(receipt.to_json_dict())
            except BaseException as exc:  # noqa: BLE001 - collect for assertions
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)
        self.assertEqual(errors, [], [repr(e) for e in errors])
        self.assertEqual(len(results), 8)

        accepted = [a for r in results for a in r["assignments"]]
        rejected = [x for r in results for x in r["rejected"]]
        # Exactly five 60-minute slots exist in [90,390).
        self.assertEqual(len(accepted), 5)
        self.assertEqual(len(rejected), 3)
        self.assertTrue(all(r["reconciliation"]["reconciled"] for r in results))

        persisted = self.ws.store.list_bookings(rig_id=target_rig, status="ACTIVE")
        conc_rows = [b for b in persisted if str(b["booking_id"]).startswith("BK-CONC-BATCH-")]
        self.assertEqual(len(conc_rows), 5)
        ivs = sorted((int(b["start_min"]), int(b["end_min"])) for b in conc_rows)
        self.assertEqual(ivs, [(90, 150), (150, 210), (210, 270), (270, 330), (330, 390)])
        for prev, nxt in zip(ivs, ivs[1:]):
            self.assertLessEqual(prev[1], nxt[0])

        audit = self.ws.snapshot_audit.verify_conservation(
            "AUD-CONC", self.ws.initial_records, self.ws.current_records, self.ws.initial_bookings
        )
        self.assertTrue(audit.conserved, audit.diagnostics)
        self.assertTrue(audit.pointer_parity_ok)

    def test_http_batch_route_and_existing_schedule_entry_accept_cohorts(self) -> None:
        status, body = handle_split_route(
            self.ws,
            "POST",
            "/api/planner/batch",
            {"batch_id": "HTTP-BATCH-1", "requests": self._sample_requests()},
        )
        self.assertEqual(status, 200)
        self.assertEqual(body["status"], "ALL_ACCEPTED")
        self.assertEqual(body["accepted_count"], 5)
        self.assertTrue(body["reconciliation"]["reconciled"])
        self.assertTrue(body["conservation"]["conserved"])

        # Empty cohort is a explicit 400 rather than a server error.
        bad_status, bad_body = handle_split_route(
            self.ws, "POST", "/api/planner/batch", {"requests": []}
        )
        self.assertEqual(bad_status, 400)
        self.assertEqual(bad_body["code"], "INVALID_PAYLOAD")

        # The existing /api/planner/schedule entry transparently accepts a cohort too.
        status2, body2 = handle_split_route(
            self.ws,
            "POST",
            "/api/planner/schedule",
            {
                "batch_id": "HTTP-SCHED-BATCH",
                "requests": [
                    {
                        "request_id": "HTTP-COHORT-1",
                        "shard_id": "METAL-ICP",
                        "required_certs": ["CNAS-HEAVY-01", "CMA-ROHS-03"],
                        "window_start": 180,
                        "window_end": 480,
                        "duration_minutes": 90,
                    }
                ],
            },
        )
        self.assertEqual(status2, 200)
        self.assertEqual(body2["status"], "ALL_ACCEPTED")
        self.assertTrue(body2["reconciliation"]["reconciled"])

        # A plain single-request schedule payload still uses the original planner path.
        status3, body3 = handle_split_route(
            self.ws,
            "POST",
            "/api/planner/schedule",
            {
                "request_id": "HTTP-SINGLE",
                "shard_id": "CHEM-LCMS",
                "required_certs": ["CNAS-PEST-01"],
                "window_start": 60,
                "window_end": 120,
                "duration_minutes": 30,
            },
        )
        self.assertEqual(status3, 200)
        self.assertEqual(body3["status"], "PLANNED")
        self.assertTrue(body3["ranked_slots"])

    def test_http_overlap_conflict_returns_409(self) -> None:
        """A BOOKING_OVERLAP raised by the commit guard maps to HTTP 409 via the router."""
        def _raising(*_args, **_kwargs):
            raise BookingOverlapError(
                "BK-CONFLICT", "RIG-X", "Booking BK-CONFLICT overlaps persisted booking on RIG-X"
            )

        self.ws.schedule_batch = _raising  # type: ignore[method-assign]
        status, body = handle_split_route(
            self.ws,
            "POST",
            "/api/planner/batch",
            {"batch_id": "HTTP-CONFLICT", "requests": self._sample_requests()[:1]},
        )
        self.assertEqual(status, 409)
        self.assertEqual(body["code"], "BOOKING_OVERLAP")
        self.assertIn("RIG-X", body["error"])

    def test_cli_batch_subcommand_emits_reconciled_json(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(
                [
                    "--db-path", str(self.db_path),
                    "--snapshot-dir", str(self.snap_dir),
                    "batch",
                    "--input", str(SAMPLE_BATCH_FILE),
                    "--batch-id", "CLI-BATCH-1",
                    "--new-gen", "gen-cli-batch",
                ]
            )
        self.assertEqual(rc, 0)
        payload = json.loads(buf.getvalue())
        self.assertEqual(payload["mode"] if "mode" in payload else payload["batch_id"], "CLI-BATCH-1")
        self.assertEqual(payload["status"], "ALL_ACCEPTED")
        self.assertEqual(payload["accepted_count"], 5)
        self.assertTrue(payload["reconciliation"]["reconciled"])
        self.assertTrue(payload["conservation"]["conserved"])
        self.assertEqual(payload["gen_id"], "gen-cli-batch")

    def test_cli_plan_with_input_accepts_cohort(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(
                [
                    "--db-path", str(self.db_path),
                    "--snapshot-dir", str(self.snap_dir),
                    "plan",
                    "--input", str(SAMPLE_BATCH_FILE),
                ]
            )
        self.assertEqual(rc, 0)
        payload = json.loads(buf.getvalue())
        # Batch projection carries assignments/reconciliation instead of ranked_slots.
        self.assertIn("assignments", payload)
        self.assertIn("reconciliation", payload)
        self.assertEqual(payload["accepted_count"], 5)
        self.assertTrue(payload["reconciliation"]["reconciled"])

    def test_sample_batch_file_is_valid_and_covers_all_orders(self) -> None:
        self.assertEqual(self.sample_doc["strategy"], STRATEGY_BATCH_OPTIMAL)
        self.assertGreaterEqual(len(self.sample_doc["requests"]), 3)
        for req in self.sample_doc["requests"]:
            self.assertLess(req["duration_minutes"], req["window_end"] - req["window_start"])


if __name__ == "__main__":
    unittest.main()
