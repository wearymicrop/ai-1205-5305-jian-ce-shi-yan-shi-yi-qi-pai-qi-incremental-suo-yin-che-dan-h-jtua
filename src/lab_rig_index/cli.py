"""Structured JSON CLI for lab_rig_index incremental scheduling and drift rollback."""

from __future__ import annotations

import argparse
import json
import os
import tempfile
import threading
from dataclasses import asdict
from pathlib import Path
from typing import Any

from lab_rig_index.assay_slot_planner import AssayRequest, AssaySlotPlannerService, PlanEvalCase
from lab_rig_index.assay_slot_planner.batch import STRATEGY_BATCH_OPTIMAL, STRATEGY_URGENT_FIRST
from lab_rig_index.batch_scheduling import BatchScheduleService
from lab_rig_index.bench_gen_pointer import BenchGenPointerService, StaleGenerationError
from lab_rig_index.calib_drift_rollback import CalibDriftRollbackService, CalibrationAlert
from lab_rig_index.cert_shard_posting import CertShardPostingService
from lab_rig_index.core import GenerationSnapshotStore, LabIndexError, read_lab_policy
from lab_rig_index.dead_booking_reaper import DeadBookingReaperService
from lab_rig_index.lab_snapshot_audit import LabSnapshotAuditService
from lab_rig_index.rig_calendar_ingest import RigCalendarIngestService


def _sample_dir() -> Path:
    return Path(__file__).resolve().parents[2] / "sample_data"


def _default_wal_db() -> Path:
    env = os.environ.get("LAB_WAL_DB")
    return Path(env) if env else (Path(tempfile.gettempdir()) / "lab_rig_index_cli.db")


def _load_json_file(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


class LabIndexWorkspace:
    """Bundled 7-module lab scheduling workspace bound to WAL DB and atomic snapshots."""

    def __init__(
        self,
        db_path: str | Path,
        snapshot_dir: str | Path | None = None,
        policy_file: str | Path | None = None,
        sample_dir: str | Path | None = None,
    ) -> None:
        self.policy = read_lab_policy(policy_file)
        self.store = GenerationSnapshotStore(db_path=db_path, snapshot_dir=snapshot_dir)
        self.data_dir = Path(sample_dir) if sample_dir else _sample_dir()

        self.calendar_ingest = RigCalendarIngestService(policy=self.policy)
        self.gen_pointer = BenchGenPointerService(
            store=self.store,
            schema_version=str(self.policy.get("schema_version", "lab-rig-idx-2026.12")),
        )
        self.shard_posting = CertShardPostingService(gen_pointer=self.gen_pointer, policy=self.policy)
        self.drift_rollback = CalibDriftRollbackService(
            store=self.store,
            gen_pointer=self.gen_pointer,
            shard_posting=self.shard_posting,
            calendar_ingest=self.calendar_ingest,
            policy=self.policy,
        )
        self.booking_reaper = DeadBookingReaperService(
            store=self.store,
            gen_pointer=self.gen_pointer,
            calendar_ingest=self.calendar_ingest,
            policy=self.policy,
        )
        self.slot_planner = AssaySlotPlannerService(
            shard_posting=self.shard_posting,
            calendar_ingest=self.calendar_ingest,
            gen_pointer=self.gen_pointer,
            policy=self.policy,
        )
        self.snapshot_audit = LabSnapshotAuditService(store=self.store, gen_pointer=self.gen_pointer)

        # Serialises the plan->persist->snapshot critical section per workspace so
        # concurrent batch/plan commits cannot interleave against the same records.
        self.schedule_lock = threading.RLock()
        self.batch_scheduler = BatchScheduleService(
            store=self.store,
            gen_pointer=self.gen_pointer,
            planner=self.slot_planner,
            calendar_ingest=self.calendar_ingest,
            audit=self.snapshot_audit,
            policy=self.policy,
        )

        sched_doc = _load_json_file(self.data_dir / "rig_schedules.json")
        alerts_doc = _load_json_file(self.data_dir / "calib_alerts.json")
        ingest = self.calendar_ingest.ingest_rigs(sched_doc["rigs"])
        self.initial_records = dict(ingest.records)
        self.current_records = dict(ingest.records)
        self.initial_bookings = list(sched_doc["initial_bookings"]) + list(alerts_doc.get("expired_bookings", []))

        if not self.gen_pointer.current_gen_id():
            self.gen_pointer.advance_generation(
                gen_id="gen-0001",
                snapshot_payload={
                    "tombstoned_rigs": [],
                    "quarantined_minutes": {},
                    "free_minutes_by_rig": {
                        rid: rec.total_free_minutes for rid, rec in sorted(self.initial_records.items())
                    },
                },
                expected_active_gen_id="",
                state="ACTIVE",
            )
            self.store.upsert_bookings(self.initial_bookings, gen_id="gen-0001")

        active_snap = self.gen_pointer.load_active_snapshot()
        tomb_set = set(active_snap.get("tombstoned_rigs", []))
        self.shard_posting.build_index(
            records=self.current_records,
            gen_id=self.gen_pointer.current_gen_id(),
            tombstoned_rigs=tomb_set,
        )

    def schedule_batch(
        self,
        requests: list[dict[str, Any]] | list[Any],
        *,
        batch_id: str | None = None,
        strategy: str | None = None,
        new_gen_id: str | None = None,
        persist: bool = True,
        audit_id: str | None = None,
    ):
        """Receive a cohort of same-qualification orders at the scheduling entry and
        run the full batch flow: conflict-free global allocation, WAL booking,
        remaining machine-hour records, version snapshot, and exact reconciliation.

        The workspace lock makes the whole plan-and-commit critical section atomic
        against other batch calls served by the same HTTP process; the SQLite overlap
        guard additionally protects against cross-process/concurrent double booking.
        """
        with self.schedule_lock:
            receipt = self.batch_scheduler.schedule(
                requests,
                self.current_records,
                batch_id=batch_id,
                strategy=strategy,
                new_gen_id=new_gen_id,
                persist=persist,
                audit_id=audit_id,
                initial_records=self.initial_records,
                initial_bookings=self.initial_bookings,
            )
            if persist:
                self.current_records = receipt.updated_records
            return receipt

    # Alias matching the domain language of the scheduling entry.
    run_batch_schedule = schedule_batch


def execute_demo(db_path: Path, snapshot_dir: Path | None, policy_file: Path | None) -> dict[str, Any]:
    """Run full lab scheduling, calibration drift rollback, reaping, and conservation audit."""
    ws = LabIndexWorkspace(db_path=db_path, snapshot_dir=snapshot_dir, policy_file=policy_file)
    sched_doc = _load_json_file(ws.data_dir / "rig_schedules.json")
    alerts_doc = _load_json_file(ws.data_dir / "calib_alerts.json")

    req_raw = sched_doc["sample_requests"][0]
    req = AssayRequest(
        request_id=req_raw["request_id"],
        shard_id=req_raw["shard_id"],
        required_certs=tuple(req_raw["required_certs"]),
        window_start=int(req_raw["window_start"]),
        window_end=int(req_raw["window_end"]),
        duration_minutes=int(req_raw["duration_minutes"]),
    )
    pre_plan = ws.slot_planner.plan_request(req, ws.current_records)

    alert_raw = alerts_doc["alerts"][0]
    alert = CalibrationAlert(**alert_raw)
    cur_gen = ws.gen_pointer.current_gen_id()
    manifest, updated_recs = ws.drift_rollback.execute_rollback(
        alert=alert,
        rig_records=ws.current_records,
        new_gen_id="gen-0002",
        expected_active_gen_id=cur_gen,
    )
    ws.current_records = updated_recs

    post_plan = ws.slot_planner.plan_request(req, ws.current_records)
    reap_summary, reaped_recs = ws.booking_reaper.sweep_dead_bookings(ws.current_records)
    ws.current_records = reaped_recs

    conservation = ws.snapshot_audit.verify_conservation(
        audit_id="AUD-DEMO-01",
        initial_records=ws.initial_records,
        current_records=ws.current_records,
        initial_bookings=ws.initial_bookings,
    )
    return {
        "mode": "demo",
        "journal_mode": ws.store.current_journal_mode(),
        "pre_rollback_top_rig": pre_plan.ranked_slots[0].rig_id if pre_plan.ranked_slots else None,
        "post_rollback_top_rig": post_plan.ranked_slots[0].rig_id if post_plan.ranked_slots else None,
        "rollback_manifest": asdict(manifest),
        "reap_summary": asdict(reap_summary),
        "conservation": asdict(conservation),
    }


def execute_degraded(db_path: Path, snapshot_dir: Path | None, policy_file: Path | None) -> dict[str, Any]:
    """Run dirty/degraded scenarios exercising all 8 registered TRAPs."""
    ws = LabIndexWorkspace(db_path=db_path, snapshot_dir=snapshot_dir, policy_file=policy_file)
    deg_doc = _load_json_file(ws.data_dir / "degraded_events.json")
    results: list[dict[str, Any]] = []

    for case in deg_doc["degraded_cases"]:
        cid = case["case_id"]
        if cid == "DEG-HALF-OPEN-BOUNDARY":
            res = ws.calendar_ingest.ingest_rigs(
                [
                    {
                        "rig_id": "RIG-BOUNDARY",
                        "shard_id": "CHEM-LCMS",
                        "certs": ["CNAS-PEST-01"],
                        "free_intervals": [{"start": s, "end": e} for s, e in case["intervals"]],
                    }
                ]
            )
            rec = res.records["RIG-BOUNDARY"]
            results.append(
                {
                    "case_id": cid,
                    "trap": case["trap"],
                    "total_free_minutes": rec.total_free_minutes,
                    "rejected_intervals": rec.rejected_intervals,
                }
            )
        elif cid == "DEG-OVERLAPPING-EFFECTIVE":
            res = ws.calendar_ingest.ingest_rigs(
                [
                    {
                        "rig_id": "RIG-OVERLAP",
                        "shard_id": "CHEM-LCMS",
                        "certs": ["CNAS-PEST-01"],
                        "free_intervals": [{"start": 0, "end": 120}],
                        "effective_windows": case["effective_windows"],
                    }
                ]
            )
            results.append(
                {
                    "case_id": cid,
                    "trap": case["trap"],
                    "overlap_conflicts": [asdict(o) for o in res.records["RIG-OVERLAP"].overlap_diagnostics],
                }
            )
        elif cid == "DEG-EXTREME-SCORE-LSE":
            stabilized = ws.slot_planner.stabilize_logits(case["logits"])
            results.append({"case_id": cid, "trap": case["trap"], "result": stabilized})
        elif cid == "DEG-SCALE-INVARIANCE-IPS":
            req = AssayRequest("REQ-SCALE", "CHEM-LCMS", ("CNAS-PEST-01",), 120, 360, 60)
            p_base = ws.slot_planner.plan_request(req, ws.current_records, cert_score_scale=1.0)
            p_scaled = ws.slot_planner.plan_request(req, ws.current_records, cert_score_scale=case["scale_factor"])
            results.append(
                {
                    "case_id": cid,
                    "trap": case["trap"],
                    "base_order": [s.rig_id for s in p_base.ranked_slots],
                    "scaled_order": [s.rig_id for s in p_scaled.ranked_slots],
                }
            )
        elif cid == "DEG-EMPTY-POSITIVES":
            eval_cases = [
                PlanEvalCase(
                    query_id=item["query_id"],
                    predicted_rigs=tuple(item["predicted"]),
                    positive_rigs=tuple(item["positives"]),
                )
                for item in case["eval_queries"]
            ]
            rep = ws.slot_planner.evaluate_offline(eval_cases, k=3)
            results.append({"case_id": cid, "trap": case["trap"], "report": asdict(rep)})

    stale_guard = "UNTRIGGERED"
    try:
        ws.gen_pointer.advance_generation("gen-stale", {"x": 1}, expected_active_gen_id="gen-wrong")
    except StaleGenerationError as exc:
        stale_guard = f"{exc.code}:{exc.expected_gen_id}!={exc.actual_gen_id}"

    return {"mode": "degraded", "cases": results, "optimistic_lock_guard": stale_guard}


def build_cli_parser() -> argparse.ArgumentParser:
    """Build argument parser for lab_rig_index CLI."""
    parser = argparse.ArgumentParser(prog="lab_rig_index", description="Testing lab instrument scheduling CLI")
    parser.add_argument("--db-path", default=str(_default_wal_db()))
    parser.add_argument("--snapshot-dir", default=os.environ.get("LAB_SNAPSHOT_DIR"))
    parser.add_argument("--policy", default=os.environ.get("LAB_POLICY_FILE"))
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run sample scheduling, drift rollback, reap, and audit")
    sub.add_parser("degraded", help="Run degraded boundary and trap verification cases")

    pl = sub.add_parser("plan", help="Plan eligible instrument slots for an assay request")
    pl.add_argument("--shard", default="CHEM-LCMS")
    pl.add_argument("--certs", default="CNAS-PEST-01")
    pl.add_argument("--window", default="120,360")
    pl.add_argument("--duration", type=int, default=60)
    pl.add_argument(
        "--input",
        default=None,
        help="Optional JSON batch document ({batch_id?, strategy?, requests:[...]}); "
        "when provided the existing plan entry accepts the whole cohort",
    )

    bp = sub.add_parser(
        "batch",
        aliases=["batch-schedule", "batch-plan"],
        help="Schedule a cohort of same-qualification orders with global conflict-free "
        "allocation, WAL booking, snapshot sync, and machine-hour reconciliation",
    )
    bp.add_argument(
        "--input",
        default=str(_sample_dir() / "batch_requests.json"),
        help="JSON file containing {batch_id?, strategy?, requests:[...]}",
    )
    bp.add_argument("--batch-id", default=None, help="Override batch id")
    bp.add_argument(
        "--strategy",
        choices=[STRATEGY_BATCH_OPTIMAL, STRATEGY_URGENT_FIRST],
        default=None,
        help="Allocation strategy (default from policy: BATCH_OPTIMAL)",
    )
    bp.add_argument("--new-gen", default=None, help="Target generation id (default auto gen-NNNN)")
    bp.add_argument("--audit-id", default=None, help="Conservation audit id")
    bp.add_argument("--dry-run", action="store_true", help="Plan only; do not persist bookings or advance the generation")

    rb = sub.add_parser("rollback", help="Trigger calibration drift rollback for a rig")
    rb.add_argument("--rig-id", required=True)
    rb.add_argument("--shard-id", default="CHEM-LCMS")
    rb.add_argument("--sigma", type=float, default=3.5)
    rb.add_argument("--new-gen", default="gen-0002")

    sub.add_parser("audit", help="Verify machine-hour conservation and snapshot parity")
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint emitting structured JSON."""
    parser = build_cli_parser()
    args = parser.parse_args(argv)
    db_path = Path(args.db_path)
    snap_dir = Path(args.snapshot_dir) if args.snapshot_dir else None
    policy_file = Path(args.policy) if args.policy else None

    try:
        if args.command == "demo":
            out = execute_demo(db_path, snap_dir, policy_file)
        elif args.command == "degraded":
            out = execute_degraded(db_path, snap_dir, policy_file)
        elif args.command == "plan":
            ws = LabIndexWorkspace(db_path=db_path, snapshot_dir=snap_dir, policy_file=policy_file)
            if args.input:
                doc = _load_json_file(Path(args.input))
                requests = doc.get("requests", [])
                receipt = ws.schedule_batch(
                    requests,
                    batch_id=doc.get("batch_id"),
                    strategy=doc.get("strategy"),
                    persist=not bool(doc.get("dry_run", False)),
                )
                out = receipt.to_json_dict()
            else:
                ws_str, we_str = args.window.split(",", 1)
                req = AssayRequest(
                    request_id="REQ-CLI",
                    shard_id=args.shard,
                    required_certs=tuple(c.strip().upper() for c in args.certs.split(",") if c.strip()),
                    window_start=int(ws_str),
                    window_end=int(we_str),
                    duration_minutes=args.duration,
                )
                out = asdict(ws.slot_planner.plan_request(req, ws.current_records))
        elif args.command in {"batch", "batch-schedule", "batch-plan"}:
            ws = LabIndexWorkspace(db_path=db_path, snapshot_dir=snap_dir, policy_file=policy_file)
            doc = _load_json_file(Path(args.input))
            requests = doc.get("requests", [])
            if not requests:
                raise ValueError(f"Batch input {args.input} contains no requests")
            receipt = ws.schedule_batch(
                requests,
                batch_id=args.batch_id or doc.get("batch_id"),
                strategy=args.strategy or doc.get("strategy"),
                new_gen_id=args.new_gen,
                persist=not args.dry_run,
                audit_id=args.audit_id,
            )
            out = receipt.to_json_dict()
        elif args.command == "rollback":
            ws = LabIndexWorkspace(db_path=db_path, snapshot_dir=snap_dir, policy_file=policy_file)
            cur_gen = ws.gen_pointer.current_gen_id()
            alert = CalibrationAlert(
                alert_id=f"CLI-ALT-{args.rig_id}",
                rig_id=args.rig_id,
                shard_id=args.shard_id,
                drift_sigma=args.sigma,
                check_standard_passed=False,
                drift_since=360,
                downtime_end=720,
                reason="CLI calibration drift rollback",
            )
            manifest, _ = ws.drift_rollback.execute_rollback(
                alert=alert,
                rig_records=ws.current_records,
                new_gen_id=args.new_gen,
                expected_active_gen_id=cur_gen,
            )
            out = asdict(manifest)
        elif args.command == "audit":
            ws = LabIndexWorkspace(db_path=db_path, snapshot_dir=snap_dir, policy_file=policy_file)
            rep = ws.snapshot_audit.verify_conservation(
                audit_id="AUD-CLI",
                initial_records=ws.initial_records,
                current_records=ws.current_records,
                initial_bookings=ws.initial_bookings,
            )
            out = asdict(rep)
        else:
            out = {"error": "UNKNOWN_COMMAND"}
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return 0
    except (LabIndexError, StaleGenerationError, ValueError, KeyError) as exc:
        print(json.dumps({"error": str(exc), "code": getattr(exc, "code", getattr(exc, "reason_code", "ERR"))}, ensure_ascii=False))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
