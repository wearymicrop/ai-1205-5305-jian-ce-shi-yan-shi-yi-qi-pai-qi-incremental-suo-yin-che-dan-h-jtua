"""End-to-end integration tests for CLI, split-routing HTTP server, and WAL propagation."""

from __future__ import annotations

import io
import json
import tempfile
import threading
import unittest
import urllib.request
from contextlib import redirect_stdout
from pathlib import Path

from lab_rig_index.calib_drift_rollback import CalibrationAlert
from lab_rig_index.cli import LabIndexWorkspace, main as cli_main
from lab_rig_index.server import handle_split_route, start_http_server


class TestEndToEndLabRigIndex(unittest.TestCase):
    """End-to-end tests covering generation propagation, CLI, and ThreadingHTTPServer."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp.name) / "lab_e2e.db"
        self.snap_dir = Path(self.tmp.name) / "snaps"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_generation_switch_drift_rollback_and_conservation_propagation(self) -> None:
        """Drift rollback propagates across pointer, shard bitmask, planner, reaper, and audit."""
        ws = LabIndexWorkspace(db_path=self.db_path, snapshot_dir=self.snap_dir)
        self.assertEqual(ws.gen_pointer.current_gen_id(), "gen-0001")

        # Execute drift rollback on RIG-LCMS-01
        alert = CalibrationAlert("ALT-E2E", "RIG-LCMS-01", "CHEM-LCMS", 3.8, False, 360, 720, "Drift")
        manifest, updated = ws.drift_rollback.execute_rollback(alert, ws.current_records, "gen-0002", "gen-0001")
        ws.current_records = updated
        self.assertTrue(manifest.triggered)
        self.assertEqual(ws.gen_pointer.current_gen_id(), "gen-0002")

        # Shard posting query reflects tombstoned RIG-LCMS-01 immediately
        eligible = ws.shard_posting.query_eligible_rigs("CHEM-LCMS", ("CNAS-PEST-01",)).eligible_rig_ids
        self.assertEqual(eligible, ("RIG-LCMS-02",))

        _, reaped = ws.booking_reaper.sweep_dead_bookings(ws.current_records)
        ws.current_records = reaped

        rep = ws.snapshot_audit.verify_conservation("AUD-E2E", ws.initial_records, ws.current_records, ws.initial_bookings)
        self.assertTrue(rep.conserved)
        self.assertTrue(rep.pointer_parity_ok)

    def test_cli_demo_produces_conserved_json_report(self) -> None:
        """CLI demo executes full sample_data workflow and emits conserved JSON report."""
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["--db-path", str(self.db_path), "--snapshot-dir", str(self.snap_dir), "demo"])
        self.assertEqual(rc, 0)
        payload = json.loads(buf.getvalue())
        self.assertEqual(payload["mode"], "demo")
        self.assertEqual(payload["journal_mode"], "wal")
        self.assertEqual(payload["post_rollback_top_rig"], "RIG-LCMS-02")
        self.assertTrue(payload["conservation"]["conserved"])
        self.assertTrue(payload["conservation"]["pointer_parity_ok"])

    def test_cli_degraded_exercises_all_domain_traps(self) -> None:
        """CLI degraded executes , , , , , ."""
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["--db-path", str(self.db_path), "--snapshot-dir", str(self.snap_dir), "degraded"])
        self.assertEqual(rc, 0)
        payload = json.loads(buf.getvalue())
        self.assertEqual(payload["mode"], "degraded")
        self.assertIn("STALE_GENERATION_CONFLICT", payload["optimistic_lock_guard"])
        self.assertEqual(len(payload["cases"]), 5)

    def test_cli_plan_and_audit_subcommands(self) -> None:
        """CLI plan and audit commands execute cleanly and return structured JSON."""
        b1 = io.StringIO()
        with redirect_stdout(b1):
            rc1 = cli_main(["--db-path", str(self.db_path), "--snapshot-dir", str(self.snap_dir), "plan"])
        self.assertEqual(rc1, 0)
        plan_out = json.loads(b1.getvalue())
        self.assertEqual(plan_out["status"], "PLANNED")

        b2 = io.StringIO()
        with redirect_stdout(b2):
            rc2 = cli_main(["--db-path", str(self.db_path), "--snapshot-dir", str(self.snap_dir), "audit"])
        self.assertEqual(rc2, 0)
        audit_out = json.loads(b2.getvalue())
        self.assertTrue(audit_out["conserved"])

    def test_split_router_dispatches_routes_and_handles_stale_conflict(self) -> None:
        """URL split router exposes /routes and returns 409 CONFLICT on stale generation switch."""
        ws = LabIndexWorkspace(db_path=self.db_path, snapshot_dir=self.snap_dir)
        c1, health = handle_split_route(ws, "GET", "/healthz")
        self.assertEqual(c1, 200)
        self.assertEqual(health["active_gen_id"], "gen-0001")

        c2, routes = handle_split_route(ws, "GET", "/routes")
        self.assertEqual(c2, 200)
        self.assertGreaterEqual(len(routes["routes"]), 8)

        c3, conflict = handle_split_route(
            ws,
            "POST",
            "/api/generation/switch",
            {"gen_id": "gen-bad", "expected_active_gen_id": "gen-stale", "snapshot_payload": {}},
        )
        self.assertEqual(c3, 409)
        self.assertEqual(conflict["code"], "STALE_GENERATION_CONFLICT")

    def test_live_threading_http_server_ephemeral_port(self) -> None:
        """Live ThreadingHTTPServer bound to ('127.0.0.1', 0) serves /healthz and /api/planner/schedule."""
        srv = start_http_server(host="127.0.0.1", port=0, db_path=self.db_path, snapshot_dir=self.snap_dir)
        port = srv.server_address[1]
        thread = threading.Thread(target=srv.serve_forever, daemon=True)
        thread.start()
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                health = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(health["journal_mode"], "wal")

            req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/planner/schedule",
                data=json.dumps(
                    {
                        "request_id": "REQ-LIVE",
                        "shard_id": "CHEM-LCMS",
                        "required_certs": ["CNAS-PEST-01"],
                        "window_start": 120,
                        "window_end": 360,
                        "duration_minutes": 60,
                    }
                ).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                body = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(body["status"], "PLANNED")
                self.assertEqual(body["ranked_slots"][0]["rig_id"], "RIG-LCMS-02")
        finally:
            srv.shutdown()
            srv.server_close()
            thread.join(timeout=2)


if __name__ == "__main__":
    unittest.main()
