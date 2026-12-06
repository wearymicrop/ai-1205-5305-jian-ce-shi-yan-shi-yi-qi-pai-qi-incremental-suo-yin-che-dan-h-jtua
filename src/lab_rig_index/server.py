"""Standard library ThreadingHTTPServer using URL path segment split routing."""

from __future__ import annotations

import argparse
import json
import os
import tempfile
from dataclasses import asdict
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from lab_rig_index.assay_slot_planner import AssayRequest
from lab_rig_index.bench_gen_pointer import StaleGenerationError
from lab_rig_index.calib_drift_rollback import CalibrationAlert
from lab_rig_index.cli import LabIndexWorkspace
from lab_rig_index.core import BookingOverlapError, LabIndexError


def split_route_segments(raw_url: str) -> tuple[tuple[str, ...], dict[str, list[str]]]:
    """Split URL path into clean segments plus parsed query dictionary."""
    parsed = urlparse(raw_url)
    segments = tuple(seg for seg in parsed.path.split("/") if seg)
    return segments, parse_qs(parsed.query)


ROUTE_CATALOG: list[dict[str, str]] = [
    {"method": "GET", "path": "/healthz"},
    {"method": "GET", "path": "/routes"},
    {"method": "POST", "path": "/api/calendar/ingest"},
    {"method": "POST", "path": "/api/generation/switch"},
    {"method": "POST", "path": "/api/shards/query"},
    {"method": "POST", "path": "/api/planner/schedule"},
    {"method": "POST", "path": "/api/planner/batch"},
    {"method": "POST", "path": "/api/planner/batch-schedule"},
    {"method": "POST", "path": "/api/batch/schedule"},
    {"method": "POST", "path": "/api/rollback/drift"},
    {"method": "POST", "path": "/api/reaper/sweep"},
    {"method": "GET", "path": "/api/audit/conservation"},
]

BATCH_ROUTE_SEGMENTS: tuple[tuple[str, ...], ...] = (
    ("api", "planner", "batch"),
    ("api", "planner", "batch-schedule"),
    ("api", "batch", "schedule"),
)


def handle_split_route(
    ws: LabIndexWorkspace,
    method: str,
    raw_url: str,
    body: dict[str, Any] | None = None,
) -> tuple[int, dict[str, Any]]:
    """Route HTTP requests by splitting URL path segments without regex routing."""
    segments, query = split_route_segments(raw_url)
    verb = method.upper()
    payload = body or {}

    try:
        if verb == "GET" and segments == ("healthz",):
            return HTTPStatus.OK, {
                "status": "ok",
                "service": "lab_rig_index",
                "journal_mode": ws.store.current_journal_mode(),
                "active_gen_id": ws.gen_pointer.current_gen_id(),
            }

        if verb == "GET" and segments == ("routes",):
            return HTTPStatus.OK, {"routes": ROUTE_CATALOG}

        if verb == "POST" and segments == ("api", "calendar", "ingest"):
            ingest_res = ws.calendar_ingest.ingest_rigs(list(payload.get("rigs", [])))
            return HTTPStatus.OK, {
                "total_free_minutes": ingest_res.total_free_minutes,
                "rejected_count": ingest_res.rejected_count,
                "overlap_conflict_count": ingest_res.overlap_conflict_count,
                "diagnostics": list(ingest_res.diagnostics),
            }

        if verb == "POST" and segments == ("api", "generation", "switch"):
            res = ws.gen_pointer.advance_generation(
                gen_id=str(payload["gen_id"]),
                snapshot_payload=dict(payload.get("snapshot_payload", {})),
                expected_active_gen_id=str(payload["expected_active_gen_id"]),
            )
            return HTTPStatus.OK, asdict(res)

        if verb == "POST" and segments == ("api", "shards", "query"):
            shard_id = str(payload["shard_id"])
            certs = tuple(str(c).upper() for c in payload.get("required_certs", []))
            res = ws.shard_posting.query_eligible_rigs(shard_id=shard_id, required_certs=certs)
            return HTTPStatus.OK, asdict(res)

        if verb == "POST" and segments == ("api", "planner", "schedule"):
            # The existing scheduling entry also accepts a whole same-qualification
            # cohort: {"requests": [...], "strategy": ..., "batch_id": ...}.
            if isinstance(payload.get("requests"), list) and payload["requests"]:
                receipt = ws.schedule_batch(
                    payload["requests"],
                    batch_id=payload.get("batch_id"),
                    strategy=payload.get("strategy"),
                    new_gen_id=payload.get("new_gen_id"),
                    persist=bool(payload.get("persist", True)),
                    audit_id=payload.get("audit_id"),
                )
                return HTTPStatus.OK, receipt.to_json_dict()
            req = AssayRequest(
                request_id=str(payload.get("request_id", "REQ-HTTP")),
                shard_id=str(payload["shard_id"]),
                required_certs=tuple(str(c).upper() for c in payload.get("required_certs", [])),
                window_start=int(payload["window_start"]),
                window_end=int(payload["window_end"]),
                duration_minutes=int(payload["duration_minutes"]),
            )
            plan = ws.slot_planner.plan_request(req, ws.current_records)
            return HTTPStatus.OK, asdict(plan)

        if verb == "POST" and segments in BATCH_ROUTE_SEGMENTS:
            requests = payload.get("requests")
            if not isinstance(requests, list) or not requests:
                return HTTPStatus.BAD_REQUEST, {
                    "code": "INVALID_PAYLOAD",
                    "error": "Field 'requests' must be a non-empty list of batch orders",
                }
            receipt = ws.schedule_batch(
                requests,
                batch_id=payload.get("batch_id"),
                strategy=payload.get("strategy"),
                new_gen_id=payload.get("new_gen_id"),
                persist=bool(payload.get("persist", True)),
                audit_id=payload.get("audit_id"),
            )
            return HTTPStatus.OK, receipt.to_json_dict()

        if verb == "POST" and segments == ("api", "rollback", "drift"):
            alert = CalibrationAlert(
                alert_id=str(payload.get("alert_id", "ALT-HTTP")),
                rig_id=str(payload["rig_id"]),
                shard_id=str(payload["shard_id"]),
                drift_sigma=float(payload["drift_sigma"]),
                check_standard_passed=bool(payload.get("check_standard_passed", False)),
                drift_since=int(payload["drift_since"]),
                downtime_end=int(payload["downtime_end"]),
                reason=str(payload.get("reason", "HTTP calibration alert")),
            )
            manifest, updated = ws.drift_rollback.execute_rollback(
                alert=alert,
                rig_records=ws.current_records,
                new_gen_id=str(payload["new_gen_id"]),
                expected_active_gen_id=str(payload["expected_active_gen_id"]),
            )
            ws.current_records = updated
            return HTTPStatus.OK, asdict(manifest)

        if verb == "POST" and segments == ("api", "reaper", "sweep"):
            summary, updated = ws.booking_reaper.sweep_dead_bookings(ws.current_records)
            ws.current_records = updated
            return HTTPStatus.OK, asdict(summary)

        if verb == "GET" and segments == ("api", "audit", "conservation"):
            audit_id = query.get("audit_id", ["AUD-HTTP"])[0]
            rep = ws.snapshot_audit.verify_conservation(
                audit_id=audit_id,
                initial_records=ws.initial_records,
                current_records=ws.current_records,
                initial_bookings=ws.initial_bookings,
            )
            return HTTPStatus.OK, asdict(rep)

        return HTTPStatus.NOT_FOUND, {"code": "ROUTE_NOT_FOUND", "error": f"Unknown path: {raw_url}"}
    except StaleGenerationError as exc:
        return HTTPStatus.CONFLICT, {"code": exc.code, "error": str(exc)}
    except BookingOverlapError as exc:
        return HTTPStatus.CONFLICT, {"code": exc.reason_code, "error": exc.detail}
    except LabIndexError as exc:
        return HTTPStatus.BAD_REQUEST, {"code": exc.reason_code, "error": exc.detail}
    except (KeyError, ValueError, TypeError) as exc:
        return HTTPStatus.BAD_REQUEST, {"code": "INVALID_PAYLOAD", "error": str(exc)}


def start_http_server(
    host: str = "127.0.0.1",
    port: int = 18405,
    db_path: str | Path | None = None,
    snapshot_dir: str | Path | None = None,
    policy_file: str | Path | None = None,
) -> ThreadingHTTPServer:
    """Create a ThreadingHTTPServer bound to a LabIndexWorkspace."""
    actual_db = Path(db_path) if db_path else Path(tempfile.gettempdir()) / "lab_rig_http.db"
    ws = LabIndexWorkspace(db_path=actual_db, snapshot_dir=snapshot_dir, policy_file=policy_file)

    class _LabRequestHandler(BaseHTTPRequestHandler):
        def _write_json(self, code: int, body: dict[str, Any]) -> None:
            encoded = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_GET(self) -> None:
            code, resp = handle_split_route(ws, "GET", self.path)
            self._write_json(code, resp)

        def do_POST(self) -> None:
            n_bytes = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(n_bytes) if n_bytes > 0 else b"{}"
            try:
                parsed = json.loads(raw.decode("utf-8")) if raw else {}
            except json.JSONDecodeError as exc:
                self._write_json(HTTPStatus.BAD_REQUEST, {"code": "BAD_JSON", "error": str(exc)})
                return
            code, resp = handle_split_route(ws, "POST", self.path, parsed)
            self._write_json(code, resp)

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

    return ThreadingHTTPServer((host, port), _LabRequestHandler)


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint to run the ThreadingHTTPServer."""
    parser = argparse.ArgumentParser(description="lab_rig_index HTTP server")
    parser.add_argument("--host", default=os.environ.get("LAB_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("LAB_PORT", "18405")))
    parser.add_argument("--db-path", default=os.environ.get("LAB_WAL_DB"))
    parser.add_argument("--snapshot-dir", default=os.environ.get("LAB_SNAPSHOT_DIR"))
    parser.add_argument("--policy", default=os.environ.get("LAB_POLICY_FILE"))
    args = parser.parse_args(argv)

    srv = start_http_server(
        host=args.host,
        port=args.port,
        db_path=args.db_path,
        snapshot_dir=args.snapshot_dir,
        policy_file=args.policy,
    )
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.shutdown()
        srv.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
