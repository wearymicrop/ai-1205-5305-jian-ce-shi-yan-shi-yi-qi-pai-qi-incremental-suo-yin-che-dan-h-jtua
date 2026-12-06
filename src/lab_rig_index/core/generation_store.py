"""SQLite WAL generation ledger paired with atomic JSON pointer snapshots."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator


class LabIndexError(Exception):
    """Domain error with explicit machine-readable reason code."""

    def __init__(self, reason_code: str, detail: str) -> None:
        super().__init__(detail)
        self.reason_code = reason_code
        self.detail = detail


class GenerationConflictError(LabIndexError):
    """Raised on stale generation optimistic lock or cyclic lineage."""

    def __init__(self, expected_gen_id: str, actual_gen_id: str, reason_code: str = "STALE_GENERATION_CONFLICT") -> None:
        super().__init__(
            reason_code,
            f"Generation conflict: expected_gen_id={expected_gen_id!r}, actual_gen_id={actual_gen_id!r}",
        )
        self.expected_gen_id = expected_gen_id
        self.actual_gen_id = actual_gen_id


class BookingOverlapError(LabIndexError):
    """Raised when a booking would double-book a rig over an existing or same-batch interval."""

    def __init__(self, booking_id: str, rig_id: str, detail: str) -> None:
        super().__init__("BOOKING_OVERLAP", detail)
        self.booking_id = booking_id
        self.rig_id = rig_id


def iso_utc_stamp() -> str:
    """Return current UTC timestamp in compact ISO-8601 format."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha256_canonical(obj: Any) -> str:
    """Compute SHA-256 hex digest over sorted canonical JSON."""
    raw = json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def read_lab_policy(policy_file: str | Path | None = None) -> dict[str, Any]:
    """Load laboratory scheduling policy JSON."""
    target = (
        Path(policy_file)
        if policy_file is not None
        else Path(__file__).resolve().parents[3] / "configs" / "lab_policy.json"
    )
    if not target.is_file():
        raise LabIndexError("POLICY_MISSING", f"Lab policy not found: {target}")
    try:
        parsed = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise LabIndexError("POLICY_CORRUPT", f"Invalid lab policy JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise LabIndexError("POLICY_CORRUPT", "Policy JSON must be a mapping")
    return parsed


def write_json_atomic(path: Path, data: Any) -> Path:
    """Write JSON atomically via temp file + fsync + os.replace."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(prefix=".lab_tmp_", suffix=".json", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(data, stream, ensure_ascii=False, indent=2, sort_keys=True)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp_path, path)
    except Exception:
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)
        raise
    return path


class GenerationSnapshotStore:
    """SQLite WAL state store synchronized with atomic JSON generation snapshots."""

    def __init__(self, db_path: str | Path, snapshot_dir: str | Path | None = None) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.snapshot_dir = (
            Path(snapshot_dir)
            if snapshot_dir is not None
            else self.db_path.parent / f"{self.db_path.stem}_snapshots"
        )
        self.snapshot_dir.mkdir(parents=True, exist_ok=True)
        self._bootstrap_schema()

    @contextmanager
    def wal_conn(self) -> Iterator[sqlite3.Connection]:
        """Yield a WAL-configured SQLite connection."""
        conn = sqlite3.connect(str(self.db_path), timeout=10.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA foreign_keys=ON;")
            yield conn
        finally:
            conn.close()

    def _bootstrap_schema(self) -> None:
        with self.wal_conn() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS generation_pointer (
                    slot_name TEXT PRIMARY KEY,
                    active_gen_id TEXT NOT NULL,
                    pointer_sha256 TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS schedule_generations (
                    gen_id TEXT PRIMARY KEY,
                    parent_gen_id TEXT NOT NULL DEFAULT '',
                    schema_hash TEXT NOT NULL,
                    state TEXT NOT NULL,
                    snapshot_file TEXT NOT NULL,
                    snapshot_sha256 TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS rig_bookings (
                    booking_id TEXT PRIMARY KEY,
                    rig_id TEXT NOT NULL,
                    shard_id TEXT NOT NULL,
                    assay_code TEXT NOT NULL,
                    start_min INTEGER NOT NULL,
                    end_min INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    gen_id TEXT NOT NULL,
                    ttl_minutes INTEGER NOT NULL DEFAULT 60,
                    elapsed_minutes INTEGER NOT NULL DEFAULT 0,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS drift_rollbacks (
                    manifest_id TEXT PRIMARY KEY,
                    alert_id TEXT NOT NULL,
                    rig_id TEXT NOT NULL,
                    from_gen_id TEXT NOT NULL,
                    to_gen_id TEXT NOT NULL,
                    revoked_json TEXT NOT NULL,
                    manifest_sha256 TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS lab_audit_log (
                    audit_id TEXT PRIMARY KEY,
                    gen_id TEXT NOT NULL,
                    conserved INTEGER NOT NULL,
                    pointer_parity INTEGER NOT NULL,
                    report_sha256 TEXT NOT NULL,
                    report_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                """
            )

    def current_journal_mode(self) -> str:
        """Return active SQLite journal mode string."""
        with self.wal_conn() as conn:
            row = conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row else ""

    def pointer_file(self) -> Path:
        """Return path to atomic JSON generation pointer file."""
        return self.snapshot_dir / "current_pointer.json"

    def get_active_pointer(self) -> dict[str, Any] | None:
        """Read current active generation pointer from SQLite WAL."""
        with self.wal_conn() as conn:
            row = conn.execute(
                "SELECT * FROM generation_pointer WHERE slot_name = 'PRIMARY';"
            ).fetchone()
            return dict(row) if row is not None else None

    def list_generations(self) -> list[dict[str, Any]]:
        """List all committed schedule generations ordered chronologically."""
        with self.wal_conn() as conn:
            rows = conn.execute(
                "SELECT * FROM schedule_generations ORDER BY created_at ASC, gen_id ASC;"
            ).fetchall()
            return [dict(r) for r in rows]

    def commit_generation(
        self,
        gen_id: str,
        parent_gen_id: str,
        schema_hash: str,
        snapshot_payload: dict[str, Any],
        expected_active_gen_id: str | None,
        state: str = "ACTIVE",
    ) -> dict[str, Any]:
        """Atomically record a generation, flip WAL pointer under CAS, and write JSON snapshot."""
        now = iso_utc_stamp()
        snap_file = self.snapshot_dir / f"gen_{gen_id}.json"
        snap_sha = sha256_canonical(snapshot_payload)
        write_json_atomic(snap_file, snapshot_payload)

        pointer_doc = {
            "slot_name": "PRIMARY",
            "active_gen_id": gen_id,
            "parent_gen_id": parent_gen_id,
            "schema_hash": schema_hash,
            "snapshot_sha256": snap_sha,
            "updated_at": now,
        }
        pointer_sha = sha256_canonical(pointer_doc)

        with self.wal_conn() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                cur = conn.execute(
                    "SELECT active_gen_id FROM generation_pointer WHERE slot_name = 'PRIMARY';"
                ).fetchone()
                actual_active = str(cur["active_gen_id"]) if cur is not None else ""
                if expected_active_gen_id is not None and expected_active_gen_id != actual_active:
                    raise GenerationConflictError(expected_active_gen_id, actual_active)

                # Cycle check on parent lineage
                ancestor = parent_gen_id
                seen: set[str] = {gen_id}
                while ancestor:
                    if ancestor in seen:
                        raise GenerationConflictError(
                            parent_gen_id,
                            gen_id,
                            reason_code="LINEAGE_CYCLE_DETECTED",
                        )
                    seen.add(ancestor)
                    p_row = conn.execute(
                        "SELECT parent_gen_id FROM schedule_generations WHERE gen_id = ?;",
                        (ancestor,),
                    ).fetchone()
                    ancestor = str(p_row["parent_gen_id"]) if p_row is not None else ""

                if actual_active:
                    conn.execute(
                        "UPDATE schedule_generations SET state = 'SUPERSEDED' WHERE gen_id = ? AND state = 'ACTIVE';",
                        (actual_active,),
                    )
                conn.execute(
                    """
                    INSERT OR REPLACE INTO schedule_generations
                    (gen_id, parent_gen_id, schema_hash, state, snapshot_file, snapshot_sha256, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?);
                    """,
                    (gen_id, parent_gen_id, schema_hash, state, str(snap_file), snap_sha, now),
                )
                conn.execute(
                    """
                    INSERT OR REPLACE INTO generation_pointer
                    (slot_name, active_gen_id, pointer_sha256, updated_at)
                    VALUES ('PRIMARY', ?, ?, ?);
                    """,
                    (gen_id, pointer_sha, now),
                )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise

        write_json_atomic(self.pointer_file(), {**pointer_doc, "pointer_sha256": pointer_sha})
        return {
            "gen_id": gen_id,
            "parent_gen_id": parent_gen_id,
            "schema_hash": schema_hash,
            "snapshot_sha256": snap_sha,
            "pointer_sha256": pointer_sha,
            "snapshot_file": str(snap_file),
            "updated_at": now,
        }

    def upsert_bookings(self, bookings: list[dict[str, Any]], gen_id: str) -> None:
        """Persist booking rows inside WAL transaction."""
        now = iso_utc_stamp()
        with self.wal_conn() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                for b in bookings:
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO rig_bookings
                        (booking_id, rig_id, shard_id, assay_code, start_min, end_min,
                         status, gen_id, ttl_minutes, elapsed_minutes, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                        """,
                        (
                            str(b["booking_id"]),
                            str(b["rig_id"]),
                            str(b["shard_id"]),
                            str(b["assay_code"]),
                            int(b["start"]),
                            int(b["end"]),
                            str(b.get("status", "ACTIVE")),
                            gen_id,
                            int(b.get("ttl_minutes", 60)),
                            int(b.get("elapsed_minutes", 0)),
                            now,
                        ),
                    )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise

    def commit_batch_bookings(self, bookings: list[dict[str, Any]], gen_id: str) -> list[str]:
        """Atomically persist a scheduled batch with a same-rig overlap guard.

        Inside one ``BEGIN IMMEDIATE`` WAL transaction every new booking is checked
        against (a) already persisted ACTIVE/HOLD bookings on the same rig and (b)
        earlier rows of the same batch.  Any half-open overlap raises
        :class:`BookingOverlapError` and the whole batch rolls back -- the database
        level guarantee against one-machine double-booking under concurrency.
        Booking ids that already exist (e.g. idempotent batch resubmission) are
        treated as self-replacement and excluded from the overlap check.
        """
        now = iso_utc_stamp()
        ids: list[str] = []
        with self.wal_conn() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                rig_ids = sorted({str(b["rig_id"]) for b in bookings})
                existing_rows: list[sqlite3.Row] = []
                if rig_ids:
                    placeholders = ",".join("?" for _ in rig_ids)
                    existing_rows = conn.execute(
                        f"""
                        SELECT booking_id, rig_id, start_min, end_min, status
                        FROM rig_bookings
                        WHERE rig_id IN ({placeholders})
                          AND status IN ('ACTIVE', 'HOLD')
                        """,
                        rig_ids,
                    ).fetchall()

                batch_seen: list[tuple[str, str, int, int]] = []
                for b in bookings:
                    bid = str(b["booking_id"])
                    rid = str(b["rig_id"])
                    start = int(b["start"])
                    end = int(b["end"])
                    if end <= start:
                        raise LabIndexError(
                            "INVERTED_OR_ZERO_INTERVAL",
                            f"Booking {bid} on {rid} has inverted/zero interval [{start},{end})",
                        )

                    for row in existing_rows:
                        if str(row["booking_id"]) == bid or str(row["rig_id"]) != rid:
                            continue
                        ex_s, ex_e = int(row["start_min"]), int(row["end_min"])
                        if max(start, ex_s) < min(end, ex_e):
                            raise BookingOverlapError(
                                bid,
                                rid,
                                f"Booking {bid}[{start},{end}) overlaps persisted "
                                f"{row['booking_id']}[{ex_s},{ex_e}) on {rid}",
                            )
                    for prev_bid, prev_rid, prev_s, prev_e in batch_seen:
                        if prev_rid == rid and max(start, prev_s) < min(end, prev_e):
                            raise BookingOverlapError(
                                bid,
                                rid,
                                f"Batch booking {bid}[{start},{end}) overlaps same-batch "
                                f"{prev_bid}[{prev_s},{prev_e}) on {rid}",
                            )

                    conn.execute(
                        """
                        INSERT OR REPLACE INTO rig_bookings
                        (booking_id, rig_id, shard_id, assay_code, start_min, end_min,
                         status, gen_id, ttl_minutes, elapsed_minutes, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                        """,
                        (
                            bid,
                            rid,
                            str(b["shard_id"]),
                            str(b["assay_code"]),
                            start,
                            end,
                            str(b.get("status", "ACTIVE")),
                            gen_id,
                            int(b.get("ttl_minutes", 60)),
                            int(b.get("elapsed_minutes", 0)),
                            now,
                        ),
                    )
                    batch_seen.append((bid, rid, start, end))
                    ids.append(bid)
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise
        return ids

    def list_bookings(self, rig_id: str | None = None, status: str | None = None) -> list[dict[str, Any]]:
        """Query persisted booking records."""
        clauses: list[str] = []
        params: list[Any] = []
        if rig_id is not None:
            clauses.append("rig_id = ?")
            params.append(rig_id)
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self.wal_conn() as conn:
            rows = conn.execute(
                f"SELECT * FROM rig_bookings {where} ORDER BY start_min ASC, booking_id ASC;",
                params,
            ).fetchall()
            return [dict(r) for r in rows]

    def update_booking_statuses(self, booking_ids: list[str], new_status: str, gen_id: str) -> int:
        """Update booking statuses atomically in WAL."""
        if not booking_ids:
            return 0
        now = iso_utc_stamp()
        with self.wal_conn() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                placeholders = ",".join("?" for _ in booking_ids)
                cur = conn.execute(
                    f"UPDATE rig_bookings SET status = ?, gen_id = ?, updated_at = ? WHERE booking_id IN ({placeholders});",
                    [new_status, gen_id, now, *booking_ids],
                )
                conn.execute("COMMIT;")
                return cur.rowcount
            except Exception:
                conn.execute("ROLLBACK;")
                raise

    def save_rollback_manifest(self, manifest: dict[str, Any]) -> str:
        """Persist a calibration drift rollback manifest and return its SHA-256."""
        now = iso_utc_stamp()
        digest = sha256_canonical(manifest)
        with self.wal_conn() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                conn.execute(
                    """
                    INSERT OR REPLACE INTO drift_rollbacks
                    (manifest_id, alert_id, rig_id, from_gen_id, to_gen_id, revoked_json, manifest_sha256, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        str(manifest["manifest_id"]),
                        str(manifest["alert_id"]),
                        str(manifest["rig_id"]),
                        str(manifest["from_gen_id"]),
                        str(manifest["to_gen_id"]),
                        json.dumps(manifest, ensure_ascii=False, sort_keys=True),
                        digest,
                        now,
                    ),
                )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise
        return digest

    def list_rollback_manifests(self) -> list[dict[str, Any]]:
        """List stored rollback manifests."""
        with self.wal_conn() as conn:
            rows = conn.execute("SELECT * FROM drift_rollbacks ORDER BY created_at ASC, manifest_id ASC;").fetchall()
            return [dict(r) for r in rows]

    def save_audit_log(self, report: dict[str, Any]) -> str:
        """Persist machine-hour conservation audit record."""
        now = iso_utc_stamp()
        digest = sha256_canonical(report)
        with self.wal_conn() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                conn.execute(
                    """
                    INSERT OR REPLACE INTO lab_audit_log
                    (audit_id, gen_id, conserved, pointer_parity, report_sha256, report_json, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        str(report["audit_id"]),
                        str(report["gen_id"]),
                        1 if report["conserved"] else 0,
                        1 if report["pointer_parity"] else 0,
                        digest,
                        json.dumps(report, ensure_ascii=False, sort_keys=True),
                        now,
                    ),
                )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise
        return digest
