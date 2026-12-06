"""Epoch pointer state checks, DAG lineage verification, and WAL-to-JSON parity."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from lab_rig_index.bench_gen_pointer.contracts import PointerParityStatus, StaleGenerationError
from lab_rig_index.core.generation_store import GenerationSnapshotStore, sha256_canonical


def validate_lineage_acyclic(
    existing_parents: dict[str, str],
    new_gen_id: str,
    parent_gen_id: str,
) -> None:
    """Reject any generation switch that would introduce a parent lineage cycle."""
    visited: set[str] = {new_gen_id}
    cursor = parent_gen_id
    while cursor:
        if cursor in visited:
            raise StaleGenerationError(parent_gen_id, new_gen_id, code="LINEAGE_CYCLE_DETECTED")
        visited.add(cursor)
        cursor = existing_parents.get(cursor, "")


def check_pointer_parity(store: GenerationSnapshotStore) -> PointerParityStatus:
    """Verify SQLite WAL pointer matches atomic JSON pointer and snapshot file SHA-256."""
    wal_ptr = store.get_active_pointer()
    ptr_file = store.pointer_file()
    if wal_ptr is None or not ptr_file.is_file():
        return PointerParityStatus(
            wal_active_gen_id="" if wal_ptr is None else str(wal_ptr["active_gen_id"]),
            json_active_gen_id="",
            wal_pointer_sha256="" if wal_ptr is None else str(wal_ptr["pointer_sha256"]),
            json_pointer_sha256="",
            snapshot_exists=False,
            snapshot_sha_matches=False,
            parity_ok=False,
        )

    json_ptr = json.loads(ptr_file.read_text(encoding="utf-8"))
    wal_gen = str(wal_ptr["active_gen_id"])
    json_gen = str(json_ptr.get("active_gen_id", ""))
    wal_sha = str(wal_ptr["pointer_sha256"])
    json_sha = str(json_ptr.get("pointer_sha256", ""))

    gen_rows = {str(r["gen_id"]): r for r in store.list_generations()}
    gen_row = gen_rows.get(wal_gen)
    snap_exists = False
    snap_matches = False
    if gen_row is not None:
        snap_path = Path(str(gen_row["snapshot_file"]))
        snap_exists = snap_path.is_file()
        if snap_exists:
            snap_payload = json.loads(snap_path.read_text(encoding="utf-8"))
            snap_matches = sha256_canonical(snap_payload) == str(gen_row["snapshot_sha256"])

    parity_ok = (
        wal_gen == json_gen
        and wal_sha == json_sha
        and snap_exists
        and snap_matches
    )
    return PointerParityStatus(
        wal_active_gen_id=wal_gen,
        json_active_gen_id=json_gen,
        wal_pointer_sha256=wal_sha,
        json_pointer_sha256=json_sha,
        snapshot_exists=snap_exists,
        snapshot_sha_matches=snap_matches,
        parity_ok=parity_ok,
    )
