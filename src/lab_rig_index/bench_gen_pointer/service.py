"""Service facade for optimistic-locked bench generation pointer transitions."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from lab_rig_index.bench_gen_pointer.contracts import (
    GenerationRecord,
    GenerationSwitchResult,
    PointerParityStatus,
    StaleGenerationError,
)
from lab_rig_index.bench_gen_pointer.epoch_pointer import (
    check_pointer_parity,
    validate_lineage_acyclic,
)
from lab_rig_index.core.generation_store import (
    GenerationConflictError,
    GenerationSnapshotStore,
    sha256_canonical,
)


class BenchGenPointerService:
    """Atomically advance, inspect, and roll back schedule generation pointers."""

    def __init__(self, store: GenerationSnapshotStore, schema_version: str = "lab-rig-idx-2026.12") -> None:
        self.store = store
        self.schema_version = schema_version

    def current_gen_id(self) -> str:
        """Return currently active generation ID or empty string if uninitialized."""
        ptr = self.store.get_active_pointer()
        return str(ptr["active_gen_id"]) if ptr is not None else ""

    def list_generations(self) -> list[GenerationRecord]:
        """Return all committed generation records."""
        return [
            GenerationRecord(
                gen_id=str(r["gen_id"]),
                parent_gen_id=str(r["parent_gen_id"]),
                schema_hash=str(r["schema_hash"]),
                state=str(r["state"]),
                snapshot_file=str(r["snapshot_file"]),
                snapshot_sha256=str(r["snapshot_sha256"]),
                created_at=str(r["created_at"]),
            )
            for r in self.store.list_generations()
        ]

    def advance_generation(
        self,
        gen_id: str,
        snapshot_payload: dict[str, Any],
        expected_active_gen_id: str | None,
        state: str = "ACTIVE",
    ) -> GenerationSwitchResult:
        """Atomically publish a new generation and advance WAL + JSON pointer under CAS."""
        parent = self.current_gen_id()
        existing_parents = {g.gen_id: g.parent_gen_id for g in self.list_generations()}
        validate_lineage_acyclic(existing_parents, gen_id, parent)
        schema_hash = sha256_canonical({"schema_version": self.schema_version, "gen_id": gen_id})
        try:
            res = self.store.commit_generation(
                gen_id=gen_id,
                parent_gen_id=parent,
                schema_hash=schema_hash,
                snapshot_payload=snapshot_payload,
                expected_active_gen_id=expected_active_gen_id,
                state=state,
            )
        except GenerationConflictError as exc:
            raise StaleGenerationError(exc.expected_gen_id, exc.actual_gen_id, code=exc.reason_code) from exc
        return GenerationSwitchResult(**res)

    def rollback_to_generation(
        self,
        target_gen_id: str,
        new_rollback_gen_id: str,
        expected_active_gen_id: str,
        extra_metadata: dict[str, Any] | None = None,
    ) -> GenerationSwitchResult:
        """Restore snapshot from target_gen_id into a fresh rollback generation under optimistic CAS."""
        rows = {str(r["gen_id"]): r for r in self.store.list_generations()}
        if target_gen_id not in rows:
            raise KeyError(f"Unknown rollback target generation: {target_gen_id}")
        target_file = Path(str(rows[target_gen_id]["snapshot_file"]))
        base_payload = json.loads(target_file.read_text(encoding="utf-8"))
        restored_payload = {
            **base_payload,
            "restored_from_gen_id": target_gen_id,
            **(extra_metadata or {}),
        }
        return self.advance_generation(
            gen_id=new_rollback_gen_id,
            snapshot_payload=restored_payload,
            expected_active_gen_id=expected_active_gen_id,
            state="ACTIVE",
        )

    def load_active_snapshot(self) -> dict[str, Any]:
        """Read and verify the active generation's JSON snapshot payload."""
        active_id = self.current_gen_id()
        if not active_id:
            return {}
        rows = {str(r["gen_id"]): r for r in self.store.list_generations()}
        row = rows[active_id]
        payload = json.loads(Path(str(row["snapshot_file"])).read_text(encoding="utf-8"))
        if sha256_canonical(payload) != str(row["snapshot_sha256"]):
            raise StaleGenerationError(str(row["snapshot_sha256"]), "CORRUPT_SNAPSHOT", code="SNAPSHOT_SHA_MISMATCH")
        return payload

    def verify_parity(self) -> PointerParityStatus:
        """Verify WAL pointer parity against atomic JSON pointer and snapshot file."""
        return check_pointer_parity(self.store)
