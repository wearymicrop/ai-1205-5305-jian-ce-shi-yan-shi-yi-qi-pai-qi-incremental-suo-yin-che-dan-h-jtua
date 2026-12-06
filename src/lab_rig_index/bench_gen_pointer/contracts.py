"""Data contracts for optimistic-locked generation pointers and atomic snapshots."""

from __future__ import annotations

from dataclasses import dataclass


class StaleGenerationError(Exception):
    """Raised when expected_gen_id mismatches active WAL pointer or lineage cycles."""

    def __init__(self, expected_gen_id: str, actual_gen_id: str, code: str = "STALE_GENERATION_CONFLICT") -> None:
        super().__init__(f"{code}: expected={expected_gen_id!r}, actual={actual_gen_id!r}")
        self.code = code
        self.expected_gen_id = expected_gen_id
        self.actual_gen_id = actual_gen_id


@dataclass(frozen=True)
class GenerationRecord:
    """Committed schedule generation entry."""

    gen_id: str
    parent_gen_id: str
    schema_hash: str
    state: str
    snapshot_file: str
    snapshot_sha256: str
    created_at: str


@dataclass(frozen=True)
class GenerationSwitchResult:
    """Outcome of flipping the atomic generation pointer."""

    gen_id: str
    parent_gen_id: str
    schema_hash: str
    snapshot_sha256: str
    pointer_sha256: str
    snapshot_file: str
    updated_at: str


@dataclass(frozen=True)
class PointerParityStatus:
    """Parity verification between SQLite WAL pointer and atomic JSON pointer file."""

    wal_active_gen_id: str
    json_active_gen_id: str
    wal_pointer_sha256: str
    json_pointer_sha256: str
    snapshot_exists: bool
    snapshot_sha_matches: bool
    parity_ok: bool
