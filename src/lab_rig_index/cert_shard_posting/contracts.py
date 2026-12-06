"""Data contracts for shard-wise inverted bitmasks and qualification postings."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class ShardPostingItem:
    """Single instrument posting inside a lab shard."""

    rig_id: str
    bit_pos: int
    certs: tuple[str, ...]
    tombstoned: bool
    free_minutes: int


@dataclass
class ShardIndexState:
    """In-memory shard inverted bitmask index bound to a generation and policy hash."""

    shard_id: str
    gen_id: str
    policy_hash: str
    rig_to_bit: dict[str, int] = field(default_factory=dict)
    bit_to_rig: dict[int, str] = field(default_factory=dict)
    cert_bitmasks: dict[str, int] = field(default_factory=dict)
    tombstone_mask: int = 0
    free_minutes_by_rig: dict[str, int] = field(default_factory=dict)


@dataclass(frozen=True)
class BitmaskQueryResult:
    """Result of querying eligible instruments via bitwise cert intersection."""

    shard_id: str
    gen_id: str
    required_certs: tuple[str, ...]
    eligible_mask: int
    tombstone_mask: int
    eligible_rig_ids: tuple[str, ...]
    cache_hit: bool
    cache_key: str
