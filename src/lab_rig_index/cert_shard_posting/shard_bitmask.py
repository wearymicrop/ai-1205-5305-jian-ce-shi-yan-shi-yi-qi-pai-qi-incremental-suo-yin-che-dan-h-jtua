"""Shard-wise integer bitmask inverted index and generation-keyed cache."""

from __future__ import annotations

from lab_rig_index.cert_shard_posting.contracts import ShardIndexState
from lab_rig_index.core.generation_store import sha256_canonical
from lab_rig_index.rig_calendar_ingest.contracts import RigCalendarRecord


def build_shard_bitmasks(
    shard_id: str,
    records: list[RigCalendarRecord],
    gen_id: str,
    policy_hash: str,
    tombstoned_rigs: set[str] | None = None,
) -> ShardIndexState:
    """Construct inverted bitmasks per certification code for a single lab shard."""
    tombstones = tombstoned_rigs or set()
    ordered = sorted((r for r in records if r.shard_id == shard_id), key=lambda x: x.rig_id)
    state = ShardIndexState(shard_id=shard_id, gen_id=gen_id, policy_hash=policy_hash)

    for bit_idx, rec in enumerate(ordered):
        state.rig_to_bit[rec.rig_id] = bit_idx
        state.bit_to_rig[bit_idx] = rec.rig_id
        state.free_minutes_by_rig[rec.rig_id] = rec.total_free_minutes
        bit_flag = 1 << bit_idx
        for cert in rec.certs:
            c_key = cert.strip().upper()
            state.cert_bitmasks[c_key] = state.cert_bitmasks.get(c_key, 0) | bit_flag
        if rec.rig_id in tombstones:
            state.tombstone_mask |= bit_flag
    return state


def intersect_cert_masks(
    state: ShardIndexState,
    required_certs: tuple[str, ...],
) -> tuple[int, list[str]]:
    """Intersect qualification bitmasks and exclude tombstoned rigs with ~tombstone_mask."""
    if not state.rig_to_bit:
        return 0, []
    all_mask = (1 << len(state.rig_to_bit)) - 1
    mask = all_mask
    for cert in required_certs:
        c_key = cert.strip().upper()
        mask &= state.cert_bitmasks.get(c_key, 0)
    mask &= ~state.tombstone_mask

    rigs: list[str] = []
    for bit_idx in sorted(state.bit_to_rig):
        if mask & (1 << bit_idx):
            rigs.append(state.bit_to_rig[bit_idx])
    return mask, rigs


def query_cache_digest(
    shard_id: str,
    gen_id: str,
    policy_hash: str,
    required_certs: tuple[str, ...],
) -> str:
    """Compute cache key binding query to shard, active generation, and policy hash."""
    return sha256_canonical(
        {
            "shard_id": shard_id,
            "gen_id": gen_id,
            "policy_hash": policy_hash,
            "certs": sorted(c.upper() for c in required_certs),
        }
    )
