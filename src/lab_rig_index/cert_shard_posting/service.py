"""Service facade for shard-wise inverted bitmask indexing and tombstone updates."""

from __future__ import annotations

from typing import Any

from lab_rig_index.bench_gen_pointer.service import BenchGenPointerService
from lab_rig_index.cert_shard_posting.contracts import BitmaskQueryResult, ShardIndexState
from lab_rig_index.cert_shard_posting.shard_bitmask import (
    build_shard_bitmasks,
    intersect_cert_masks,
    query_cache_digest,
)
from lab_rig_index.core.generation_store import sha256_canonical
from lab_rig_index.rig_calendar_ingest.contracts import RigCalendarRecord


class CertShardPostingService:
    """Maintain shard-wise inverted bitmasks synchronized with bench_gen_pointer."""

    def __init__(
        self,
        gen_pointer: BenchGenPointerService | None = None,
        policy: dict[str, Any] | None = None,
    ) -> None:
        self.gen_pointer = gen_pointer
        self.policy_hash = sha256_canonical((policy or {}).get("shard_index", {"rrf_k": 60}))
        self._shards: dict[str, ShardIndexState] = {}
        self._query_cache: dict[str, BitmaskQueryResult] = {}

    def set_policy_hash(self, new_policy_hash: str) -> None:
        """Update policy hash and drop stale cached query entries."""
        if new_policy_hash != self.policy_hash:
            self.policy_hash = new_policy_hash
            self._query_cache.clear()

    def build_index(
        self,
        records: dict[str, RigCalendarRecord],
        gen_id: str,
        tombstoned_rigs: set[str] | None = None,
    ) -> dict[str, ShardIndexState]:
        """Build inverted bitmask states across all shards present in records."""
        shard_ids = sorted({r.shard_id for r in records.values()})
        self._shards.clear()
        self._query_cache.clear()
        rec_list = list(records.values())
        for sid in shard_ids:
            self._shards[sid] = build_shard_bitmasks(
                shard_id=sid,
                records=rec_list,
                gen_id=gen_id,
                policy_hash=self.policy_hash,
                tombstoned_rigs=tombstoned_rigs,
            )
        return dict(self._shards)

    def tombstone_rig(self, shard_id: str, rig_id: str, new_gen_id: str) -> bool:
        """Mark rig_id as tombstoned in shard bitmask and advance generation stamp."""
        state = self._shards.get(shard_id)
        if state is None or rig_id not in state.rig_to_bit:
            return False
        bit_pos = state.rig_to_bit[rig_id]
        state.tombstone_mask |= (1 << bit_pos)
        state.gen_id = new_gen_id
        self._query_cache.clear()
        return True

    def clear_tombstone(self, shard_id: str, rig_id: str, new_gen_id: str) -> bool:
        """Clear tombstone bit for rig_id after recalibration and update generation stamp."""
        state = self._shards.get(shard_id)
        if state is None or rig_id not in state.rig_to_bit:
            return False
        bit_pos = state.rig_to_bit[rig_id]
        state.tombstone_mask &= ~(1 << bit_pos)
        state.gen_id = new_gen_id
        self._query_cache.clear()
        return True

    def query_eligible_rigs(
        self,
        shard_id: str,
        required_certs: tuple[str, ...],
        use_cache: bool = True,
    ) -> BitmaskQueryResult:
        """Query eligible non-tombstoned rigs for required_certs with generation cache validation."""
        state = self._shards.get(shard_id)
        active_gen = self.gen_pointer.current_gen_id() if self.gen_pointer else (state.gen_id if state else "")
        if state is None:
            return BitmaskQueryResult(
                shard_id=shard_id,
                gen_id=active_gen,
                required_certs=required_certs,
                eligible_mask=0,
                tombstone_mask=0,
                eligible_rig_ids=(),
                cache_hit=False,
                cache_key=query_cache_digest(shard_id, active_gen, self.policy_hash, required_certs),
            )

        effective_gen = active_gen or state.gen_id
        c_key = query_cache_digest(shard_id, effective_gen, self.policy_hash, required_certs)
        if use_cache and c_key in self._query_cache:
            cached = self._query_cache[c_key]
            return BitmaskQueryResult(
                shard_id=cached.shard_id,
                gen_id=cached.gen_id,
                required_certs=cached.required_certs,
                eligible_mask=cached.eligible_mask,
                tombstone_mask=cached.tombstone_mask,
                eligible_rig_ids=cached.eligible_rig_ids,
                cache_hit=True,
                cache_key=cached.cache_key,
            )

        mask, rigs = intersect_cert_masks(state, required_certs)
        result = BitmaskQueryResult(
            shard_id=shard_id,
            gen_id=effective_gen,
            required_certs=required_certs,
            eligible_mask=mask,
            tombstone_mask=state.tombstone_mask,
            eligible_rig_ids=tuple(rigs),
            cache_hit=False,
            cache_key=c_key,
        )
        if use_cache:
            self._query_cache[c_key] = result
        return result

    def shard_state(self, shard_id: str) -> ShardIndexState | None:
        """Inspect current shard index state."""
        return self._shards.get(shard_id)
