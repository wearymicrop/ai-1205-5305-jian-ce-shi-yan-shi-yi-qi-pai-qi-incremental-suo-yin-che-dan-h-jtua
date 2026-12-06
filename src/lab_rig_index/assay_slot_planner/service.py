"""Service facade for batch-invariant assay slot planning and offline evaluation."""

from __future__ import annotations

from typing import Any, Sequence

from lab_rig_index.assay_slot_planner.batch import (
    DEFAULT_MAX_SEARCH_NODES,
    STRATEGY_BATCH_OPTIMAL,
    BatchOrder,
    BatchPlanResult,
    BatchSlotOption,
    RawPlacement,
    allocate_batch,
    build_blocking_occupied_map,
    recall_all_placements,
)
from lab_rig_index.assay_slot_planner.contracts import (
    AssayRequest,
    CandidateSlot,
    PlanEvalCase,
    PlanEvalReport,
    PlanResult,
)
from lab_rig_index.assay_slot_planner.slot_scorer import (
    evaluate_slot_predictions,
    logsumexp_stable,
    masked_softmax_stable,
    score_single_request_slots,
)
from lab_rig_index.bench_gen_pointer.service import BenchGenPointerService
from lab_rig_index.cert_shard_posting.service import CertShardPostingService
from lab_rig_index.rig_calendar_ingest.contracts import RigCalendarRecord
from lab_rig_index.rig_calendar_ingest.service import RigCalendarIngestService


class AssaySlotPlannerService:
    """Plan and rank eligible instrument slots with RRF/IPS calibration and batch invariance."""

    def __init__(
        self,
        shard_posting: CertShardPostingService,
        calendar_ingest: RigCalendarIngestService,
        gen_pointer: BenchGenPointerService | None = None,
        policy: dict[str, Any] | None = None,
    ) -> None:
        self.shard_posting = shard_posting
        self.calendar_ingest = calendar_ingest
        self.gen_pointer = gen_pointer
        cfg = (policy or {}).get("slot_planner", {})
        shard_cfg = (policy or {}).get("shard_index", {})
        self.rrf_k = int(shard_cfg.get("rrf_k", 60))
        self.ips_power = float(cfg.get("ips_power", 0.65))
        self.channel_weights = dict(cfg.get("channel_weights", {"rrf": 0.45, "z_calibrated": 0.35, "ips_adjusted": 0.20}))
        self.logit_bound = float(cfg.get("logit_bound", 500.0))
        batch_cfg = (policy or {}).get("batch_scheduling", {})
        self.batch_default_strategy = str(batch_cfg.get("default_strategy", STRATEGY_BATCH_OPTIMAL))
        self.batch_max_search_nodes = int(batch_cfg.get("max_search_nodes", DEFAULT_MAX_SEARCH_NODES))

    def _cert_fit(self, rec: RigCalendarRecord, request: AssayRequest | BatchOrder, slot_minutes: int, cert_score_scale: float) -> float:
        required = {c.upper() for c in request.required_certs}
        cert_overlap = len(set(rec.certs) & required)
        return (50.0 + 25.0 * cert_overlap + 0.05 * slot_minutes) * cert_score_scale

    def build_candidates_for_request(
        self,
        request: AssayRequest,
        rig_records: dict[str, RigCalendarRecord],
        cert_score_scale: float = 1.0,
    ) -> tuple[list[CandidateSlot], str]:
        """Query shard inverted bitmask and extract matching half-open candidate slots.

        Every sufficient free segment on every eligible rig is recalled (not just the
        first window), so later idle windows remain available to callers.
        """
        bitmask_res = self.shard_posting.query_eligible_rigs(
            shard_id=request.shard_id,
            required_certs=request.required_certs,
        )
        candidates: list[CandidateSlot] = []
        win_len = max(1, request.window_end - request.window_start)
        for rig_id in bitmask_res.eligible_rig_ids:
            rec = rig_records.get(rig_id)
            if rec is None:
                continue
            windows = self.calendar_ingest.find_matching_windows(
                rec.free_intervals,
                request.window_start,
                request.window_end,
                min_duration=request.duration_minutes,
            )
            if not windows:
                continue
            for slot in windows:
                cert_fit = self._cert_fit(rec, request, slot.minutes, cert_score_scale)
                proximity = max(0.0, 1.0 - (slot.start - request.window_start) / win_len)
                candidates.append(
                    CandidateSlot(
                        rig_id=rig_id,
                        start_min=slot.start,
                        end_min=min(slot.end, slot.start + request.duration_minutes),
                        cert_fit_score=cert_fit,
                        turnaround_proximity=round(proximity, 6),
                        pass_log_odds=rec.pass_log_odds,
                        exposure_rank=rec.exposure_rank,
                        is_valid=True,
                    )
                )
        return candidates, bitmask_res.gen_id

    def plan_request(
        self,
        request: AssayRequest,
        rig_records: dict[str, RigCalendarRecord],
        cert_score_scale: float = 1.0,
    ) -> PlanResult:
        """Plan and score eligible instrument slots for one AssayRequest."""
        candidates, gen_id = self.build_candidates_for_request(
            request=request,
            rig_records=rig_records,
            cert_score_scale=cert_score_scale,
        )
        return self.score_candidates(request.request_id, gen_id, candidates)

    def _placement_candidate(
        self,
        order: BatchOrder,
        placement: RawPlacement,
        rec: RigCalendarRecord,
        cert_score_scale: float,
    ) -> CandidateSlot:
        """Build scoring features for one concrete recalled placement."""
        win_len = max(1, order.window_end - order.window_start)
        cert_fit = self._cert_fit(rec, order, placement.segment_window_minutes, cert_score_scale)
        proximity = max(0.0, 1.0 - (placement.start_min - order.window_start) / win_len)
        return CandidateSlot(
            rig_id=placement.rig_id,
            start_min=placement.start_min,
            end_min=placement.end_min,
            cert_fit_score=cert_fit,
            turnaround_proximity=round(proximity, 6),
            pass_log_odds=rec.pass_log_odds,
            exposure_rank=rec.exposure_rank,
            is_valid=True,
        )

    def build_batch_placement_options(
        self,
        order: BatchOrder,
        rig_records: dict[str, RigCalendarRecord],
        occupied_by_rig: dict[str, list[Any]] | None = None,
        cert_score_scale: float = 1.0,
    ) -> tuple[list[BatchSlotOption], str]:
        """Recall every concrete placement for one batch order and score it with the fused scorer."""
        bitmask_res = self.shard_posting.query_eligible_rigs(
            shard_id=order.shard_id,
            required_certs=order.required_certs,
        )
        placements = recall_all_placements(
            order=order,
            eligible_rig_ids=bitmask_res.eligible_rig_ids,
            rig_records=rig_records,
            occupied_by_rig=occupied_by_rig,
        )
        candidates: list[CandidateSlot] = []
        for placement in placements:
            rec = rig_records.get(placement.rig_id)
            if rec is None:
                continue
            candidates.append(
                self._placement_candidate(order, placement, rec, cert_score_scale)
            )
        scored = score_single_request_slots(
            candidates=candidates,
            rrf_k=self.rrf_k,
            ips_power=self.ips_power,
            weights=self.channel_weights,
            logit_bound=self.logit_bound,
        )
        options = [
            BatchSlotOption(
                order_id=order.request_id,
                rig_id=slot.rig_id,
                start_min=slot.start_min,
                end_min=slot.end_min,
                fused_logit=slot.fused_logit,
                selection_prob=slot.selection_prob,
                score_rank=rank,
            )
            for rank, slot in enumerate(scored, start=1)
        ]
        return options, bitmask_res.gen_id

    def plan_batch(
        self,
        orders: Sequence[Any],
        rig_records: dict[str, RigCalendarRecord],
        *,
        strategy: str | None = None,
        batch_id: str = "BATCH",
        existing_bookings: Sequence[dict[str, Any]] | None = None,
        cert_score_scale: float = 1.0,
        max_search_nodes: int | None = None,
    ) -> BatchPlanResult:
        """Coordinate a cohort of same-qualification orders into a conflict-free batch plan.

        Every feasible placement across all eligible rigs and all sufficient segments is
        recalled, scored with the same calibrated fusion as single-request planning, and
        then allocated globally.  ``BATCH_OPTIMAL`` maximises accepted orders (enabling a
        whole-batch zero rejection by yielding preferred ranks); ``URGENT_FIRST`` lets
        urgent orders claim the earliest best-score window first.  Existing persisted
        bookings are honoured as occupancy.  The returned plan never overlaps on a rig.
        """
        batch_orders = [BatchOrder.coerce(order) for order in orders]
        chosen_strategy = strategy or self.batch_default_strategy
        occupied_by_rig = build_blocking_occupied_map(existing_bookings or ())
        options_by_order: dict[str, list[BatchSlotOption]] = {}
        gen_id = ""
        for order in batch_orders:
            options, order_gen = self.build_batch_placement_options(
                order=order,
                rig_records=rig_records,
                occupied_by_rig=occupied_by_rig,
                cert_score_scale=cert_score_scale,
            )
            options_by_order[order.request_id] = options
            gen_id = order_gen or gen_id
        return allocate_batch(
            batch_orders,
            options_by_order,
            batch_id=batch_id,
            gen_id=gen_id,
            strategy=chosen_strategy,
            max_search_nodes=self.batch_max_search_nodes if max_search_nodes is None else max_search_nodes,
        )

    # Backwards/descriptor-friendly alias for callers naming the operation explicitly.
    plan_batch_schedule = plan_batch

    def score_candidates(
        self,
        request_id: str,
        gen_id: str,
        candidates: list[CandidateSlot],
    ) -> PlanResult:
        """Score an explicit list of CandidateSlot entries (respecting is_valid mask)."""
        scored = score_single_request_slots(
            candidates=candidates,
            rrf_k=self.rrf_k,
            ips_power=self.ips_power,
            weights=self.channel_weights,
            logit_bound=self.logit_bound,
        )
        if not scored:
            return PlanResult(
                request_id=request_id,
                gen_id=gen_id,
                status="NO_ELIGIBLE_SLOTS",
                ranked_slots=(),
                diagnostics=("NO_ELIGIBLE_SLOTS",),
            )
        return PlanResult(
            request_id=request_id,
            gen_id=gen_id,
            status="PLANNED",
            ranked_slots=tuple(scored),
            diagnostics=(),
        )

    def score_batch(
        self,
        batch_items: list[tuple[str, str, list[CandidateSlot]]],
    ) -> list[PlanResult]:
        """Batch-invariant scoring across heterogeneous padded request batches."""
        return [
            self.score_candidates(request_id=req_id, gen_id=gen_id, candidates=cands)
            for req_id, gen_id, cands in batch_items
        ]

    def stabilize_logits(self, logits: list[float], mask: list[bool] | None = None) -> dict[str, Any]:
        """Compute LogSumExp and masked Softmax safely under extreme +/-500 logits."""
        eff_mask = [True] * len(logits) if mask is None else mask
        active = [v for v, f in zip(logits, eff_mask) if f]
        lse = logsumexp_stable(active) if active else 0.0
        probs = masked_softmax_stable(logits, eff_mask)
        return {"logsumexp": lse, "probabilities": probs}

    def evaluate_offline(self, cases: list[PlanEvalCase], k: int = 3) -> PlanEvalReport:
        """Run offline IR evaluation over planner recommendations."""
        return evaluate_slot_predictions(cases, k=k)
