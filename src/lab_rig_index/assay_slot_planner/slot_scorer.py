"""Scale-invariant RRF/quantile fusion, IPS debiasing, LogSumExp, and batch-invariant scoring."""

from __future__ import annotations

import math

from lab_rig_index.assay_slot_planner.contracts import (
    CandidateSlot,
    PlanEvalCase,
    PlanEvalReport,
    PlannedSlotScore,
)


def logsumexp_stable(values: list[float]) -> float:
    """Compute log(sum(exp(v))) shifted by max(values) to avoid +/-500 overflow/underflow."""
    if not values:
        raise ValueError("logsumexp_stable requires non-empty input")
    peak = max(values)
    if math.isinf(peak):
        return peak
    total = sum(math.exp(v - peak) for v in values)
    return peak + math.log(total)


def masked_softmax_stable(logits: list[float], mask: list[bool]) -> list[float]:
    """Compute softmax only across valid masked positions; masked positions receive 0.0."""
    active_idx = [i for i, flag in enumerate(mask) if flag]
    if not active_idx:
        return [0.0 for _ in logits]
    active_logits = [logits[i] for i in active_idx]
    lse = logsumexp_stable(active_logits)
    out = [0.0 for _ in logits]
    raw_probs = [math.exp(logits[i] - lse) for i in active_idx]
    denom = sum(raw_probs)
    if denom <= 0.0 or not math.isfinite(denom):
        uniform = 1.0 / len(active_idx)
        for idx in active_idx:
            out[idx] = uniform
        return out
    for idx, prob in zip(active_idx, raw_probs):
        out[idx] = prob / denom
    return out


def _channel_ranks_and_quantiles(values: list[float]) -> tuple[list[float], list[float]]:
    """Assign 1-based descending average ranks and [0, 1] quantiles invariant to positive scaling."""
    n = len(values)
    if n == 0:
        return [], []
    order = sorted(range(n), key=lambda i: -values[i])
    ranks = [0.0] * n
    quantiles = [0.0] * n
    pos = 0
    while pos < n:
        end = pos + 1
        while end < n and abs(values[order[end]] - values[order[pos]]) <= 1e-12:
            end += 1
        avg_rank = sum(range(pos + 1, end + 1)) / (end - pos)
        for k in range(pos, end):
            idx = order[k]
            ranks[idx] = avg_rank
            quantiles[idx] = 1.0 if n == 1 else (n - avg_rank) / (n - 1)
        pos = end
    return ranks, quantiles


def score_single_request_slots(
    candidates: list[CandidateSlot],
    rrf_k: int = 60,
    ips_power: float = 0.65,
    weights: dict[str, float] | None = None,
    logit_bound: float = 500.0,
) -> list[PlannedSlotScore]:
    """Score valid candidate slots for a single request using RRF + quantile + IPS debiasing."""
    valid_indices = [i for i, c in enumerate(candidates) if c.is_valid]
    if not valid_indices:
        return []

    active = [candidates[i] for i in valid_indices]
    w_cfg = weights or {"rrf": 0.45, "z_calibrated": 0.35, "ips_adjusted": 0.20}
    w_rrf = float(w_cfg.get("rrf", 0.45))
    w_quant = float(w_cfg.get("z_calibrated", 0.35))
    w_ips = float(w_cfg.get("ips_adjusted", 0.20))

    r_cert, q_cert = _channel_ranks_and_quantiles([c.cert_fit_score for c in active])
    r_turn, q_turn = _channel_ranks_and_quantiles([c.turnaround_proximity for c in active])
    r_pass, q_pass = _channel_ranks_and_quantiles([c.pass_log_odds for c in active])

    fused_logits: list[float] = []
    intermediates: list[tuple[float, float, float]] = []
    for i, cand in enumerate(active):
        rrf_val = (
            1.0 / (rrf_k + r_cert[i])
            + 1.0 / (rrf_k + r_turn[i])
            + 1.0 / (rrf_k + r_pass[i])
        )
        quant_val = (q_cert[i] + q_turn[i] + q_pass[i]) / 3.0
        # IPS weight boosts high-quality rigs buried at deeper exposure ranks
        ips_w = (max(1, cand.exposure_rank)) ** ips_power
        raw_logit = (w_rrf * rrf_val * 25.0) + (w_quant * quant_val * 4.0) + (w_ips * math.log1p(ips_w) * (quant_val + 0.1))
        bounded = max(-logit_bound, min(logit_bound, raw_logit))
        fused_logits.append(bounded)
        intermediates.append((rrf_val, quant_val, ips_w))

    probs = masked_softmax_stable(fused_logits, [True] * len(fused_logits))
    scored = [
        PlannedSlotScore(
            rig_id=cand.rig_id,
            start_min=cand.start_min,
            end_min=cand.end_min,
            rrf_score=round(rrf_val, 6),
            quantile_score=round(quant_val, 6),
            ips_weight=round(ips_w, 6),
            fused_logit=round(logit, 6),
            selection_prob=round(prob, 6),
        )
        for cand, (rrf_val, quant_val, ips_w), logit, prob in zip(
            active, intermediates, fused_logits, probs
        )
    ]
    scored.sort(key=lambda s: (-s.fused_logit, s.rig_id, s.start_min))
    return scored


def evaluate_slot_predictions(cases: list[PlanEvalCase], k: int = 3) -> PlanEvalReport:
    """Evaluate slot planner MRR, NDCG@K, and HitRate@K safely with empty-positive protection."""
    if k <= 0:
        raise ValueError("k must be positive")
    status_map: dict[str, str] = {}
    mrrs: list[float] = []
    ndcgs: list[float] = []
    hits_list: list[float] = []
    empty_cnt = 0

    for case in cases:
        pos = set(case.positive_rigs)
        if not pos:
            empty_cnt += 1
            status_map[case.query_id] = "EMPTY_POSITIVES"
            continue
        status_map[case.query_id] = "EVALUATED"
        top_k = list(case.predicted_rigs[:k])
        rel = [1 if r in pos else 0 for r in top_k]
        hits_list.append(1.0 if any(rel) else 0.0)

        rr = 0.0
        for rank, flag in enumerate(rel, start=1):
            if flag:
                rr = 1.0 / rank
                break
        mrrs.append(rr)

        dcg = sum(flag / math.log2(rank + 1) for rank, flag in enumerate(rel, start=1))
        idcg = sum(1.0 / math.log2(rank + 1) for rank in range(1, min(len(pos), k) + 1))
        ndcgs.append((dcg / idcg) if idcg > 0 else 0.0)

    eval_cnt = len(cases) - empty_cnt
    return PlanEvalReport(
        total_queries=len(cases),
        evaluated_queries=eval_cnt,
        empty_positive_queries=empty_cnt,
        mean_mrr=round((sum(mrrs) / eval_cnt) if eval_cnt else 0.0, 6),
        mean_ndcg_at_k=round((sum(ndcgs) / eval_cnt) if eval_cnt else 0.0, 6),
        hit_rate_at_k=round((sum(hits_list) / eval_cnt) if eval_cnt else 0.0, 6),
        per_query_status=status_map,
    )
