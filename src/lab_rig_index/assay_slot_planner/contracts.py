"""Data contracts for assay slot planning, batch scoring, and IR evaluation."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class AssayRequest:
    """Incoming laboratory testing order requiring certified instrument machine-hours."""

    request_id: str
    shard_id: str
    required_certs: tuple[str, ...]
    window_start: int
    window_end: int
    duration_minutes: int


@dataclass(frozen=True)
class CandidateSlot:
    """Candidate half-open machine-hour slot with heterogeneous channel signals."""

    rig_id: str
    start_min: int
    end_min: int
    cert_fit_score: float
    turnaround_proximity: float
    pass_log_odds: float
    exposure_rank: int
    is_valid: bool = True


@dataclass(frozen=True)
class PlannedSlotScore:
    """Calibrated multi-channel ranking score for one eligible slot."""

    rig_id: str
    start_min: int
    end_min: int
    rrf_score: float
    quantile_score: float
    ips_weight: float
    fused_logit: float
    selection_prob: float


@dataclass(frozen=True)
class PlanResult:
    """Slot planning output for one AssayRequest."""

    request_id: str
    gen_id: str
    status: str  # "PLANNED" | "NO_ELIGIBLE_SLOTS"
    ranked_slots: tuple[PlannedSlotScore, ...]
    diagnostics: tuple[str, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class PlanEvalCase:
    """Offline planner ranking evaluation item."""

    query_id: str
    predicted_rigs: tuple[str, ...]
    positive_rigs: tuple[str, ...]


@dataclass(frozen=True)
class PlanEvalReport:
    """Offline slot ranking evaluation summary with empty-positive safety."""

    total_queries: int
    evaluated_queries: int
    empty_positive_queries: int
    mean_mrr: float
    mean_ndcg_at_k: float
    hit_rate_at_k: float
    per_query_status: dict[str, str]
