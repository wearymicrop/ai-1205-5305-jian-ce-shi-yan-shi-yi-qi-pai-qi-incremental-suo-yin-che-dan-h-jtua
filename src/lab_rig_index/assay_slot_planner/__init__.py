"""Multi-channel calibrated and batch-invariant assay slot planner subpackage."""

from lab_rig_index.assay_slot_planner.batch import (
    REASON_BOOKING_OVERLAP,
    REASON_CAPACITY_EXHAUSTED,
    REASON_NO_ELIGIBLE_SLOTS,
    STATUS_ALL_ACCEPTED,
    STATUS_ALL_REJECTED,
    STATUS_PARTIAL,
    STRATEGY_BATCH_OPTIMAL,
    STRATEGY_URGENT_FIRST,
    BatchAssignment,
    BatchOrder,
    BatchPlanResult,
    BatchRejection,
    BatchSlotOption,
    RawPlacement,
    allocate_batch,
    recall_all_placements,
    verify_assignments_disjoint,
)
from lab_rig_index.assay_slot_planner.contracts import (
    AssayRequest,
    CandidateSlot,
    PlanEvalCase,
    PlanEvalReport,
    PlanResult,
    PlannedSlotScore,
)
from lab_rig_index.assay_slot_planner.service import AssaySlotPlannerService

__all__ = [
    "AssayRequest",
    "AssaySlotPlannerService",
    "CandidateSlot",
    "PlanEvalCase",
    "PlanEvalReport",
    "PlanResult",
    "PlannedSlotScore",
    # Batch cohort coordination
    "BatchOrder",
    "BatchAssignment",
    "BatchRejection",
    "BatchPlanResult",
    "BatchSlotOption",
    "RawPlacement",
    "STRATEGY_BATCH_OPTIMAL",
    "STRATEGY_URGENT_FIRST",
    "STATUS_ALL_ACCEPTED",
    "STATUS_PARTIAL",
    "STATUS_ALL_REJECTED",
    "REASON_NO_ELIGIBLE_SLOTS",
    "REASON_CAPACITY_EXHAUSTED",
    "REASON_BOOKING_OVERLAP",
    "allocate_batch",
    "recall_all_placements",
    "verify_assignments_disjoint",
]
