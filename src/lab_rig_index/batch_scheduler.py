"""Convenience facade for batch scheduling (alternative import path).

The canonical implementation lives in
:mod:`lab_rig_index.batch_scheduling.service` (persisted orchestration) and
:mod:`lab_rig_index.assay_slot_planner.batch` (pure allocation).  This module exists so
callers can import the capability under the concise ``batch_scheduler`` name.
"""

from __future__ import annotations

from lab_rig_index.assay_slot_planner.batch import (
    STRATEGY_BATCH_OPTIMAL,
    STRATEGY_URGENT_FIRST,
    BatchAssignment,
    BatchOrder,
    BatchPlanResult,
    BatchRejection,
    allocate_batch,
    recall_all_placements,
    verify_assignments_disjoint,
)
from lab_rig_index.batch_scheduling.contracts import BatchReconciliation, BatchScheduleReceipt
from lab_rig_index.batch_scheduling.service import BatchScheduleService as BatchScheduler

__all__ = [
    "BatchScheduler",
    "BatchScheduleService",
    "BatchScheduleReceipt",
    "BatchReconciliation",
    "BatchOrder",
    "BatchAssignment",
    "BatchRejection",
    "BatchPlanResult",
    "STRATEGY_BATCH_OPTIMAL",
    "STRATEGY_URGENT_FIRST",
    "allocate_batch",
    "recall_all_placements",
    "verify_assignments_disjoint",
]
