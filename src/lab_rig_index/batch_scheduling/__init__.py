"""Persisted batch scheduling with machine-hour reconciliation.

Public entry points:

* :class:`BatchScheduleService` -- coordinate allocation, WAL booking, remaining
  machine-hour records, generation snapshot, and conservation reconciliation;
* batch planning contracts re-exported from :mod:`lab_rig_index.assay_slot_planner`;
* :class:`BatchScheduleReceipt` / :class:`BatchReconciliation`.
"""

from lab_rig_index.assay_slot_planner.batch import (
    STRATEGY_BATCH_OPTIMAL,
    STRATEGY_URGENT_FIRST,
    BatchAssignment,
    BatchOrder,
    BatchPlanResult,
    BatchRejection,
    BatchSlotOption,
    allocate_batch,
    recall_all_placements,
    verify_assignments_disjoint,
)
from lab_rig_index.batch_scheduling.contracts import (
    BatchReconciliation,
    BatchRigReconciliation,
    BatchScheduleReceipt,
)
from lab_rig_index.batch_scheduling.service import BatchScheduleService

__all__ = [
    "BatchScheduleService",
    "BatchScheduleReceipt",
    "BatchReconciliation",
    "BatchRigReconciliation",
    "BatchOrder",
    "BatchAssignment",
    "BatchRejection",
    "BatchPlanResult",
    "BatchSlotOption",
    "STRATEGY_BATCH_OPTIMAL",
    "STRATEGY_URGENT_FIRST",
    "allocate_batch",
    "recall_all_placements",
    "verify_assignments_disjoint",
]
