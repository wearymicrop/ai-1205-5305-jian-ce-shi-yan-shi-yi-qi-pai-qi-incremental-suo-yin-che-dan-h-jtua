"""Half-open interval calendar ingestion and effective-window validation."""

from lab_rig_index.rig_calendar_ingest.contracts import (
    EffectiveWindow,
    IngestBatchResult,
    RigCalendarRecord,
    TimeSlotInterval,
    WindowOverlapDiagnostic,
)
from lab_rig_index.rig_calendar_ingest.service import RigCalendarIngestService

__all__ = [
    "EffectiveWindow",
    "IngestBatchResult",
    "RigCalendarIngestService",
    "RigCalendarRecord",
    "TimeSlotInterval",
    "WindowOverlapDiagnostic",
]
