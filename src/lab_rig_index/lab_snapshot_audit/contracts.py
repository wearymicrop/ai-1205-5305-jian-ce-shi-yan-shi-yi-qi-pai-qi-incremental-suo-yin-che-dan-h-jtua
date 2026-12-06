"""Data contracts for machine-hour conservation and snapshot parity auditing."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class RigHourBalance:
    """Per-instrument machine-hour conservation accounting."""

    rig_id: str
    initial_total_minutes: int
    current_free_minutes: int
    active_booked_minutes: int
    quarantined_minutes: int
    reaped_reclaimed_minutes: int
    accounted_minutes: int
    balanced: bool


@dataclass(frozen=True)
class ConservationReport:
    """Cross-module audit verifying machine-hour conservation and WAL/JSON parity."""

    audit_id: str
    gen_id: str
    conserved: bool
    pointer_parity_ok: bool
    total_initial_minutes: int
    total_accounted_minutes: int
    rig_balances: tuple[RigHourBalance, ...]
    report_sha256: str
    diagnostics: tuple[str, ...] = field(default_factory=tuple)
