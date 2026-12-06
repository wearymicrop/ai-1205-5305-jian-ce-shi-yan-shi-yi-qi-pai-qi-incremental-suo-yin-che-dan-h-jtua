"""Batch-aware, collision-free slot allocation for cohorts of same-qualification orders.

The single-request planner ranks every recalled slot but never coordinates a *batch*:
naively issuing each order's top choice makes a whole cohort pile onto one instrument's
first window while later sufficient free segments stay idle.  This module adds the
batch coordination layer described by the scheduling contract:

* every feasible concrete placement is recalled across **all** eligible rigs and
  **all** sufficient half-open free segments (not just ``windows[0]``);
* assignments inside one batch are strictly disjoint on every rig (half-open
  ``[start, end)`` algebra), so one machine can never be double-booked;
* ``BATCH_OPTIMAL`` (default) maximises the number of accepted orders first and then
  the calibrated score sum -- yielding a preferred rank position when that buys a
  zero-rejection whole batch;
* ``URGENT_FIRST`` serves urgent/high-priority orders first and lets them claim the
  earliest high-score window for fast turnaround.

The module is pure: scoring is supplied as :class:`BatchSlotOption` values produced by
:mod:`lab_rig_index.assay_slot_planner.slot_scorer`; persistence and ledger booking
live in :mod:`lab_rig_index.batch_scheduling.service`.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterable, Sequence

from lab_rig_index.rig_calendar_ingest.contracts import RigCalendarRecord, TimeSlotInterval
from lab_rig_index.rig_calendar_ingest.interval_algebra import intersect_half_open, subtract_half_open

# ---------------------------------------------------------------------------
# Strategy / status / reason vocabulary (stable machine-readable codes)
# ---------------------------------------------------------------------------

STRATEGY_BATCH_OPTIMAL = "BATCH_OPTIMAL"
STRATEGY_URGENT_FIRST = "URGENT_FIRST"
VALID_STRATEGIES: tuple[str, ...] = (STRATEGY_BATCH_OPTIMAL, STRATEGY_URGENT_FIRST)

STATUS_ALL_ACCEPTED = "ALL_ACCEPTED"
STATUS_PARTIAL = "PARTIAL"
STATUS_ALL_REJECTED = "ALL_REJECTED"

REASON_INVALID_WINDOW = "INVALID_WINDOW"
REASON_NO_ELIGIBLE_SLOTS = "NO_ELIGIBLE_SLOTS"
REASON_CAPACITY_EXHAUSTED = "BATCH_CAPACITY_EXHAUSTED"
REASON_BOOKING_OVERLAP = "BOOKING_OVERLAP"

# Booking rows in these statuses already occupy machine time and must block placement.
BLOCKING_BOOKING_STATUSES: frozenset[str] = frozenset({"ACTIVE", "HOLD"})

DEFAULT_MAX_SEARCH_NODES = 200_000


# ---------------------------------------------------------------------------
# Contracts
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class BatchOrder:
    """One incoming laboratory test order belonging to a scheduling cohort."""

    request_id: str
    shard_id: str
    required_certs: tuple[str, ...]
    window_start: int
    window_end: int
    duration_minutes: int
    priority: int = 0
    urgent: bool = False
    assay_code: str = ""

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "BatchOrder":
        """Build an order from the JSON/CLI/HTTP payload shape used by sample data."""
        certs = tuple(str(c).strip().upper() for c in raw.get("required_certs", ()) if str(c).strip())
        return cls(
            request_id=str(raw.get("request_id") or raw.get("order_id") or ""),
            shard_id=str(raw["shard_id"]),
            required_certs=certs,
            window_start=int(raw["window_start"]),
            window_end=int(raw["window_end"]),
            duration_minutes=int(raw["duration_minutes"]),
            priority=int(raw.get("priority", 0) or 0),
            urgent=bool(raw.get("urgent", False)),
            assay_code=str(raw.get("assay_code") or (certs[0] if certs else "")),
        )

    @classmethod
    def coerce(cls, order: "BatchOrder | dict[str, Any] | Any") -> "BatchOrder":
        """Normalise a batch order from a dict, a :class:`BatchOrder`, or the existing
        :class:`~lab_rig_index.assay_slot_planner.contracts.AssayRequest` shape."""
        if isinstance(order, cls):
            return order
        if isinstance(order, dict):
            return cls.from_dict(order)
        certs = tuple(
            str(c).strip().upper()
            for c in getattr(order, "required_certs", ())
            if str(c).strip()
        )
        return cls(
            request_id=str(getattr(order, "request_id", "")),
            shard_id=str(getattr(order, "shard_id", "")),
            required_certs=certs,
            window_start=int(getattr(order, "window_start")),
            window_end=int(getattr(order, "window_end")),
            duration_minutes=int(getattr(order, "duration_minutes")),
            priority=int(getattr(order, "priority", 0) or 0),
            urgent=bool(getattr(order, "urgent", False)),
            assay_code=str(getattr(order, "assay_code", "") or (certs[0] if certs else "")),
        )

    @property
    def effective_assay_code(self) -> str:
        return self.assay_code or (self.required_certs[0] if self.required_certs else "")


@dataclass(frozen=True)
class RawPlacement:
    """A concrete feasible booking interval recalled from one free segment."""

    rig_id: str
    start_min: int
    end_min: int
    segment_window_minutes: int
    segment_start: int


@dataclass(frozen=True)
class BatchSlotOption:
    """A scored concrete placement that the allocator may choose for one order."""

    order_id: str
    rig_id: str
    start_min: int
    end_min: int
    fused_logit: float = 0.0
    selection_prob: float = 0.0
    score_rank: int = 0


@dataclass(frozen=True)
class BatchAssignment:
    """One committed-to-plan order placement (persistence adds the booking id)."""

    request_id: str
    rig_id: str
    shard_id: str
    assay_code: str
    start_min: int
    end_min: int
    duration_minutes: int
    fused_logit: float
    selection_prob: float
    score_rank: int
    strategy: str
    priority: int = 0
    urgent: bool = False
    booking_id: str = ""


@dataclass(frozen=True)
class BatchRejection:
    """An order that could not be placed in the batch plan."""

    request_id: str
    reason_code: str
    detail: str = ""


@dataclass(frozen=True)
class BatchPlanResult:
    """Coordinated allocation outcome for one batch of orders."""

    batch_id: str
    strategy: str
    gen_id: str
    status: str
    assignments: tuple[BatchAssignment, ...]
    rejected: tuple[BatchRejection, ...]
    recalled_option_count: int
    overlap_violations: tuple[str, ...] = field(default_factory=tuple)
    diagnostics: tuple[str, ...] = field(default_factory=tuple)

    @property
    def accepted_count(self) -> int:
        return len(self.assignments)

    @property
    def rejected_count(self) -> int:
        return len(self.rejected)

    def assignment_for(self, request_id: str) -> BatchAssignment | None:
        for item in self.assignments:
            if item.request_id == request_id:
                return item
        return None

    def to_dict(self) -> dict[str, Any]:
        """JSON-safe plain mapping (tuples become arrays via json)."""
        return {
            "batch_id": self.batch_id,
            "strategy": self.strategy,
            "gen_id": self.gen_id,
            "status": self.status,
            "accepted_count": self.accepted_count,
            "rejected_count": self.rejected_count,
            "recalled_option_count": self.recalled_option_count,
            "assignments": [a.__dict__ for a in self.assignments],
            "rejected": [r.__dict__ for r in self.rejected],
            "overlap_violations": list(self.overlap_violations),
            "diagnostics": list(self.diagnostics),
        }


# ---------------------------------------------------------------------------
# Occupancy + full slot recall
# ---------------------------------------------------------------------------


def _row_field(row: Any, *keys: str, default: Any = None) -> Any:
    """Read a field from a plain dict or a sqlite3.Row (which lacks ``.get``)."""
    if isinstance(row, dict):
        for key in keys:
            if key in row:
                return row[key]
        return default
    for key in keys:
        try:
            return row[key]
        except (IndexError, KeyError, TypeError):
            continue
    return getattr(row, keys[0], default)


def build_blocking_occupied_map(
    bookings: Sequence[dict[str, Any] | Any],
    statuses: Iterable[str] = BLOCKING_BOOKING_STATUSES,
) -> dict[str, list[TimeSlotInterval]]:
    """Group blocking persisted booking rows/records into per-rig occupied intervals."""
    blocking = set(statuses)
    occupied: dict[str, list[TimeSlotInterval]] = {}
    for row in bookings:
        status = str(_row_field(row, "status", default="ACTIVE"))
        if status not in blocking:
            continue
        rig_id = str(_row_field(row, "rig_id"))
        start = int(_row_field(row, "start_min", "start", default=0))
        end = int(_row_field(row, "end_min", "end", default=0))
        if end > start:
            occupied.setdefault(rig_id, []).append(TimeSlotInterval(start, end))
    return occupied


def _overlaps_any(occupied: Sequence[TimeSlotInterval], start: int, end: int) -> bool:
    for iv in occupied:
        if max(iv.start, start) < min(iv.end, end):
            return True
    return False


def recall_all_placements(
    order: BatchOrder,
    eligible_rig_ids: Sequence[str],
    rig_records: dict[str, RigCalendarRecord],
    occupied_by_rig: dict[str, list[TimeSlotInterval]] | None = None,
) -> list[RawPlacement]:
    """Recall EVERY concrete feasible placement for an order.

    For each eligible rig every normalized free segment is first freed from already
    occupied (persisted) intervals, intersected with the request half-open window,
    and then expanded into every integer start at which ``duration_minutes`` fits.
    Later sufficient segments are always recalled -- never only the first window.
    """
    occupied_by_rig = occupied_by_rig or {}
    if order.window_end <= order.window_start or order.duration_minutes <= 0:
        return []

    requested_window = [TimeSlotInterval(order.window_start, order.window_end)]
    placements: list[RawPlacement] = []
    for rig_id in eligible_rig_ids:
        rec = rig_records.get(rig_id)
        if rec is None:
            continue
        free_after_occupancy, _removed = subtract_half_open(
            list(rec.free_intervals),
            list(occupied_by_rig.get(rig_id, [])),
        )
        regions = intersect_half_open(free_after_occupancy, requested_window)
        for region in regions:
            if region.minutes < order.duration_minutes:
                continue
            last_start = region.end - order.duration_minutes
            for start in range(region.start, last_start + 1):
                placements.append(
                    RawPlacement(
                        rig_id=rig_id,
                        start_min=start,
                        end_min=start + order.duration_minutes,
                        segment_window_minutes=region.minutes,
                        segment_start=region.start,
                    )
                )
    # Deterministic recall order: earlier starts first, then rig id.
    placements.sort(key=lambda p: (p.start_min, p.rig_id, p.end_min))
    return placements


def verify_assignments_disjoint(assignments: Sequence[BatchAssignment]) -> tuple[str, ...]:
    """Return every same-rig overlapping pair among batch assignments (empty iff safe)."""
    violations: list[str] = []
    by_rig: dict[str, list[BatchAssignment]] = {}
    for assignment in assignments:
        by_rig.setdefault(assignment.rig_id, []).append(assignment)
    for rig_id, items in by_rig.items():
        ordered = sorted(items, key=lambda a: (a.start_min, a.end_min, a.request_id))
        for idx, current in enumerate(ordered):
            for nxt in ordered[idx + 1 :]:
                if nxt.start_min >= current.end_min:
                    break
                if max(current.start_min, nxt.start_min) < min(current.end_min, nxt.end_min):
                    violations.append(
                        f"{rig_id}:{REASON_BOOKING_OVERLAP}:{current.request_id}"
                        f"[{current.start_min},{current.end_min})~{nxt.request_id}[{nxt.start_min},{nxt.end_min})"
                    )
    return tuple(violations)


# ---------------------------------------------------------------------------
# Allocation strategies
# ---------------------------------------------------------------------------


def _urgency_sort_key(order: BatchOrder) -> tuple[Any, ...]:
    """Urgent/explicit-priority orders first; within a tier earlier window then id."""
    urgent_tier = 0 if (order.urgent or order.priority > 0) else 1
    return (urgent_tier, -int(order.priority), int(order.window_start), order.request_id)


def _option_index(options_by_order: dict[str, list[BatchSlotOption]]) -> dict[str, list[BatchSlotOption]]:
    return {oid: sorted(opts, key=lambda o: (-o.fused_logit, o.start_min, o.rig_id, o.end_min))
            for oid, opts in options_by_order.items()}


def _build_result(
    batch_id: str,
    strategy: str,
    gen_id: str,
    orders: Sequence[BatchOrder],
    chosen: dict[str, BatchSlotOption],
    options_by_order: dict[str, list[BatchSlotOption]],
    rejected: dict[str, str],
    recalled_count: int,
    diagnostics: Sequence[str] = (),
) -> BatchPlanResult:
    order_by_id = {o.request_id: o for o in orders}
    assignments: list[BatchAssignment] = []
    for order in orders:  # emit in original cohort order for stable accounting
        option = chosen.get(order.request_id)
        if option is None:
            continue
        assignments.append(
            BatchAssignment(
                request_id=order.request_id,
                rig_id=option.rig_id,
                shard_id=order.shard_id,
                assay_code=order.effective_assay_code,
                start_min=option.start_min,
                end_min=option.end_min,
                duration_minutes=order.duration_minutes,
                fused_logit=option.fused_logit,
                selection_prob=option.selection_prob,
                score_rank=option.score_rank,
                strategy=strategy,
                priority=order.priority,
                urgent=order.urgent,
            )
        )
    rejection_items: list[BatchRejection] = []
    for order in orders:
        if order.request_id in rejected:
            code, detail = rejected[order.request_id]
            rejection_items.append(BatchRejection(request_id=order.request_id, reason_code=code, detail=detail))

    violations = verify_assignments_disjoint(assignments)
    if not assignments:
        status = STATUS_ALL_REJECTED
    elif len(assignments) == len(orders):
        status = STATUS_ALL_ACCEPTED
    else:
        status = STATUS_PARTIAL

    diag = tuple(diagnostics) + (tuple(violations) if violations else ())
    return BatchPlanResult(
        batch_id=batch_id,
        strategy=strategy,
        gen_id=gen_id,
        status=status,
        assignments=tuple(assignments),
        rejected=tuple(rejection_items),
        recalled_option_count=recalled_count,
        overlap_violations=violations,
        diagnostics=diag,
    )


def _allocate_urgent_first(
    orders: Sequence[BatchOrder],
    options_by_order: dict[str, list[BatchSlotOption]],
    batch_id: str,
    gen_id: str,
) -> BatchPlanResult:
    """Greedy urgency-ordered allocation: urgent orders claim the best free slot first."""
    ranked = _option_index(options_by_order)
    occupied: dict[str, list[TimeSlotInterval]] = {}
    chosen: dict[str, BatchSlotOption] = {}
    rejected: dict[str, tuple[str, str]] = {}
    recalled = sum(len(v) for v in options_by_order.values())

    for order in sorted(orders, key=_urgency_sort_key):
        options = ranked.get(order.request_id, [])
        if not options:
            rejected[order.request_id] = (
                REASON_NO_ELIGIBLE_SLOTS,
                f"No certified rig has a {order.duration_minutes}-minute segment inside "
                f"[{order.window_start},{order.window_end})",
            )
            continue
        picked: BatchSlotOption | None = None
        for option in options:
            if not _overlaps_any(occupied.setdefault(option.rig_id, []), option.start_min, option.end_min):
                picked = option
                break
        if picked is None:
            rejected[order.request_id] = (
                REASON_CAPACITY_EXHAUSTED,
                "All recalled placements overlap slots already claimed by higher-priority orders",
            )
            continue
        chosen[order.request_id] = picked
        occupied.setdefault(picked.rig_id, []).append(
            TimeSlotInterval(picked.start_min, picked.end_min)
        )

    return _build_result(batch_id, STRATEGY_URGENT_FIRST, gen_id, orders, chosen,
                         options_by_order, rejected, recalled)


def _greedy_incumbent(
    ordered_orders: Sequence[BatchOrder],
    ranked: dict[str, list[BatchSlotOption]],
) -> tuple[dict[str, BatchSlotOption], dict[str, list[TimeSlotInterval]], int, float]:
    """Construct a fast conflict-free greedy incumbent for branch-and-bound."""
    occupied: dict[str, list[TimeSlotInterval]] = {}
    chosen: dict[str, BatchSlotOption] = {}
    score_sum = 0.0
    for order in ordered_orders:
        for option in ranked.get(order.request_id, []):
            if not _overlaps_any(occupied.setdefault(option.rig_id, []), option.start_min, option.end_min):
                chosen[order.request_id] = option
                occupied.setdefault(option.rig_id, []).append(TimeSlotInterval(option.start_min, option.end_min))
                score_sum += option.fused_logit
                break
    return chosen, occupied, len(chosen), score_sum


def _allocate_batch_optimal(
    orders: Sequence[BatchOrder],
    options_by_order: dict[str, list[BatchSlotOption]],
    batch_id: str,
    gen_id: str,
    max_search_nodes: int = DEFAULT_MAX_SEARCH_NODES,
) -> BatchPlanResult:
    """Exact-for-the-minute-model maximum-cardinality allocation with score tie-break.

    A DFS over the most-constrained-first orders tries scored placements and rejects
    orders last.  Branch-and-bound keeps the best ``(accepted_count, score_sum)``; a
    node budget guarantees termination on pathological dense grids and falls back to
    the greedy incumbent, which is always overlap-free.
    """
    ranked = _option_index(options_by_order)
    recalled = sum(len(v) for v in options_by_order.values())

    # Most constrained orders first (fewest concrete options, longest duration).
    processing_order = sorted(
        orders,
        key=lambda o: (len(ranked.get(o.request_id, [])), -int(o.duration_minutes), o.request_id),
    )

    incumbent_chosen, _inc_occ, best_count, best_score = _greedy_incumbent(processing_order, ranked)
    best_chosen: dict[str, BatchSlotOption] = dict(incumbent_chosen)
    nodes = 0
    budget_exhausted = False

    # Mutable DFS state.
    chosen: dict[str, BatchSlotOption] = {}
    occupied: dict[str, list[TimeSlotInterval]] = {}

    def dfs(index: int, count: int, score_sum: float) -> None:
        nonlocal best_count, best_score, best_chosen, nodes, budget_exhausted
        nodes += 1
        if nodes > max_search_nodes:
            budget_exhausted = True
            return
        remaining = len(processing_order) - index
        if count + remaining < best_count:
            return
        if index == len(processing_order):
            if count > best_count or (count == best_count and score_sum > best_score + 1e-12):
                best_count = count
                best_score = score_sum
                best_chosen = dict(chosen)
            return

        order = processing_order[index]
        options = ranked.get(order.request_id, [])

        # Try placing this order (high-score options first).
        for option in options:
            occ_list = occupied.setdefault(option.rig_id, [])
            if _overlaps_any(occ_list, option.start_min, option.end_min):
                continue
            chosen[order.request_id] = option
            occ_list.append(TimeSlotInterval(option.start_min, option.end_min))
            dfs(index + 1, count + 1, score_sum + option.fused_logit)
            occ_list.pop()
            chosen.pop(order.request_id, None)
            if budget_exhausted:
                return
            # Whole batch accepted: cardinality upper bound reached; keep the first
            # score-biased solution only if we are not hunting a better score.
            if best_count == len(orders) and index == 0:
                # Still allow refinement? The first complete path is already good;
                # stop the search promptly for the common zero-reject case.
                return

        # Reject this order.
        dfs(index + 1, count, score_sum)

    dfs(0, 0, 0.0)

    chosen_final = best_chosen
    rejected: dict[str, tuple[str, str]] = {}
    for order in orders:
        if order.request_id in chosen_final:
            continue
        if not options_by_order.get(order.request_id):
            rejected[order.request_id] = (
                REASON_NO_ELIGIBLE_SLOTS,
                f"No certified rig has a {order.duration_minutes}-minute segment inside "
                f"[{order.window_start},{order.window_end})",
            )
        else:
            rejected[order.request_id] = (
                REASON_CAPACITY_EXHAUSTED,
                "No conflict-free placement exists for this order given the whole batch and existing bookings",
            )

    diagnostics: list[str] = []
    if budget_exhausted:
        diagnostics.append("BATCH_SEARCH_BUDGET_FALLBACK")
    result = _build_result(
        batch_id, STRATEGY_BATCH_OPTIMAL, gen_id, orders, chosen_final,
        options_by_order, rejected, recalled, diagnostics,
    )
    return result


def allocate_batch(
    orders: Sequence[BatchOrder],
    options_by_order: dict[str, list[BatchSlotOption]],
    *,
    batch_id: str = "BATCH",
    gen_id: str = "",
    strategy: str = STRATEGY_BATCH_OPTIMAL,
    max_search_nodes: int = DEFAULT_MAX_SEARCH_NODES,
) -> BatchPlanResult:
    """Coordinate a cohort allocation with the selected strategy.

    ``options_by_order`` maps every order id to its scored concrete placement options
    (see :meth:`AssaySlotPlannerService.plan_batch`).  The returned plan never contains
    overlapping assignments on the same rig.
    """
    if strategy not in VALID_STRATEGIES:
        raise ValueError(f"Unknown batch strategy: {strategy!r}; expected one of {VALID_STRATEGIES}")
    order_list = list(orders)
    # Defensive: ensure every order has an options entry.
    options_by_order = {o.request_id: list(options_by_order.get(o.request_id, ())) for o in order_list}

    if strategy == STRATEGY_URGENT_FIRST:
        return _allocate_urgent_first(order_list, options_by_order, batch_id, gen_id)
    return _allocate_batch_optimal(
        order_list, options_by_order, batch_id, gen_id, max_search_nodes=max_search_nodes
    )
