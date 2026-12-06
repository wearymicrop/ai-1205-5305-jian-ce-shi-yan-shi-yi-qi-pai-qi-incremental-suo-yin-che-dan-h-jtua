"""Half-open time-interval [start, end) algebra and effective-window overlap checks."""

from __future__ import annotations

from lab_rig_index.rig_calendar_ingest.contracts import (
    EffectiveWindow,
    TimeSlotInterval,
    WindowOverlapDiagnostic,
)


def merge_half_open(intervals: list[TimeSlotInterval]) -> list[TimeSlotInterval]:
    """Merge overlapping or adjacent [start, end) intervals without double-counting boundary minutes."""
    valid = sorted((iv for iv in intervals if iv.end > iv.start), key=lambda x: (x.start, x.end))
    if not valid:
        return []
    merged: list[TimeSlotInterval] = [valid[0]]
    for curr in valid[1:]:
        prev = merged[-1]
        if curr.start <= prev.end:
            merged[-1] = TimeSlotInterval(prev.start, max(prev.end, curr.end))
        else:
            merged.append(curr)
    return merged


def subtract_half_open(
    base_intervals: list[TimeSlotInterval],
    cut_intervals: list[TimeSlotInterval],
) -> tuple[list[TimeSlotInterval], list[TimeSlotInterval]]:
    """Subtract cut_intervals from base_intervals; return (remaining, removed_overlap)."""
    norm_base = merge_half_open(base_intervals)
    norm_cuts = merge_half_open(cut_intervals)
    if not norm_cuts:
        return norm_base, []

    remaining: list[TimeSlotInterval] = []
    removed: list[TimeSlotInterval] = []
    for base in norm_base:
        cursor = base.start
        for cut in norm_cuts:
            if cut.end <= cursor:
                continue
            if cut.start >= base.end:
                break
            if cut.start > cursor:
                remaining.append(TimeSlotInterval(cursor, min(cut.start, base.end)))
            ov_s = max(cursor, cut.start)
            ov_e = min(base.end, cut.end)
            if ov_e > ov_s:
                removed.append(TimeSlotInterval(ov_s, ov_e))
            cursor = max(cursor, ov_e)
            if cursor >= base.end:
                break
        if cursor < base.end:
            remaining.append(TimeSlotInterval(cursor, base.end))
    return merge_half_open(remaining), merge_half_open(removed)


def intersect_half_open(
    left: list[TimeSlotInterval],
    right: list[TimeSlotInterval],
) -> list[TimeSlotInterval]:
    """Compute exact intersection of two normalized half-open interval lists."""
    a = merge_half_open(left)
    b = merge_half_open(right)
    out: list[TimeSlotInterval] = []
    i, j = 0, 0
    while i < len(a) and j < len(b):
        s = max(a[i].start, b[j].start)
        e = min(a[i].end, b[j].end)
        if e > s:
            out.append(TimeSlotInterval(s, e))
        if a[i].end < b[j].end:
            i += 1
        else:
            j += 1
    return out


def validate_and_partition_intervals(
    raw_pairs: list[tuple[int, int]],
    horizon_minutes: int = 1440,
) -> tuple[list[TimeSlotInterval], list[tuple[int, int, str]]]:
    """Validate half-open bounds, reject end <= start, and merge valid slots."""
    accepted: list[TimeSlotInterval] = []
    rejected: list[tuple[int, int, str]] = []
    for start, end in raw_pairs:
        if end <= start:
            rejected.append((start, end, "INVERTED_OR_ZERO_INTERVAL"))
            continue
        clipped_s = max(0, start)
        clipped_e = min(horizon_minutes, end)
        if clipped_e <= clipped_s:
            rejected.append((start, end, "OUT_OF_HORIZON"))
            continue
        accepted.append(TimeSlotInterval(clipped_s, clipped_e))
    return merge_half_open(accepted), rejected


def detect_effective_overlaps(
    rig_id: str,
    windows: list[EffectiveWindow],
) -> list[WindowOverlapDiagnostic]:
    """Flag any pair of effective schedule windows on the same rig with non-empty intersection."""
    ordered = sorted(windows, key=lambda w: (w.start, w.end, w.eff_id))
    conflicts: list[WindowOverlapDiagnostic] = []
    for idx in range(len(ordered)):
        w1 = ordered[idx]
        if w1.end <= w1.start:
            continue
        for jdx in range(idx + 1, len(ordered)):
            w2 = ordered[jdx]
            if w2.start >= w1.end:
                break
            ov_s = max(w1.start, w2.start)
            ov_e = min(w1.end, w2.end)
            if ov_e > ov_s:
                conflicts.append(
                    WindowOverlapDiagnostic(
                        rig_id=rig_id,
                        left_eff_id=w1.eff_id,
                        right_eff_id=w2.eff_id,
                        overlap_start=ov_s,
                        overlap_end=ov_e,
                    )
                )
    return conflicts
