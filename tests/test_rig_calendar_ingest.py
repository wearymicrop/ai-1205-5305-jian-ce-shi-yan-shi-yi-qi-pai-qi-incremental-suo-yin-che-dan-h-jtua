"""Unit tests for rig_calendar_ingest subpackage."""

from __future__ import annotations

import unittest

from lab_rig_index.rig_calendar_ingest import RigCalendarIngestService, TimeSlotInterval


class TestRigCalendarIngest(unittest.TestCase):
    """Tests for half-open [start, end) algebra and overlapping effective windows."""

    def setUp(self) -> None:
        self.svc = RigCalendarIngestService()

    def test_adjacent_half_open_intervals_merge_without_double_count(self) -> None:
        """Adjacent [60, 120) and [120, 180) merge to 120 minutes without double-counting 120."""
        res = self.svc.ingest_rigs(
            [
                {
                    "rig_id": "RIG-A",
                    "shard_id": "CHEM-LCMS",
                    "certs": ["CNAS-01"],
                    "free_intervals": [
                        {"start": 60, "end": 120},
                        {"start": 120, "end": 180},
                    ],
                }
            ]
        )
        rec = res.records["RIG-A"]
        self.assertEqual(rec.free_intervals, (TimeSlotInterval(60, 180),))
        self.assertEqual(rec.total_free_minutes, 120)

    def test_inverted_and_zero_length_intervals_rejected(self) -> None:
        """Zero-length [200, 200) and inverted [300, 240) intervals are rejected."""
        res = self.svc.ingest_rigs(
            [
                {
                    "rig_id": "RIG-B",
                    "shard_id": "CHEM-LCMS",
                    "certs": ["CNAS-01"],
                    "free_intervals": [
                        {"start": 200, "end": 200},
                        {"start": 300, "end": 240},
                        {"start": 100, "end": 160},
                    ],
                }
            ]
        )
        rec = res.records["RIG-B"]
        self.assertEqual(rec.total_free_minutes, 60)
        self.assertEqual(len(rec.rejected_intervals), 2)
        self.assertTrue(all(r[2] == "INVERTED_OR_ZERO_INTERVAL" for r in rec.rejected_intervals))

    def test_overlapping_effective_windows_flagged(self) -> None:
        """Overlapping effective windows emit OVERLAPPING_EFFECTIVE_WINDOW conflict."""
        res = self.svc.ingest_rigs(
            [
                {
                    "rig_id": "RIG-C",
                    "shard_id": "METAL-ICP",
                    "certs": ["CNAS-02"],
                    "free_intervals": [{"start": 0, "end": 240}],
                    "effective_windows": [
                        {"eff_id": "E1", "start": 0, "end": 480, "version": 1},
                        {"eff_id": "E2", "start": 420, "end": 960, "version": 2},
                    ],
                }
            ]
        )
        self.assertEqual(res.overlap_conflict_count, 1)
        ov = res.records["RIG-C"].overlap_diagnostics[0]
        self.assertEqual(ov.reason_code, "OVERLAPPING_EFFECTIVE_WINDOW")
        self.assertEqual((ov.overlap_start, ov.overlap_end), (420, 480))

    def test_adjacent_effective_windows_do_not_conflict(self) -> None:
        """Half-open effective windows [0, 720) and [720, 1440) share no overlap."""
        res = self.svc.ingest_rigs(
            [
                {
                    "rig_id": "RIG-D",
                    "shard_id": "METAL-ICP",
                    "certs": ["CNAS-02"],
                    "free_intervals": [{"start": 0, "end": 120}],
                    "effective_windows": [
                        {"eff_id": "E1", "start": 0, "end": 720, "version": 1},
                        {"eff_id": "E2", "start": 720, "end": 1440, "version": 1},
                    ],
                }
            ]
        )
        self.assertEqual(res.overlap_conflict_count, 0)

    def test_subtract_half_open_preserves_minute_conservation(self) -> None:
        """Subtracting a cut interval splits [60, 300) cleanly with exact minute sum."""
        free = (TimeSlotInterval(60, 300),)
        remaining, removed = self.svc.subtract_intervals(free, [TimeSlotInterval(120, 180)])
        self.assertEqual(remaining, [TimeSlotInterval(60, 120), TimeSlotInterval(180, 300)])
        self.assertEqual(removed, [TimeSlotInterval(120, 180)])
        rem_mins = sum(iv.minutes for iv in remaining)
        cut_mins = sum(iv.minutes for iv in removed)
        self.assertEqual(rem_mins + cut_mins, 240)

    def test_find_matching_windows_respects_min_duration(self) -> None:
        """Only windows >= min_duration within [window_start, window_end) are returned."""
        free = (TimeSlotInterval(0, 40), TimeSlotInterval(100, 220))
        hits = self.svc.find_matching_windows(free, 20, 200, min_duration=60)
        self.assertEqual(hits, [TimeSlotInterval(100, 200)])


if __name__ == "__main__":
    unittest.main()
