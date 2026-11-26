"""Offset boundary and timestamp-scope checks for the record-audit tool."""
import importlib.util
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location('performance_audit', Path(__file__).resolve().parents[1] / 'tools/audit_performance_records.py')
audit = importlib.util.module_from_spec(spec)
spec.loader.exec_module(audit)


class OffsetAudit(unittest.TestCase):
    def row(self, end=11, processed=10, partition=0):
        return dict(topic='example-events', partition=partition,
                    kafka_end_offset_exclusive=end, spark_success_end_offset_exclusive=processed)

    def test_exclusive_offsets_have_no_extra_plus_one(self):
        self.assertEqual(audit.offset_lag([self.row()])['total_offset_lag'], 1)

    def test_caught_up_is_zero_only_when_both_positions_exist(self):
        self.assertEqual(audit.offset_lag([self.row(11, 11)])['total_offset_lag'], 0)

    def test_missing_processed_offset_is_unknown(self):
        self.assertIsNone(audit.offset_lag([self.row(processed=None)])['total_offset_lag'])

    def test_empty_snapshot_is_not_zero(self):
        self.assertIsNone(audit.offset_lag([])['total_offset_lag'])

    def test_partition_sum_is_scoped(self):
        self.assertEqual(audit.offset_lag([self.row(), self.row(20, 17, 1)])['total_offset_lag'], 4)

    def test_mismatched_position_is_rejected(self):
        with self.assertRaises(ValueError):
            audit.offset_lag([self.row(10, 11)])

    def test_duplicate_partition_is_rejected(self):
        with self.assertRaises(ValueError):
            audit.offset_lag([self.row(), self.row()])

    def test_boolean_or_negative_offsets_are_rejected(self):
        for invalid in (True, -1):
            with self.assertRaises(ValueError):
                audit.offset_lag([self.row(end=invalid)])


class TimeAudit(unittest.TestCase):
    def test_exact_saved_microsecond_span(self):
        self.assertEqual(audit.timestamp_span_seconds('2000-01-01T00:00:00.000000Z', '2000-01-01T00:00:09.661119Z'), 9.661119)

    def test_naive_clock_is_rejected(self):
        with self.assertRaises(ValueError):
            audit.timestamp_span_seconds('2000-01-01T00:00:00', '2000-01-01T00:00:01')

    def test_negative_span_is_rejected(self):
        with self.assertRaises(ValueError):
            audit.timestamp_span_seconds('2000-01-01T00:00:01Z', '2000-01-01T00:00:00Z')


if __name__ == '__main__':
    unittest.main()
