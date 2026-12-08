"""Exercise OPTIMIZE and snapshot reads on real, temporary Delta tables."""

import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from compact_delta import benchmark  # noqa: E402


class DeltaCompactionTests(unittest.TestCase):
    def setUp(self):
        scratch = TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.source = self.root / "events"
        self.out = self.root / "results" / "summary.json"

    def write_events(self, batches):
        for i in range(batches):
            rows = pa.table({"type": ["StudyUploaded", "DraftStored"], "ts": [i * 60.0, i * 60.0 + 1]})
            write_deltalake(str(self.source), rows, mode="append", engine="rust")

    def test_compacts_copy_and_checks_same_queries_without_mutating_source(self):
        self.write_events(batches=6)
        original = {p.relative_to(self.source): p.read_bytes() for p in self.source.rglob("*") if p.is_file()}
        summary = benchmark(self.source, self.out, repeats=3)

        self.assertEqual(summary["rows"], 12)
        self.assertTrue(summary["identical_query_results"])
        self.assertEqual(summary["before"]["active_files"], 6)
        self.assertEqual(summary["after"]["active_files"], 1)
        self.assertEqual(summary["active_files_removed"], 5)
        self.assertEqual(summary["after"]["version"], summary["before"]["version"] + 1)
        self.assertEqual(len(summary["before"]["query_ms"]), 3)
        self.assertEqual(len(summary["after"]["query_ms"]), 3)
        self.assertEqual(json.loads(self.out.read_text()), summary)
        self.assertEqual(list(self.out.parent.iterdir()), [self.out])
        self.assertEqual({p.relative_to(self.source): p.read_bytes() for p in self.source.rglob("*") if p.is_file()},
                         original)
        self.assertEqual(DeltaTable(str(self.source)).to_pyarrow_table().num_rows, 12)

    def test_reports_no_file_reduction_on_single_file_table(self):
        self.write_events(batches=1)
        summary = benchmark(self.source, self.out, repeats=1)
        self.assertEqual(summary["active_files_removed"], 0)
        self.assertEqual(summary["before"]["version"], summary["after"]["version"])
        self.assertTrue(summary["identical_query_results"])

    def test_rejects_output_inside_source(self):
        self.write_events(batches=1)
        with self.assertRaisesRegex(ValueError, "outside the source"):
            benchmark(self.source, self.source / "summary.json", repeats=1)
        self.assertFalse((self.source / "summary.json").exists())


if __name__ == "__main__":
    unittest.main()
