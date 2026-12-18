"""Offline scoreboard controls. Run: python3 -B -m unittest discover -s dev/bench -p 'test_*.py'."""

import copy
import json
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
import unittest


SCRIPT = Path(__file__).with_name("scoreboard")
scoreboard = runpy.run_path(str(SCRIPT))
summarize = scoreboard["summarize"]


class ScoreboardTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="scoreboard-test-")
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        self.environment = (
            "a" * 40 + "\n" + "b" * 40 + " 512 3 1000 "
            "MANY_AUTHORS=0 RUST_FIRST=0 SHUFFLE_SEED=13\n"
            "rustc 1.100.1 (test)\nv26.15.0\nArchitecture: x86_64\nModel name: fixture\n"
        )
        # Paired ratios 1, 10, 100; ratio of medians would be 1.
        self.rows = []
        for mode in ("js", "wasm"):
            for i, (ts, rust) in enumerate(((1, 1), (100, 10), (1000, 10))):
                self.rows.append(dict(mode=mode, i=i,
                                     ts=dict.fromkeys(("import", "dense", "sparse", "exact"), ts),
                                     rust=dict.fromkeys(("import", "dense", "sparse", "exact"), rust)))

    def save(self):
        (self.directory / "environment").write_text(self.environment)
        (self.directory / "samples.jsonl").write_text(
            "".join(json.dumps(row) + "\n" for row in self.rows))

    def report(self):
        self.save()
        return summarize(self.directory)

    def test_paired_median_absolute_times_and_threshold(self):
        report = self.report()
        self.assertEqual(len(report["results"]), 8)
        row = report["results"][0]
        self.assertEqual(row["paired_ts_over_rust"], dict(median=10, min=1, max=100))
        self.assertEqual(row["ts_batch_ms"]["median"], 100)
        self.assertEqual(row["rust_batch_ms"]["median"], 10)
        self.assertEqual((row["pairs_at_least_100x"], row["pairs_below_100x"]), (1, 2))
        self.assertFalse(row["median_at_least_100x"])
        self.assertNotIn("ts_query_us", row)
        self.assertEqual(report["results"][1]["ts_query_us"]["median"], 100)
        self.assertEqual(report["rust_revision"], "a" * 40)
        self.assertEqual(report["ts_revision"], "b" * 40)
        self.assertEqual(len(report["evidence_sha256"]["samples.jsonl"]), 64)

    def test_even_pairs_and_verifiers_stay_separate(self):
        self.environment = self.environment.replace("512 3 1000", "512 2 1000")
        self.rows = [r for r in self.rows if r["i"] < 2]
        for row in self.rows:
            if row["mode"] == "wasm":
                row["ts"] = dict.fromkeys(row["ts"], 1000)
                row["rust"] = dict.fromkeys(row["rust"], 1)
        report = self.report()["results"]
        self.assertEqual(report[0]["paired_ts_over_rust"]["median"], 5.5)
        self.assertEqual(report[4]["paired_ts_over_rust"]["median"], 1000)
        self.assertTrue(report[4]["median_at_least_100x"])

    def test_mixed_workloads(self):
        self.environment = self.environment.replace("MANY_AUTHORS=0", "MANY_AUTHORS=1")
        for row in self.rows:
            for worker in ("ts", "rust"):
                row[worker].update(dict.fromkeys(("group", "common", "rare", "absent"), 1))
        self.assertEqual(len(self.report()["results"]), 16)

    def test_incomplete_duplicate_or_unknown_pairs(self):
        original = copy.deepcopy(self.rows)
        for rows in (original[:-1], original[:3], original + [original[0]],
                     [dict(original[0], mode="other")] + original[1:],
                     [dict(original[0], i=True)] + original[1:],
                     [dict(original[0], i=3)] + original[1:],
                     [dict(original[0], i=-1)] + original[1:], []):
            with self.subTest(rows=rows), self.assertRaisesRegex(ValueError, "pairs|pair index|mode"):
                self.rows = rows
                self.report()

    @unittest.skipUnless(sys.platform == "linux", "Linux address-space limits required")
    def test_large_incomplete_pair_count_fails_with_bounded_resources(self):
        self.environment = self.environment.replace("512 3 1000", "512 5000000 1000")
        self.rows = [dict(self.rows[0], mode=mode, i=i)
                     for mode in ("js", "wasm") for i in range(5)]
        self.save()
        # Keep a regression safe: the old completeness check allocates millions
        # of integers. Limit only the child, including its startup and imports.
        limited_cli = """
import resource
import runpy
import sys
resource.setrlimit(resource.RLIMIT_AS, (64 * 1024 * 1024, 64 * 1024 * 1024))
resource.setrlimit(resource.RLIMIT_CPU, (3, 3))
script, directory, *options = sys.argv[1:]
sys.argv = [script, directory, *options]
runpy.run_path(script, run_name="__main__")
"""
        for options in ([], ["--json"]):
            with self.subTest(options=options):
                result = subprocess.run(
                    [sys.executable, "-B", "-c", limited_cli, str(SCRIPT),
                     str(self.directory), *options],
                    capture_output=True, text=True, timeout=5)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertEqual(result.stdout, "")
                self.assertEqual(result.stderr,
                                 "scoreboard: samples.jsonl: incomplete js pairs, "
                                 "expected 5000000, got 5\n")

    def test_incomparable_workloads(self):
        for worker in ("ts", "rust"):
            for replacement in ({}, {"import": 1}, [], dict(self.rows[0][worker], extra=1)):
                with self.subTest(worker=worker, replacement=replacement):
                    rows = copy.deepcopy(self.rows)
                    self.rows[0][worker] = replacement
                    with self.assertRaisesRegex(ValueError, "incomparable"):
                        self.report()
                    self.rows = rows

    def test_bad_times(self):
        for value in (0, -1, float("nan"), float("inf"), True, "2", None):
            with self.subTest(value=value):
                self.rows[0]["ts"]["import"] = value
                with self.assertRaisesRegex(ValueError, "finite positive"):
                    self.report()

    def test_ratio_overflow_and_underflow(self):
        for ts, rust in ((1e308, 1e-308), (1e-308, 1e308)):
            self.rows[0]["ts"]["import"] = ts
            self.rows[0]["rust"]["import"] = rust
            with self.assertRaisesRegex(ValueError, "ratio"):
                self.report()

    def test_invalid_environment(self):
        original = self.environment
        for environment in ("", original.replace("a" * 40, "abc"),
                            original.replace("\n" + "b" * 40, "\n M src/store.rs\n" + "b" * 40),
                            original.replace("512 3", "0 3"),
                            original.replace("512 3", "65537 3"),
                            original.replace("rustc ", "missing "),
                            original.replace("v26.15.0", "unknown"),
                            original.replace("Architecture:", "missing:")):
            with self.subTest(environment=environment), self.assertRaisesRegex(ValueError, "environment"):
                self.environment = environment
                self.report()

    def test_bad_json_and_duplicate_fields(self):
        self.save()
        for data in ('{', '{}\n', 'null\n', '\n', '{"i":0,"i":1}\n'):
            with self.subTest(data=data):
                (self.directory / "samples.jsonl").write_text(data)
                with self.assertRaisesRegex(ValueError, "samples.jsonl"):
                    summarize(self.directory)

    def test_cli_reports_or_fails_without_partial_output(self):
        self.save()
        result = subprocess.run([sys.executable, str(SCRIPT), str(self.directory), "--json"],
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(json.loads(result.stdout)["results"]), 8)
        result = subprocess.run([sys.executable, str(SCRIPT), str(self.directory)],
                                capture_output=True, text=True)
        self.assertIn("Pairs hit/miss", result.stdout)
        self.assertIn("No global score", result.stdout)
        (self.directory / "samples.jsonl").unlink()
        result = subprocess.run([sys.executable, str(SCRIPT), str(self.directory)],
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stdout, "")
        self.assertIn("samples.jsonl", result.stderr)
        # Multiple input directories cannot silently mix unlike revisions or parameters.
        result = subprocess.run([sys.executable, str(SCRIPT), str(self.directory), str(self.directory)],
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 2)


if __name__ == "__main__":
    unittest.main()
