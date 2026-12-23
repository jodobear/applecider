"""Check when CI may reuse a PR result. No network."""
import copy
from pathlib import Path
import runpy
import unittest

decide = runpy.run_path(str(Path(__file__).with_name("passed-pr")))["decide"]
MERGE, HEAD, BEFORE = "m" * 40, "h" * 40, "b" * 40


class PassedPr(unittest.TestCase):
    def setUp(self):
        self.data = {
            f"repos/o/r/compare/{BEFORE}...{MERGE}": {"files": [{"filename": "src/lib.rs"}]},
            f"repos/o/r/git/commits/{MERGE}": {"tree": {"sha": "same"}},
            f"repos/o/r/git/commits/{HEAD}": {"tree": {"sha": "same"}},
            f"repos/o/r/commits/{MERGE}/pulls": [
                {"number": 7, "merged_at": "now", "base": {"ref": "master"}, "head": {"sha": HEAD}}],
            f"repos/o/r/actions/workflows/ci.yml/runs?head_sha={HEAD}&event=pull_request": {
                "workflow_runs": [{"id": 1, "head_sha": HEAD, "conclusion": "success"}]},
            "repos/o/r/actions/runs/1/jobs?per_page=100": {
                "jobs": [{"conclusion": "skipped"}, {"conclusion": "success"}]},
        }
        self.files, _, self.head, self.pulls, self.runs, self.jobs = self.data

    def passed(self, data=None):
        return decide((data or self.data).__getitem__, "o/r", MERGE, BEFORE)[0]

    def test_identical_passing_pr_is_reused(self):
        self.assertTrue(self.passed())

    def test_any_doubt_runs_everything(self):
        run = self.data[self.runs]["workflow_runs"][0]
        pull = self.data[self.pulls][0]
        for path, value in [
            (self.head, {"tree": {"sha": "other"}}),
            (self.pulls, []),
            (self.pulls, [dict(pull, merged_at=None)]),
            (self.pulls, [dict(pull, base={"ref": "topic"})]),
            (self.runs, {"workflow_runs": []}),
            (self.runs, {"workflow_runs": [dict(run, conclusion=None)]}),
            (self.runs, {"workflow_runs": [dict(run, conclusion="failure"), run]}),
            (self.runs, {"workflow_runs": [dict(run, head_sha="x" * 40)]}),
            (self.jobs, {"jobs": [{"conclusion": "skipped"}]}),
            (self.files, {"files": [{"filename": "Cargo.lock"}]}),
            (self.files, {"files": [{"filename": "sub/Cargo.toml"}]}),
            (self.files, {"files": [{"filename": ".github/workflows/ci.yml"}]}),
            (self.files, {"files": [{"filename": "src/lib.rs"}] * 300}),
        ]:
            with self.subTest(path=path, value=str(value)[:80]):
                data = copy.deepcopy(self.data)
                data[path] = value
                self.assertFalse(self.passed(data))

    def test_failed_lookup_raises(self):
        # The workflow treats a failed step as no reuse.
        del self.data[self.pulls]
        with self.assertRaises(KeyError):
            self.passed()


if __name__ == "__main__":
    unittest.main()
