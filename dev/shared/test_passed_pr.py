"""Offline workflow receipts and altered controls for master reuse."""

import copy
import unittest

from shared.passed_pr import decide, inventory, verdict

BASE, HEAD, MERGE, TESTED, TREE = (c * 40 for c in "abcde")
ROOT = "repos/o/r"
COMPARE = f"{ROOT}/compare/{BASE}...{MERGE}"
PULLS = f"{ROOT}/commits/{MERGE}/pulls"
RUNS = f"{ROOT}/actions/workflows/ci.yml/runs?head_sha={HEAD}&event=pull_request"
JOBS = f"{ROOT}/actions/runs/42/attempts/2/jobs?per_page=100"
COMMITS = f"{ROOT}/git/commits"
LOOKUP = "Look for a passing PR run"
CHANGE = {"filename": "src/lib.rs", "status": "modified", "changes": 2, "patch": "@@ -1 +1 @@\n-a\n+b"}


def receipt(workflow, checks, prose=False):
    pull = {"number": 7, "merged_at": "now", "merge_commit_sha": MERGE,
            "base": {"ref": "master", "sha": BASE}, "head": {"sha": HEAD}}
    ref = {"path": f"o/r/.github/workflows/{workflow}@{TESTED}",
           "ref": "refs/pull/7/merge", "sha": TESTED}
    run = {"id": 42, "run_attempt": 2, "event": "pull_request", "head_sha": HEAD,
           "path": ".github/workflows/ci.yml", "status": "completed", "conclusion": "success",
           "pull_requests": [], "referenced_workflows": [ref]}
    skipped = {LOOKUP, *checks} if prose else {LOOKUP, "checks / Guidance"}
    jobs = [{"name": name, "run_id": 42, "run_attempt": 2, "head_sha": HEAD,
             "status": "completed", "conclusion": "skipped" if name in skipped else "success"}
            for name in [LOOKUP, *checks, "Select checks", "checks / Guidance", "CI result"]]
    return {
        COMPARE: {"merge_base_commit": {"sha": BASE},
                  "files": [dict(CHANGE, filename="AGENTS.md") if prose else CHANGE]},
        PULLS: [pull], RUNS: {"workflow_runs": [run]},
        JOBS: {"total_count": len(jobs), "jobs": jobs},
        f"{COMMITS}/{HEAD}": {"sha": HEAD, "tree": {"sha": TREE}},
        **{f"{COMMITS}/{sha}": {"sha": sha, "tree": {"sha": TREE},
                                "parents": [{"sha": BASE}, {"sha": HEAD}]}
           for sha in (MERGE, TESTED)},
    }


class PassedPr(unittest.TestCase):
    def setUp(self):
        self.checks = ("checks / native", "checks / matrix (normal)", "checks / matrix (optimized)")
        self.data = receipt("native.yml", self.checks)

    def passed(self, get=None):
        return decide(get or self.data.__getitem__, "o/r", MERGE, BASE, "native.yml", self.checks)[0]

    def test_matching_merge_ref_with_and_without_pr_link(self):
        self.assertTrue(self.passed())
        link = self.data[PULLS][0].copy()
        self.data[RUNS]["workflow_runs"][0]["pull_requests"] = [link]
        self.assertTrue(self.passed())
        for fields in ({"number": 8}, {"base": {"ref": "topic", "sha": BASE}},
                       {"base": {"ref": "master", "sha": HEAD}}, {"head": {"sha": BASE}}):
            with self.subTest(fields=fields):
                self.data[RUNS]["workflow_runs"][0]["pull_requests"] = [dict(link, **fields)]
                self.assertFalse(self.passed())

    def test_refresh_inputs_and_ambiguous_changes(self):
        comparison = self.data[COMPARE]
        for path in ("Cargo.lock", "sub/Cargo.toml", "rust-toolchain.toml", ".cargo/config.toml",
                     ".github/workflows/ci.yml", "dev/shared/passed_pr.py", "dev/passed-pr"):
            for change in ({"status": "modified", "filename": path},
                           {"status": "renamed", "filename": "other", "previous_filename": path}):
                with self.subTest(change=change):
                    comparison["files"] = [CHANGE | change]
                    self.assertFalse(self.passed())
        for files in ([], [dict(CHANGE, status="unknown")], [dict(CHANGE, patch="")],
                      [dict(CHANGE, patch="@@ -1 +1 @@\n-a")],
                      [dict(CHANGE, filename=str(i)) for i in range(300)]):
            comparison["files"] = files
            self.assertFalse(self.passed())
        comparison["files"] = [CHANGE]
        comparison["merge_base_commit"]["sha"] = HEAD
        self.assertFalse(self.passed())

    def test_wrong_pr_or_run(self):
        pull = self.data[PULLS][0]
        run = self.data[RUNS]["workflow_runs"][0]
        ref = run["referenced_workflows"][0]
        for pulls in ([], [pull, pull], [dict(pull, merged_at=None)], [dict(pull, number=8)],
                      [dict(pull, merge_commit_sha=HEAD)], [dict(pull, base={"ref": "topic"})],
                      [dict(pull, base={"ref": "master", "sha": HEAD})]):
            with self.subTest(pulls=pulls):
                self.data[PULLS] = pulls
                self.assertFalse(self.passed())
        self.data[PULLS] = [pull]
        self.data[RUNS]["workflow_runs"] = []
        self.assertFalse(self.passed())
        for fields in ({"event": "push"}, {"path": ".github/workflows/release.yml"},
                       {"head_sha": BASE}, {"status": "in_progress"}, {"conclusion": None},
                       {"conclusion": "failure"}, {"conclusion": "cancelled"},
                       {"referenced_workflows": []}, {"referenced_workflows": [ref, ref]},
                       {"referenced_workflows": [dict(ref, ref="refs/pull/8/merge")]},
                       {"referenced_workflows": [dict(ref, path="other")]},
                       {"referenced_workflows": [dict(ref, sha="invalid")]}):
            with self.subTest(fields=fields):
                self.data[RUNS]["workflow_runs"] = [dict(run, **fields), run]
                self.assertFalse(self.passed())

    def test_wrong_commit_tree_or_parent_order(self):
        for sha in (MERGE, HEAD, TESTED):
            key = f"{COMMITS}/{sha}"
            original = self.data[key]
            for fields in ({"sha": BASE}, {"tree": {"sha": BASE}},
                           {"parents": [{"sha": HEAD}, {"sha": BASE}]}):
                if sha == HEAD and "parents" in fields:
                    continue
                with self.subTest(sha=sha, fields=fields):
                    self.data[key] = dict(original, **fields)
                    self.assertFalse(self.passed())
            self.data[key] = original

    def test_exact_jobs_from_one_complete_attempt(self):
        jobs = self.data[JOBS]["jobs"]
        self.data[JOBS]["total_count"] += 1
        self.assertFalse(self.passed())
        for bad in ([], jobs[:1], jobs[1:], jobs[:-1], jobs + [jobs[0]],
                    jobs[:-1] + [jobs[1]], [dict(jobs[0], conclusion="success"), *jobs[1:]],
                    jobs + [dict(jobs[1], name="checks / extra")]):
            with self.subTest(names=[job["name"] for job in bad]):
                self.data[JOBS] = {"total_count": len(bad), "jobs": bad}
                self.assertFalse(self.passed())
        for fields in ({"name": "checks / other"}, {"conclusion": "skipped"},
                       {"conclusion": "failure"}, {"conclusion": None}, {"conclusion": "cancelled"},
                       {"run_id": 43}, {"run_attempt": 1}, {"head_sha": BASE}, {"status": "queued"}):
            with self.subTest(fields=fields):
                bad = [jobs[0], dict(jobs[1], **fields), *jobs[2:]]
                self.data[JOBS] = {"total_count": len(bad), "jobs": bad}
                self.assertFalse(self.passed())

    def test_guidance_reuse_needs_the_same_plan_and_substantive_success(self):
        self.data = receipt("native.yml", self.checks, prose=True)
        self.assertFalse(self.passed())

        def reuse():
            return decide(self.data.__getitem__, "o/r", MERGE, BASE, "native.yml",
                          self.checks, guides=("AGENTS.md",))[0]

        self.assertTrue(reuse())
        self.data[COMPARE]["files"].append(CHANGE)
        self.assertFalse(reuse())
        self.data[COMPARE]["files"].pop()
        jobs = self.data[JOBS]["jobs"]
        for job in jobs:
            original = job["conclusion"]
            job["conclusion"] = "skipped" if original == "success" else "success"
            self.assertFalse(reuse(), job["name"])
            job["conclusion"] = original
        jobs.pop(-2)
        self.data[JOBS]["total_count"] -= 1
        self.assertFalse(reuse())

    def test_documentation_reuse_requires_matching_policy_and_jobs(self):
        data = receipt("native.yml", self.checks, prose=True)
        for path in ("desktop/README.md", ".github/pull_request_template.md", ".github/workflows/ci.yml"):
            with self.subTest(path=path):
                data[COMPARE]["files"] = [dict(CHANGE, filename=path)]
                args = (data.__getitem__, "o/r", MERGE, BASE, "native.yml", self.checks)
                self.assertEqual(decide(*args, guides=(path,))[0], not path.endswith(".yml"))
                self.assertFalse(decide(*args, guides=("AGENTS.md",))[0])
                self.assertFalse(decide(*args)[0])

    def test_live_verdict(self):
        for prose in (False, True):
            data = receipt("native.yml", self.checks, prose)
            run = data[RUNS]["workflow_runs"][0]
            page = data[JOBS]
            expected = inventory(self.checks, prose)

            def result():
                return verdict(data.__getitem__, "o/r", run, expected)

            self.assertFalse(result())
            page["jobs"][-1].update(status="in_progress", conclusion=None)
            self.assertTrue(result())
            for job in page["jobs"]:
                original = job.copy()
                for fields in ({"conclusion": "failure"}, {"status": "queued"}, {"run_attempt": 1}):
                    job.update(fields)
                    self.assertFalse(result(), job["name"])
                    job.update(original)
            page["total_count"] += 1
            self.assertFalse(result())

    def test_master_reuse_and_fallback(self):
        common = {"Select checks": "skipped", LOOKUP: "success", "CI result": "success"}
        self.assertEqual(inventory(self.checks, False, push=True, reused=True),
                         {**common, "checks": "skipped"})
        self.assertEqual(inventory(self.checks, False, push=True),
                         {**common, "checks / Guidance": "skipped", **dict.fromkeys(self.checks, "success")})
        with self.assertRaises(ValueError):
            inventory(self.checks, False, reused=True)

    def test_invalid_policy(self):
        for self.checks in ((), (LOOKUP,), ("checks / a", "checks / a")):
            self.data = receipt("native.yml", self.checks)
            with self.assertRaises(ValueError):
                self.passed()

    def test_new_run_or_attempt_during_lookup(self):
        for fields in ({"id": 43}, {"run_attempt": 3}, {"conclusion": "failure"}):
            data = copy.deepcopy(self.data)

            def get(endpoint):
                if endpoint == JOBS:
                    data[RUNS]["workflow_runs"][0].update(fields)
                return copy.deepcopy(data[endpoint])

            with self.subTest(fields=fields):
                self.assertFalse(self.passed(get))

    def test_failed_lookup_raises(self):
        # The workflow treats a failed lookup step as no reuse.
        del self.data[PULLS]
        with self.assertRaises(KeyError):
            self.passed()
