"""Check a merged PR's source and complete workflow attempt before reusing CI."""

import json
import os
from pathlib import PurePosixPath
import re
import subprocess

LOOKUP = "Look for a passing PR run"


def api(path):
    return json.loads(subprocess.check_output(["gh", "api", path], text=True))


def reusable_changes(files):
    """Keep cache inputs and the rules deciding eligibility on fresh checks."""
    if not 0 < len(files) < 300:
        return False
    for change in files:
        if change["status"] not in ("added", "modified", "removed", "renamed"):
            return False
        # Binary files, mode-only edits and incomplete patches need a full run.
        lines = change.get("patch", "").split("\n")
        if (not change["changes"] or sum(line.startswith(("+", "-")) for line in lines)
                != change["changes"]):
            return False
        paths = [change["filename"]]
        if change["status"] == "renamed" or "previous_filename" in change:
            paths.append(change["previous_filename"])
        for path in paths:
            if (not path or path.startswith((".github/", "dev/shared", "dev/passed-pr",
                                            "dev/test-passed-pr", ".cargo/"))
                    or PurePosixPath(path).name in ("Cargo.lock", "Cargo.toml", "rust-toolchain",
                                                   "rust-toolchain.toml")):
                return False
    return True


def exact_jobs(page, run, expected):
    jobs = page["jobs"]
    return (len(jobs) == page["total_count"] == len(expected)
            and all(job["run_id"] == run["id"] and job["run_attempt"] == run["run_attempt"]
                    and job["head_sha"] == run["head_sha"] and job["status"] == "completed"
                    for job in jobs)
            and {job["name"]: job["conclusion"] for job in jobs} == expected)


def same_merge(commit, sha, before, head, tree):
    return (commit["sha"] == sha and commit["tree"]["sha"] == tree
            and [parent["sha"] for parent in commit["parents"]] == [before, head])


def tested_revision(run, repo, workflow, number, before, head):
    """The called workflow records the merge ref even after PR links disappear."""
    if (run["event"] != "pull_request" or run["path"] != ".github/workflows/ci.yml"
            or run["head_sha"] != head or run["status"] != "completed"
            or run["conclusion"] != "success"):
        return None
    links = run["pull_requests"]
    if links != []:
        if len(links) != 1:
            return None
        link = links[0]
        if (link["number"] != number or link["head"]["sha"] != head
                or link["base"]["ref"] != "master" or link["base"]["sha"] != before):
            return None
    refs = run["referenced_workflows"]
    if len(refs) != 1:
        return None
    ref = refs[0]
    sha = ref["sha"]
    if (re.fullmatch("[0-9a-f]{40}", sha) and ref["ref"] == f"refs/pull/{number}/merge"
            and ref["path"] == f"{repo}/.github/workflows/{workflow}@{sha}"):
        return sha
    return None


def decide(get, repo, sha, before, workflow, checks):
    """Use a single merged PR and the newest run. Lookup errors propagate to CI."""
    root = f"repos/{repo}"
    comparison = get(f"{root}/compare/{before}...{sha}")
    if comparison["merge_base_commit"]["sha"] != before or not reusable_changes(comparison["files"]):
        return False, "change requires fresh checks"

    pulls = get(f"{root}/commits/{sha}/pulls")
    if len(pulls) != 1:
        return False, "missing or ambiguous PR"
    pull = pulls[0]
    number, head = pull["number"], pull["head"]["sha"]
    if (not all(re.fullmatch("[0-9a-f]{40}", value) for value in (sha, before, head))
            or not pull["merged_at"] or pull["merge_commit_sha"] != sha
            or pull["base"]["ref"] != "master" or pull["base"]["sha"] != before):
        return False, "different merge or base"

    commits = f"{root}/git/commits"
    source = get(f"{commits}/{head}")
    tree = source["tree"]["sha"]
    if (source["sha"] != head or not re.fullmatch("[0-9a-f]{40}", tree)
            or not same_merge(get(f"{commits}/{sha}"), sha, before, head, tree)):
        return False, "merge differs from PR head or parents"

    endpoint = f"{root}/actions/workflows/ci.yml/runs?head_sha={head}&event=pull_request"
    runs = get(endpoint)["workflow_runs"]
    if not runs:
        return False, "missing PR run"
    run = runs[0]
    tested = tested_revision(run, repo, workflow, number, before, head)
    if not tested or not same_merge(get(f"{commits}/{tested}"), tested, before, head, tree):
        return False, "latest run does not prove this PR and tree"

    expected = {LOOKUP: "skipped", **dict.fromkeys(checks, "success")}
    if not checks or len(expected) != len(checks) + 1:
        return False, "invalid job policy"
    attempt = f"{root}/actions/runs/{run['id']}/attempts/{run['run_attempt']}"
    if not exact_jobs(get(f"{attempt}/jobs?per_page=100"), run, expected):
        return False, "incomplete or unexpected jobs"
    latest = get(endpoint)["workflow_runs"][0]
    if (latest["id"] != run["id"] or latest["run_attempt"] != run["run_attempt"]
            or tested_revision(latest, repo, workflow, number, before, head) != tested):
        return False, "run changed during lookup"
    return True, f"PR #{number} passed at {tested}"


def main(workflow, checks):
    passed, reason = decide(api, os.environ["GITHUB_REPOSITORY"], os.environ["GITHUB_SHA"],
                            os.environ["BEFORE"], workflow, checks)
    print(f"{'Skip' if passed else 'Run'} checks: {reason}")
    with open(os.environ["GITHUB_OUTPUT"], "a") as output:
        print(f"passed={str(passed).lower()}", file=output)
