"""Check a merged PR's source and complete workflow attempt before reusing CI."""

import json
import os
from pathlib import PurePosixPath
import re
import subprocess
import sys

from shared.scope import PR_TEMPLATE, check_docs, check_guidance, check_references, git, guidance

LOOKUP = "Look for a passing PR run"
PLAN = "Select checks"
GUIDANCE = "checks / Guidance"
VERDICT = "CI result"


def inventory(checks, prose, *, push=False, reused=False):
    """The PR result and the master lookup require the same job inventory."""
    if (not checks or len(set(checks)) != len(checks)
            or any(not name.startswith("checks / ") or name == GUIDANCE for name in checks)):
        raise ValueError("invalid check policy")
    expected = {PLAN: "skipped" if push else "success",
                LOOKUP: "success" if push else "skipped", VERDICT: "success"}
    if reused:
        if not push:
            raise ValueError("only a master push can reuse checks")
        expected["checks"] = "skipped"
    else:
        expected[GUIDANCE] = "success" if prose else "skipped"
        expected.update(dict.fromkeys(checks, "skipped" if prose else "success"))
    return expected


def api(path):
    return json.loads(subprocess.check_output(["gh", "api", path], text=True))


def reusable_changes(files, *, guides=()):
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
            if path == PR_TEMPLATE and path in guides and change["status"] == "modified":
                continue
            if (not path or path.startswith((".github/", "dev/shared", "dev/passed-pr",
                                            "dev/test-passed-pr", ".cargo/"))
                    or PurePosixPath(path).name in ("Cargo.lock", "Cargo.toml", "rust-toolchain",
                                                   "rust-toolchain.toml")):
                return False
    return True


def exact_jobs(page, run, expected, *, reporting=False):
    jobs = page["jobs"]

    def matches(job):
        name = job["name"]
        if (job["run_id"] != run["id"] or job["run_attempt"] != run["run_attempt"]
                or job["head_sha"] != run["head_sha"] or name not in expected):
            return False
        if reporting and name == VERDICT:
            return job["status"] == "in_progress" and job["conclusion"] is None
        return job["status"] == "completed" and job["conclusion"] == expected[name]

    return (len(jobs) == page["total_count"] == len(expected)
            and {job["name"] for job in jobs} == set(expected)
            and all(matches(job) for job in jobs))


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


def decide(get, repo, sha, before, workflow, checks, *, guides=()):
    """Use a single merged PR and the newest run. Lookup errors propagate to CI."""
    root = f"repos/{repo}"
    comparison = get(f"{root}/compare/{before}...{sha}")
    if (comparison["merge_base_commit"]["sha"] != before
            or not reusable_changes(comparison["files"], guides=guides)):
        return False, "change requires fresh checks"

    if guides:
        files = comparison["files"]
        if (sorted(guides) != sorted(change["filename"] for change in files)
                or any(change["status"] != "modified" or "previous_filename" in change for change in files)):
            return False, "comparison differs from guidance plan"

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

    expected = inventory(checks, bool(guides))
    attempt = f"{root}/actions/runs/{run['id']}/attempts/{run['run_attempt']}"
    if not exact_jobs(get(f"{attempt}/jobs?per_page=100"), run, expected):
        return False, "incomplete or unexpected jobs"
    latest = get(endpoint)["workflow_runs"][0]
    if (latest["id"] != run["id"] or latest["run_attempt"] != run["run_attempt"]
            or tested_revision(latest, repo, workflow, number, before, head) != tested):
        return False, "run changed during lookup"
    return True, f"PR #{number} passed at {tested}"


def verdict(get, repo, run, expected):
    """Check the current attempt while the final job itself is still running."""
    attempt = f"{repo}/actions/runs/{run['id']}/attempts/{run['run_attempt']}"
    page = get(f"repos/{attempt}/jobs?per_page=100")
    return exact_jobs(page, run, expected, reporting=True)


def main(workflow, checks, allowed, external, *, docs=()):
    if sys.argv[1:] == ["docs"]:
        check_docs(git("rev-parse", "HEAD").strip())
        return
    env = os.environ
    repo, sha, base = env["GITHUB_REPOSITORY"], env["GITHUB_SHA"], env["BEFORE"]
    push = env["GITHUB_EVENT_NAME"] == "push"
    action = sys.argv[1:] or ["reuse"]
    if action == ["verdict"]:
        reused = push and env["REUSED"] == "true"
        prose = not push and env["SCOPE"] == "guidance"
        if env["CHECK_RESULT"] != ("skipped" if reused else "success"):
            raise SystemExit("unexpected reusable workflow result")
        if not prose and not reused:
            check_references(base, sha, allowed, external, docs=docs)
        run = {"id": int(env["GITHUB_RUN_ID"]), "run_attempt": int(env["GITHUB_RUN_ATTEMPT"]),
               "head_sha": sha if push else env["PR_HEAD"]}
        if not verdict(api, repo, run, inventory(checks, prose, push=push, reused=reused)):
            raise SystemExit("unexpected or incomplete CI jobs")
        return

    head = git("rev-parse", sha + "^2").strip() if push else env["PR_HEAD"]
    changed = guidance(base, sha, head, allowed, docs=docs)
    if action == ["guidance"] and not push:
        check_guidance(sha, changed, allowed, external, docs=docs)
        return
    if action == ["plan"] and not push:
        result = "scope=guidance" if changed else "scope=full"
    elif action == ["reuse"] and push:
        passed, reason = decide(api, repo, sha, base, workflow, checks, guides=changed)
        print(f"{'Skip' if passed else 'Run'} checks: {reason}")
        result = f"passed={str(passed).lower()}"
    else:
        raise SystemExit("invalid CI action")
    print(result)
    with open(env["GITHUB_OUTPUT"], "a") as output:
        print(result, file=output)
