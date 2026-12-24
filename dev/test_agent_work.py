"""Exercise cleanup against real files, Git worktrees and live child processes."""
import contextlib
import io
import json
import os
from pathlib import Path
import shutil
import signal
import runpy
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

TOOL = Path(__file__).with_name("agent-work")

# The parent signals as soon as the file exists. Publish the complete PID at once.
TERM_IGNORING_CHILD = """
import os, pathlib, signal, sys, time
signal.signal(signal.SIGTERM, signal.SIG_IGN)
ready = pathlib.Path(sys.argv[1])
pending = ready.with_suffix(".tmp")
pending.write_text(str(os.getpid()))
pending.replace(ready)
time.sleep(int(sys.argv[2]))
"""


class AgentWork(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="agent-work-test-")
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self.git("init", "--initial-branch=master")
        self.git("config", "user.name", "Test")
        self.git("config", "user.email", "test@example.invalid")
        (self.repo / "dev").mkdir()
        self.tool = self.repo / "dev/agent-work"
        shutil.copyfile(TOOL, self.tool)
        (self.repo / "tracked").write_text("original\n")
        self.git("add", ".")
        self.git("commit", "-m", "Initial fixture")
        self.env = dict(os.environ, APPLECIDER_AGENT_HOME=str(self.root / "home"),
                        PYTHONDONTWRITEBYTECODE="1")

    def git(self, *args, cwd=None):
        return subprocess.check_output(["git", "-C", str(cwd or self.repo), *args],
                                       text=True, stderr=subprocess.DEVNULL).strip()

    def call(self, *args, code=0):
        result = subprocess.run([sys.executable, str(self.tool), *args], env=self.env,
                                text=True, capture_output=True, timeout=20)
        self.assertEqual(result.returncode, code, result.stderr + result.stdout)
        return result

    def new(self, worktree=False):
        args = ["new", "case"] + (["--base", "HEAD"] if worktree else [])
        row = json.loads(self.call(*args).stdout)
        run = next((self.root / "home").glob("*/runs/" + row["run"]))
        return run

    def test_success_and_failure_remove_builds_keep_evidence(self):
        for expected in (0, 7):
            result = self.call("run", "once", "--", sys.executable, "-c",
                               "import os,pathlib,sys; "
                               "pathlib.Path(os.environ['CARGO_TARGET_DIR'],'artifact').touch(); "
                               "pathlib.Path(os.environ['TMPDIR'],'scratch').touch(); "
                               "print('actual command output'); sys.exit(" + str(expected) + ")",
                               code=expected)
            row = json.loads(result.stdout)
            run = Path(row["evidence"]).parent
            self.assertFalse((run / "target").exists())
            self.assertFalse((run / "tmp").exists())
            self.assertIn("actual command output", next((run / "evidence").glob("command-*.log")).read_text())
            receipt = json.loads(next((run / "evidence").glob("receipt-*.json")).read_text())
            self.assertEqual(receipt["exit_code"], expected)

    def test_exec_reuses_own_target_then_finish_removes_worktree(self):
        run = self.new(True)
        self.call("exec", run.name, "--", sys.executable, "-c",
                  "import pathlib,os; pathlib.Path(os.environ['CARGO_TARGET_DIR'],'saved').write_text('ok')")
        self.call("exec", run.name, "--", sys.executable, "-c",
                  "import pathlib,os; assert pathlib.Path(os.environ['CARGO_TARGET_DIR'],'saved').read_text()=='ok'")
        self.call("finish", run.name)
        self.assertFalse((run / "target").exists())
        self.assertFalse((run / "work").exists())
        self.assertNotIn(str(run / "work"), self.git("worktree", "list"))

    def test_dirty_and_untracked_work_survives(self):
        for name in ("tracked", "untracked"):
            run = self.new(True)
            (run / "work" / name).write_text("keep\n")
            row = json.loads(self.call("finish", run.name).stdout)
            self.assertEqual(row["phase"], "retained")
            self.assertEqual((run / "work" / name).read_text(), "keep\n")

    def test_ignored_evidence_survives(self):
        run = self.new(True)
        self.git("config", "core.excludesFile", str(self.root / "ignore"))
        (self.root / "ignore").write_text("evidence.txt\n")
        (run / "work/evidence.txt").write_text("keep")
        self.assertEqual(json.loads(self.call("finish", run.name).stdout)["phase"], "retained")

    def test_detached_undelivered_commit_survives(self):
        run = self.new(True)
        (run / "work/tracked").write_text("new commit\n")
        self.git("add", ".", cwd=run / "work")
        self.git("commit", "-m", "Undelivered", cwd=run / "work")
        commit = self.git("rev-parse", "HEAD", cwd=run / "work")
        self.call("finish", run.name)
        self.assertEqual(self.git("rev-parse", "HEAD", cwd=run / "work"), commit)
        self.call("finish", run.name, "--delivered-to", "HEAD", code=2)
        self.assertTrue((run / "work").exists())

    def test_symlink_and_foreign_run_refused(self):
        run = self.new()
        outside = self.root / "outside"
        outside.mkdir()
        (outside / "keep").touch()
        (run / "target").symlink_to(outside, target_is_directory=True)
        self.call("finish", run.name, code=2)
        self.assertTrue((outside / "keep").exists())
        self.call("finish", "../outside", code=2)
        state = json.loads((run / "owner.json").read_text())
        state["home"] = "foreign"
        (run / "owner.json").write_text(json.dumps(state))
        self.call("finish", run.name, code=2)

    def test_sweep_dry_run_then_apply(self):
        run = self.new()
        (run / "target").mkdir()
        (run / "target/artifact").touch()
        self.call("sweep", "--older-than-hours", "0")
        self.assertTrue((run / "target/artifact").exists())
        self.call("sweep", "--older-than-hours", "0", "--run", run.name, "--apply")
        self.assertFalse((run / "target").exists())

    def test_sweep_apply_requires_explicit_run_selection(self):
        first = self.new()
        second = self.new()
        for run in (first, second):
            (run / "target").mkdir()
            (run / "target/keep").touch()
        self.call("sweep", "--older-than-hours", "0", "--apply", code=2)
        for run in (first, second):
            self.assertTrue((run / "target/keep").exists())

    def test_sweep_selected_run_preserves_other_runs_and_shared_seed(self):
        first = self.new()
        second = self.new()
        for run in (first, second):
            (run / "target").mkdir()
            (run / "target/keep").touch()
        seed = first.parent.parent / "seeds" / ("b" * 64)
        seed.mkdir()
        (seed / "complete").touch()
        self.call("sweep", "--older-than-hours", "0",
                  "--run", first.name, "--apply")
        self.assertFalse((first / "target").exists())
        self.assertTrue((second / "target/keep").exists())
        self.assertTrue(seed.exists())

    def test_dependency_copy_reuses_seed_without_writable_hardlinks(self):
        module = runpy.run_path(str(self.tool))
        run = self.new()
        base = run.parent.parent
        env = module["environment"](run)
        builds = []

        def build(command, repo, env, log, descriptors):
            builds.append(command)
            target = Path(env["CARGO_TARGET_DIR"])
            target.mkdir()
            (target / "dependency").write_text("cached")
            return 0

        fn = module["seed"]
        with patch.dict(fn.__globals__, seed_key=lambda *a: "a" * 64, supervised=build):
            with module["lock"](run / "lock") as owner:
                fn(base, self.repo, run, env, owner.fileno())
            second = self.new()
            env2 = module["environment"](second)
            with module["lock"](second / "lock") as owner:
                fn(base, self.repo, second, env2, owner.fileno())
        self.assertEqual(len(builds), 1)
        self.assertNotIn("applecider", builds[0])
        source = base / "seeds" / ("a" * 64) / "target/dependency"
        self.assertNotEqual(source.stat().st_ino, (second / "target/dependency").stat().st_ino)
        (second / "target/dependency").write_text("changed")
        self.assertEqual(source.read_text(), "cached")
        self.assertEqual((run / "target/dependency").read_text(), "cached")

    def test_seed_key_changes_with_flags_lock_and_compiler(self):
        module = runpy.run_path(str(self.tool))
        fn = module["seed_key"]
        (self.repo / "Cargo.toml").write_text("manifest")
        with patch.object(subprocess, "check_output", return_value=b"compiler-one"):
            original = fn(self.repo, {"CARGO_TARGET_DIR": "a"})
            self.assertEqual(original, fn(self.repo, {"CARGO_TARGET_DIR": "b"}))
            self.assertNotEqual(original, fn(self.repo, {"RUSTFLAGS": "-C opt-level=1"}))
            (self.repo / "Cargo.lock").write_text("new lock")
            self.assertNotEqual(original, fn(self.repo, {}))
            (self.repo / "Cargo.lock").unlink()
        with patch.object(subprocess, "check_output", return_value=b"compiler-two"):
            self.assertNotEqual(original, fn(self.repo, {}))

    def test_sweep_reloads_state_after_acquiring_lock(self):
        run = self.new()
        (run / "target").mkdir()
        (run / "target/keep").write_text("fresh command output")
        module = runpy.run_path(str(self.tool))
        state = json.loads((run / "owner.json").read_text())
        state["updated"] = 0
        (run / "owner.json").write_text(json.dumps(state))
        original = module["lock"]

        @contextlib.contextmanager
        def race(path):
            with original(path) as owner:
                if path == run / "lock":
                    fresh = json.loads((run / "owner.json").read_text())
                    fresh["updated"] = time.time()
                    (run / "owner.json").write_text(json.dumps(fresh))
                yield owner

        fn = module["main"]
        with patch.dict(fn.__globals__, ROOT=self.repo, lock=race):
            with patch.dict(os.environ, self.env):
                with patch.object(sys, "argv", [str(self.tool), "sweep", "--run", run.name, "--apply"]):
                    with contextlib.redirect_stdout(io.StringIO()):
                        fn()
        self.assertEqual((run / "target/keep").read_text(), "fresh command output")

    def test_check_evidence_survives_disposable_run(self):
        check = self.repo / "dev/check"
        shutil.copyfile(TOOL.with_name("check"), check)
        fake_bin = self.root / "bin"
        fake_bin.mkdir()
        cargo = fake_bin / "cargo"
        cargo.write_text("#!/bin/sh\nprintf 'test observed ... ok\\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\\n'\n")
        cargo.chmod(0o755)
        self.env["PATH"] = str(fake_bin) + os.pathsep + self.env["PATH"]
        result = self.call("run", "check", "--", "bash", str(check), "lib", "observed")
        run = Path(json.loads(result.stdout)["evidence"]).parent
        detail = next((run / "evidence").glob("applecider-check.*/focused.log"))
        self.assertIn("1 passed", detail.read_text())
        self.assertFalse((run / "tmp").exists())

    def behavior_command(self, script, *args):
        return [sys.executable, "-B", "-c",
                "import runpy,sys,pathlib; "
                "runner=runpy.run_path(sys.argv[1])['Executor'](pathlib.Path.cwd()); "
                "runner.run('probe',[sys.executable,'-c',*sys.argv[2:]]); "
                "print(runner.commands[0]['log'])",
                str(TOOL.parent.resolve() / "behavior/check"), script, *args]

    def test_behavior_log_survives_cleanup(self):
        result = self.call("run", "probe", "--", *self.behavior_command("print('observed')"))
        evidence = Path(json.loads(result.stdout)["evidence"])
        detail = Path(next(evidence.glob("command-*.log")).read_text().strip())
        self.assertTrue(detail.is_relative_to(evidence))
        self.assertEqual(detail.read_text(), "observed\n")

    def test_cancel_behavior_reaps_nested_process(self):
        ready = self.root / "pid"
        command = self.behavior_command(TERM_IGNORING_CHILD, str(ready), "20")
        with subprocess.Popen([sys.executable, str(self.tool), "run", "probe", "--", *command],
                              env=self.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as wrapper:
            deadline = time.monotonic() + 5
            while not ready.exists() and time.monotonic() < deadline:
                time.sleep(.01)
            wrapper.terminate()
            stdout, stderr = wrapper.communicate(timeout=5)
            self.assertEqual(wrapper.returncode, 2, stderr)
            self.assertEqual(json.loads(stdout)["phase"], "finished")
            child = int(ready.read_text())
            self.addCleanup(self.kill_if_alive, child)
            with self.assertRaises(ProcessLookupError):
                os.kill(child, 0)

    def test_seed_eviction_obeys_live_lock(self):
        run = self.new()
        base = run.parent.parent
        seed = base / "seeds" / ("a" * 64)
        seed.mkdir()
        (seed / "complete").touch()
        module = runpy.run_path(str(self.tool))
        with module["lock"](base / "seeds.lock"):
            self.call("prune-seeds", "--older-than-days", "0", "--apply")
            self.assertTrue(seed.exists())
        self.call("prune-seeds", "--older-than-days", "0")
        self.assertTrue(seed.exists())
        self.call("prune-seeds", "--older-than-days", "0", "--apply")
        self.assertFalse(seed.exists())

    def test_live_lock_survives_killed_wrapper(self):
        run = self.new()
        ready = self.root / "ready"
        child = self.root / "child"
        command = [sys.executable, str(self.tool), "exec", run.name, "--", sys.executable, "-c",
                   "import os,pathlib,time; pathlib.Path(" + repr(str(child)) + ").write_text(str(os.getpid())); "
                   "pathlib.Path(" + repr(str(ready)) + ").touch(); time.sleep(30)"]
        process = subprocess.Popen(command, env=self.env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.addCleanup(lambda: process.poll() is None and process.kill())
        deadline = time.monotonic() + 5
        while not ready.exists() and time.monotonic() < deadline:
            time.sleep(.02)
        self.assertTrue(ready.exists())
        pid = int(child.read_text())
        self.addCleanup(lambda: self.kill_if_alive(pid))
        process.kill()
        process.wait()
        rows = json.loads(self.call("sweep", "--older-than-hours", "0", "--run", run.name, "--apply").stdout)
        self.assertTrue(any(r.get("action") == "skip" and "live owner" in r.get("reason", "") for r in rows))
        self.assertTrue((run / "target").exists())

    @staticmethod
    def kill_if_alive(pid):
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass

    def test_repeated_signal_reaps_term_ignoring_child(self):
        ready = self.root / "ready-pid"
        p = subprocess.Popen([sys.executable, str(self.tool), "run", "repeated", "--", sys.executable, "-c",
                              TERM_IGNORING_CHILD, str(ready), "30"],
                             env=self.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.addCleanup(lambda: p.poll() is None and p.kill())
        deadline = time.monotonic() + 5
        while not ready.exists() and time.monotonic() < deadline:
            time.sleep(.01)
        self.assertTrue(ready.exists())
        child = int(ready.read_text())
        self.addCleanup(lambda: self.kill_if_alive(child))
        p.terminate()
        time.sleep(.025)
        p.terminate()
        stdout, stderr = p.communicate(timeout=5)
        self.assertEqual(p.returncode, 2, stderr)
        with self.assertRaises(ProcessLookupError):
            os.kill(child, 0)
        run = Path(json.loads(stdout)["evidence"]).parent
        self.assertFalse((run / "target").exists())

    def test_signal_cleans_target(self):
        ready = self.root / "ready"
        p = subprocess.Popen([sys.executable, str(self.tool), "run", "signal", "--", sys.executable, "-c",
                              "import pathlib,time; pathlib.Path(" + repr(str(ready)) + ").touch(); time.sleep(30)"],
                             env=self.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        deadline = time.monotonic() + 5
        while not ready.exists() and time.monotonic() < deadline:
            time.sleep(.02)
        self.assertTrue(ready.exists())
        p.terminate()
        stdout, stderr = p.communicate(timeout=5)
        self.assertEqual(p.returncode, 2, stderr)
        run = Path(json.loads(stdout)["evidence"]).parent
        self.assertFalse((run / "target").exists())
        receipt = json.loads(next((run / "evidence").glob("receipt-*.json")).read_text())
        self.assertIsNone(receipt["exit_code"])
        self.assertEqual(receipt["outcome"], "interrupted-or-setup-failed")


if __name__ == "__main__":
    unittest.main()
