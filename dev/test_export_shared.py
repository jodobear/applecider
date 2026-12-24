"""Exercise the public exporter against isolated Git repositories."""

import hashlib
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

DEV = Path(__file__).resolve().parent
FILES = ("passed_pr.py", "pin.py", "scope.py", "test_passed_pr.py", "test_scope.py")


def git(repo, *args):
    return subprocess.check_output(["git", "-C", repo, *args]).strip()


def init(repo):
    repo.mkdir()
    git(repo, "init", "--initial-branch=master", "--quiet")
    git(repo, "config", "user.name", "Fixture")
    git(repo, "config", "user.email", "fixture@example.invalid")
    git(repo, "config", "commit.gpgsign", "false")


def commit(repo):
    git(repo, "add", "-A")
    git(repo, "commit", "-qm", "fixture")
    return git(repo, "rev-parse", "HEAD").decode()


class ExportShared(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        root = Path(scratch.name)
        self.source = root / "source"
        self.consumer = root / "consumer"
        init(self.source)
        init(self.consumer)
        shared = self.source / "dev/shared"
        shared.mkdir(parents=True)
        self.tool = self.source / "dev/export-shared"
        shutil.copy(DEV / "export-shared", self.tool)
        for name in FILES:
            shutil.copy(DEV / "shared" / name, shared / name)
        (shared / "unused.py").write_text("unused\n")
        self.first = commit(self.source)
        self.target = self.consumer / "dev/shared"
        self.target.parent.mkdir()
        (self.consumer / "Cargo.lock").write_text("independent SDK pin\n")

    def export(self, revision, *args, success=True):
        result = subprocess.run([self.tool, revision, self.consumer, *args],
                                cwd=self.consumer, capture_output=True)
        self.assertEqual(result.returncode == 0, success, result.stderr)

    def verify(self, success):
        result = subprocess.run([sys.executable, "-IB", self.target / "pin.py"],
                                cwd=self.consumer, capture_output=True)
        self.assertEqual(result.returncode == 0, success, result.stderr)

    def test_update_regenerate_and_rollback(self):
        scope = self.source / "dev/shared/scope.py"
        original = scope.read_bytes()
        scope.write_bytes(original + b"\n# Updated\n")
        second = commit(self.source)
        scope.write_text("uncommitted\n")
        self.export(self.first)
        self.assertEqual({p.name for p in self.target.iterdir()}, {*FILES, "REVISION", "SHA256SUMS"})
        self.assertEqual((self.target / "scope.py").read_bytes(), original)
        self.assertEqual((self.target / "REVISION").read_text(), self.first + "\n")
        self.verify(True)
        commit(self.consumer)
        self.export(self.first)
        self.export(self.first, "--check")
        self.export(second, "--check", success=False)
        self.assertEqual(git(self.consumer, "status", "--porcelain"), b"")
        self.export(second)
        self.verify(True)
        self.assertEqual((self.target / "scope.py").read_bytes(), original + b"\n# Updated\n")
        self.export(self.first)
        self.verify(True)
        self.assertEqual(git(self.consumer, "status", "--porcelain"), b"")

    def test_drift_blocks_update(self):
        self.export(self.first)
        for name in (*FILES, "REVISION", "SHA256SUMS"):
            path = self.target / name
            original = path.read_bytes()
            with self.subTest(name=name):
                path.write_bytes(original + b"\n")
                self.verify(False)
                self.export(self.first, success=False)
                self.assertEqual(path.read_bytes(), original + b"\n")
                path.unlink()
                self.verify(False)
                self.export(self.first, success=False)
                self.assertFalse(path.exists())
                path.write_bytes(original)

    def test_source_check_catches_rewritten_checksums(self):
        source = self.source / "dev/shared/scope.py"
        source.write_text("# second\n")
        second = commit(self.source)
        source.write_text("# third\n")
        third = commit(self.source)
        self.export(second)
        scope = self.target / "scope.py"
        sums = self.target / "SHA256SUMS"
        old = hashlib.sha256(scope.read_bytes()).hexdigest()
        scope.write_text("# locally modified\n")
        new = hashlib.sha256(scope.read_bytes()).hexdigest()
        sums.write_text(sums.read_text().replace(old, new))
        self.verify(True)
        self.export(second, "--check", success=False)
        for revision in (second, third, self.first):
            with self.subTest(revision=revision):
                self.export(revision, success=False)
                self.assertEqual(scope.read_text(), "# locally modified\n")
                self.assertEqual((self.target / "REVISION").read_text(), second + "\n")
                self.verify(True)

    def test_modified_source_verifier_is_refused_before_use(self):
        pin = self.source / "dev/shared/pin.py"
        pin.write_text(pin.read_text().replace("sorted(files)", "sorted(files, reverse=True)")
                       + '\nPath("unexpected").touch()\n')
        self.export(self.first, success=False)
        self.assertFalse(self.target.exists())
        self.assertFalse((self.consumer / "unexpected").exists())

    def test_refuse_unpinned_or_unsafe_inputs(self):
        for revision in ("HEAD", self.first[:10], git(self.source, "rev-parse", "HEAD^{tree}").decode()):
            self.export(revision, success=False)
        self.export(self.first, "--check", success=False)
        self.assertFalse(self.target.exists())
        self.target.symlink_to(self.source / "dev/shared")
        self.export(self.first, success=False)
        self.target.unlink()
        self.export(self.first)
        extra = self.target / "unexpected.py"
        extra.touch()
        self.verify(False)
        self.export(self.first, success=False)
        extra.unlink()
        module = self.target / "scope.py"
        module.chmod(0o755)
        self.verify(False)
        module.unlink()
        module.symlink_to(self.source / "dev/shared/scope.py")
        self.verify(False)
        self.export(self.first, success=False)
