"""Offline contract checks for dev/downstream. No Cargo or private sources."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

TOOL = Path(__file__).resolve().with_name("downstream")
PYTHON = [sys.executable, "-B"] + ["-O"] * sys.flags.optimize
URL = "https://github.com/jodobear/applecider"
LEGACY_URL = "https://github.com/jodobear/rustic-applesauce"
REGISTRY = "registry+https://github.com/rust-lang/crates.io-index"
BECH32 = REGISTRY + "#bech32@0.12.0"
OTHER = REGISTRY + "#other@0.1.0"
RUNNER = r"""#!/bin/sh
set -eu
test "$CARGO_NET_OFFLINE" = true
test -z "$(git remote)"
test -z "$(git -C "$1" remote)"
test "$(git -C "$1" rev-parse HEAD)" = "$2"
echo "CLI $(git rev-parse HEAD) SDK $2"
grep -Fqx "version = \"$(git -C "$1" show "$2:version")\"" Cargo.lock
for test in connect revoke read close timeout stop resume; do echo "test $test ... ok"; done
echo 'test latency ... ignored, benchmark'
echo 'test result: ok. 7 passed; 0 failed; 1 ignored; 0 measured; 2 filtered out; finished in 0.10s'
"""


def git(path, *args):
    return subprocess.check_output(["git", "-C", path, *args], text=True).strip()


def save(repo):
    git(repo, "add", ".")
    git(repo, "-c", "user.name=Test", "-c", "user.email=test@localhost",
        "commit", "-q", "-m", "fixture")
    return git(repo, "rev-parse", "HEAD")


class Replay(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        root = Path(scratch.name)
        self.app, self.sdk, self.out = root / "app", root / "sdk", root / "out"
        for path in [self.app, self.sdk]:
            path.mkdir()
            git(path, "init", "-q", "--initial-branch=master")
        self.pin = self.sdk_commit("0.1.0")
        self.candidate = self.sdk_commit("0.1.0-alpha.1")
        (self.app / "Cargo.toml").write_text(
            '[package]\nname = "kili"\n[dependencies]\n'
            f'applecider = {{ git = "{URL}", rev = "{self.pin}" }}\n')
        (self.app / "Cargo.lock").write_text(
            '[[package]]\nname = "applecider"\nversion = "0.1.0"\n'
            f'source = "git+{URL}?rev={self.pin}#{self.pin}"\n'
            '[[package]]\nname = "other"\nversion = "0.1.0"\n')
        (self.app / "dev").mkdir()

    def sdk_commit(self, version):
        (self.sdk / "Cargo.toml").write_text(
            f'[package]\nname = "applecider"\nversion = "{version}"\n')
        (self.sdk / "version").write_text(version)
        return save(self.sdk)

    def rename_app(self, name):
        manifest = self.app / "Cargo.toml"
        manifest.write_text(manifest.read_text().replace('"kili"', f'"{name}"'))

    def enable_nip19(self):
        manifest, lock = self.app / "Cargo.toml", self.app / "Cargo.lock"
        manifest.write_text(manifest.read_text().replace(
            ' }\n', ', features = ["nip19"] }\n') + 'bech32 = "=0.12.0"\n')
        lock.write_text(lock.read_text().replace(
            f'#{self.pin}"\n', f'#{self.pin}"\ndependencies = ["bech32"]\n').replace(
            'name = "other"\nversion = "0.1.0"\n',
            f'name = "other"\nversion = "0.1.0"\nsource = "{REGISTRY}"\n'
            'dependencies = ["bech32"]\n') +
            f'[[package]]\nname = "bech32"\nversion = "0.12.0"\nsource = "{REGISTRY}"\n'
            '[[package]]\nname = "kili"\nversion = "0.1.0"\n'
            'dependencies = ["applecider", "bech32", "other"]\n')

    def feature_runner(self, change=None, version="0.1.0-alpha.1"):
        def resolution(archive, version):
            root = f"path+file:///tmp/{archive}/app#kili@0.1.0"
            sdk = f"path+file:///tmp/{archive}/sdk#applecider@{version}"

            def node(pkg, features, **deps):
                return dict(id=pkg, features=features, dependencies=list(deps.values()),
                            deps=[dict(name=name, pkg=target,
                                       dep_kinds=[dict(kind=None, target=None)])
                                  for name, target in deps.items()])

            return dict(root=root, nodes=[
                node(root, [], applecider=sdk, bech32=BECH32, other=OTHER),
                node(sdk, ["nip19"], bech32=BECH32),
                node(BECH32, ["default", "std"]),
                node(OTHER, [], bech32=BECH32),
            ])

        baseline = resolution("baseline", "0.1.0")
        candidate = resolution("candidate", version)
        if change:
            change(candidate)
        return RUNNER + f"""if test "$2" = "{self.pin}"; then
    echo 'SDK_NIP19 {json.dumps(baseline)}'
else
    echo 'SDK_NIP19 {json.dumps(candidate)}'
fi
"""

    def check(self, runner=RUNNER, failure=None):
        script = self.app / "dev/check-sdk"
        script.write_text(runner)
        script.chmod(0o755)
        revision = save(self.app)
        # Caller worktrees can have unrelated edits, even to the runner.
        script.write_text("#!/bin/sh\nexit 99\n")
        (self.sdk / "version").write_text("dirty")
        before = [git(path, "diff") for path in [self.app, self.sdk]]
        result = subprocess.run([*PYTHON, TOOL, self.app, revision, self.candidate, self.out],
                                cwd=self.sdk, capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode, int(bool(failure)), result.stderr)
        if failure:
            self.assertIn(failure, result.stderr)
        self.assertEqual(before, [git(path, "diff") for path in [self.app, self.sdk]])
        report = json.loads((self.out / "summary.json").read_text())
        self.assertEqual(report["status"], "failed" if failure else "passed")
        self.assertTrue(all(file.is_file() for file in self.out.iterdir()))
        return report

    def test_version_change_preserves_source_and_pairs_only_dependency(self):
        report = self.check()
        self.assertEqual(report["app"], report["baseline"]["app"])
        self.assertEqual(report["baseline"]["sdk"], self.pin)
        self.assertNotEqual(report["app"], report["candidate"]["app"])
        self.assertEqual(report["candidate"]["sdk"], self.candidate)
        self.assertEqual(report["candidate"]["suites"], [dict(passed=7, ignored=1, filtered=2)])
        diff = (self.out / "pair.diff").read_text()
        self.assertEqual(diff.count('+version = "0.1.0-alpha.1"'), 1)
        self.assertEqual(diff.count(self.candidate), 3)
        self.assertIn(f'+source = "git+{URL}?rev={self.candidate}#{self.candidate}"', diff)

    def test_pre_rename_pin_keeps_original_url(self):
        for path in (self.app / "Cargo.toml", self.app / "Cargo.lock"):
            path.write_text(path.read_text().replace(URL, LEGACY_URL))
        self.check()
        diff = (self.out / "pair.diff").read_text()
        self.assertIn(f'+source = "git+{LEGACY_URL}?rev={self.candidate}#{self.candidate}"', diff)
        self.assertNotIn(URL, diff)
        subprocess.run(["git", "apply", "--check", self.out / "pair.diff"], cwd=self.app, check=True)

    def test_mixed_repository_urls_never_run(self):
        lock = self.app / "Cargo.lock"
        lock.write_text(lock.read_text().replace(URL, LEGACY_URL))
        report = self.check(failure="disagree")
        self.assertEqual(report["baseline"]["status"], "unverified")

    def test_matching_unrelated_repository_never_runs(self):
        for path in (self.app / "Cargo.toml", self.app / "Cargo.lock"):
            path.write_text(path.read_text().replace(URL, URL + "-fork"))
        report = self.check(failure="disagree")
        self.assertEqual(report["baseline"]["status"], "unverified")

    def test_same_version_replays_original_then_offers_dependency_patch(self):
        (self.app / "history").write_text("measured at " + self.pin)
        self.candidate = self.sdk_commit("0.1.0")
        report = self.check()
        self.assertEqual(report["candidate"]["app"], report["app"])
        diff = (self.out / "pair.diff").read_text()
        self.assertEqual(diff.count(self.candidate), 3)
        self.assertNotIn("history", diff)
        self.assertEqual(report["other_pin_files"], ["history"])
        subprocess.run(["git", "apply", "--check", self.out / "pair.diff"], cwd=self.app, check=True)

    def test_blank_context_still_applies(self):
        with (self.app / "Cargo.toml").open("a") as manifest:
            manifest.write("\n\n\n")
        self.check()
        subprocess.run(["git", "apply", "--check", self.out / "pair.diff"], cwd=self.app, check=True)

    def test_identical_pin_needs_no_patch(self):
        self.candidate = self.pin
        self.check()
        self.assertFalse((self.out / "pair.diff").exists())

    def test_bad_lock_never_runs(self):
        lock = self.app / "Cargo.lock"
        lock.write_text(lock.read_text().replace("#" + self.pin, "#" + self.candidate))
        report = self.check(failure="disagree")
        self.assertEqual(report["baseline"]["status"], "unverified")

    def test_kili_nip19_replays_matching_graphs(self):
        self.enable_nip19()
        report = self.check(self.feature_runner(lambda graph: graph["nodes"].reverse()))
        self.assertEqual(report["baseline"]["sdk"], self.pin)
        self.assertEqual(report["candidate"]["sdk"], self.candidate)
        self.assertEqual(report["baseline"]["sdk_features"], ["nip19"])
        self.assertEqual(report["candidate"]["sdk_features"], ["nip19"])
        self.assertEqual(report["candidate"]["suites"], [dict(passed=7, ignored=1, filtered=2)])
        subprocess.run(["git", "apply", "--check", self.out / "pair.diff"], cwd=self.app, check=True)
        self.assertIn(f'rev = "{self.candidate}", features = ["nip19"]',
                      (self.out / "pair.diff").read_text())

    def test_kili_nip19_same_version_replays_original(self):
        self.enable_nip19()
        (self.sdk / "history").write_text("Same-version candidate.")
        self.candidate = self.sdk_commit("0.1.0")
        report = self.check(self.feature_runner(version="0.1.0"))
        self.assertEqual(report["candidate"]["app"], report["app"])
        self.assertEqual(report["candidate"]["sdk_features"], ["nip19"])
        subprocess.run(["git", "apply", "--check", self.out / "pair.diff"], cwd=self.app, check=True)

    def test_kili_empty_nip19_features_rejected(self):
        self.reject_nip19_spec('features = []')

    def test_kili_extra_nip19_features_rejected(self):
        self.reject_nip19_spec('features = ["nip19", "other"]')

    def test_kili_duplicate_nip19_features_rejected(self):
        self.reject_nip19_spec('features = ["nip19", "nip19"]')

    def test_kili_wrong_nip19_source_rejected(self):
        self.reject_nip19_spec('git = "file:///sdk", features = ["nip19"]', remove_git=True)

    def reject_nip19_spec(self, spec, remove_git=False):
        self.enable_nip19()
        manifest = self.app / "Cargo.toml"
        text = manifest.read_text().replace('features = ["nip19"]', spec)
        if remove_git:
            text = text.replace(f'git = "{URL}", ', '')
        manifest.write_text(text)
        report = self.check(self.feature_runner(), failure="disagree")
        self.assertEqual(report["baseline"]["status"], "unverified")

    def test_pipsqueak_nip19_rejected(self):
        self.enable_nip19()
        self.rename_app("pipsqueak")
        self.check(self.feature_runner(), failure="disagree")

    def test_kili_nip19_lock_must_match_source(self):
        self.enable_nip19()
        lock = self.app / "Cargo.lock"
        lock.write_text(lock.read_text().replace("#" + self.pin, "#" + self.candidate))
        report = self.check(self.feature_runner(), failure="disagree")
        self.assertEqual(report["baseline"]["status"], "unverified")

    def test_kili_nip19_lock_must_record_bech32_edge(self):
        self.enable_nip19()
        lock = self.app / "Cargo.lock"
        lock.write_text(lock.read_text().replace('dependencies = ["bech32"]\n', "", 1))
        report = self.check(self.feature_runner(), failure="SDK lock must include bech32")
        self.assertEqual(report["baseline"]["status"], "unverified")

    def test_kili_nip19_cli_success_requires_graph(self):
        self.enable_nip19()
        report = self.check(failure="Expected one Kili nip19 graph")
        self.assertEqual(report["baseline"]["exit"], 0)
        self.assertEqual(report["candidate"]["status"], "unverified")

    def test_kili_nip19_duplicate_graph_rejected(self):
        self.enable_nip19()
        runner = self.feature_runner()
        self.check(runner + runner.removeprefix(RUNNER), failure="Expected one Kili nip19 graph")

    def test_kili_nip19_candidate_feature_loss_rejected(self):
        self.enable_nip19()
        runner = self.feature_runner(lambda graph: graph["nodes"][1]["features"].clear())
        report = self.check(runner, failure="Expected selected SDK nip19 feature")
        self.assertEqual(report["baseline"]["status"], "passed")
        self.assertEqual(report["candidate"]["exit"], 0)

    def test_kili_nip19_matching_stripped_features_rejected(self):
        self.enable_nip19()
        runner = self.feature_runner().replace('"features": ["nip19"]', '"features": []')
        report = self.check(runner, failure="Expected selected SDK nip19 feature")
        self.assertEqual(report["baseline"]["exit"], 0)
        self.assertEqual(report["candidate"]["status"], "unverified")

    def test_kili_nip19_candidate_bech32_edge_loss_rejected(self):
        self.enable_nip19()

        def drop_edge(graph):
            graph["nodes"][1]["deps"].clear()
            graph["nodes"][1]["dependencies"].clear()

        self.check(self.feature_runner(drop_edge), failure="Expected shared bech32 dependency")

    def test_kili_nip19_candidate_wrong_sdk_path_rejected(self):
        self.enable_nip19()
        runner = self.feature_runner().replace("/candidate/sdk#", "/candidate/wrong#")
        self.check(runner, failure="Expected direct archived Applecider")

    def test_kili_nip19_candidate_unrelated_edge_change_rejected(self):
        self.enable_nip19()

        def drop_edge(graph):
            graph["nodes"][3]["deps"].clear()
            graph["nodes"][3]["dependencies"].clear()

        report = self.check(self.feature_runner(drop_edge), failure="graph disagrees with lock")
        self.assertEqual(report["baseline"]["status"], "passed")

    def test_kili_nip19_candidate_unrelated_edge_kind_change_rejected(self):
        self.enable_nip19()

        def change_kind(graph):
            graph["nodes"][3]["deps"][0]["dep_kinds"][0]["kind"] = "build"

        report = self.check(self.feature_runner(change_kind), failure="Dependency graph changed")
        self.assertEqual(report["baseline"]["status"], "passed")

    def test_caller_output_paths_stay_private(self):
        # The real headless runner writes timing samples to E2C_SAMPLE_PATH.
        from unittest.mock import patch
        sample = self.app / "sample"
        sample.write_text("untouched")
        with patch.dict(os.environ, PYTHONOPTIMIZE="1", E2C_SAMPLE_PATH=str(sample), SCHEDULE_TEST_ROOT=str(self.app)):
            self.check(RUNNER + """
if test -n "${E2C_SAMPLE_PATH:-}"; then echo overwritten > "$E2C_SAMPLE_PATH"; fi
test -z "${SCHEDULE_TEST_ROOT:-}"
test -z "${PYTHONOPTIMIZE:-}"
""")
        self.assertEqual(sample.read_text(), "untouched")

    def test_archived_cli(self):
        self.rename_app("applecider-cli")
        self.check()

    def test_archived_relay(self):
        self.rename_app("applecider-dev-relay")
        self.check(RUNNER.replace('echo "CLI ', 'echo "Development relay '))

    def test_pipsqueak(self):
        self.rename_app("pipsqueak")
        self.check(RUNNER.replace('echo "CLI ', 'echo "Timeline '))

    def test_archived_timeline(self):
        self.rename_app("applecider-timeline")
        self.check(RUNNER.replace('echo "CLI ', 'echo "Timeline '))

    def test_pipsqueak_rejects_cli_identity(self):
        self.rename_app("pipsqueak")
        self.check(failure="identity")

    def test_unknown_app_never_runs(self):
        self.rename_app("unknown")
        report = self.check(failure="Expected CLI, Pipsqueak")
        self.assertEqual(report["baseline"]["status"], "unverified")

    def test_kili_rejects_relay_identity(self):
        self.check(RUNNER.replace('echo "CLI ', 'echo "Development relay '), failure="identity")

    def test_wrong_identity(self):
        self.check(RUNNER.replace('SDK $2', 'SDK wrong'), failure="identity")

    def test_empty_selection_alongside_success(self):
        self.check(RUNNER + RUNNER.splitlines()[-1].replace("7 passed", "0 passed"),
                   failure="empty")

    def test_missing_summary(self):
        self.check(RUNNER.split("echo 'test")[0], failure="Missing")

    def test_failed_candidate_keeps_baseline(self):
        report = self.check(RUNNER + f'test "$2" = "{self.pin}" || exit 9\n',
                            failure="exited 9")
        self.assertEqual(report["baseline"]["status"], "passed")
        self.assertEqual(report["candidate"]["exit"], 9)

    def test_suite_drift(self):
        self.check(RUNNER + f'if test "$2" != "{self.pin}"; then\n' +
                   RUNNER[RUNNER.index("for test"):]+ "fi\n",
                   failure="counts changed")

    def test_same_counts_different_tests(self):
        runner = RUNNER.replace("for test", f'name=revoke; test "$2" = "{self.pin}" || name=retry\nfor test')
        self.check(runner.replace("connect revoke", "connect $name"), failure="identities changed")

    def test_named_suite_reordered_tests(self):
        runner = RUNNER.replace("for test in connect revoke",
                                f'echo SDK_SUITE process\norder="connect revoke"\n'
                                f'test "$2" = "{self.pin}" || order="revoke connect"\nfor test in $order')
        report = self.check(runner)
        for side in ("baseline", "candidate"):
            suite, = report[side]["selection"]
            self.assertEqual(suite["suite"], "process")
            self.assertEqual(suite["tests"]["latency"], "ignored")
            self.assertGreaterEqual(report[side]["elapsed_ms"], 0)

    def test_suite_label_changed(self):
        self.check(RUNNER.replace("for test", f'test "$2" = "{self.pin}" && echo SDK_SUITE process '
                                  '|| echo SDK_SUITE live\nfor test'), failure="identities changed")

    def test_ignored_swap(self):
        runner = RUNNER.replace("for test", f'pass=revoke; skip=latency; if test "$2" != "{self.pin}"; '
                                'then pass=latency; skip=revoke; fi\nfor test')
        self.check(runner.replace("connect revoke", "connect $pass").replace(
            "'test latency ... ignored, benchmark'", '"test $skip ... ignored"'), failure="identities changed")

    def test_duplicate_name(self):
        self.check(RUNNER.replace("connect revoke", "connect connect"), failure="Duplicate")

    def test_expected_panic(self):
        report = self.check(RUNNER.replace('test $test ... ok', 'test $test - should panic ... ok'))
        self.assertIn('connect - should panic', report['candidate']['selection'][0]['tests'])

    def test_unreported_name(self):
        self.check(RUNNER.replace("connect revoke", "connect"), failure="incomplete")

    def test_log_cap_drains_child_and_keeps_evidence(self):
        runner = RUNNER + """python3 -c 'import sys; sys.stdout.write("x" * (9 << 20))'
exit 37
"""
        report = self.check(runner, failure="log reached 8 MiB")
        self.assertEqual(report["baseline"]["exit"], 37)
        self.assertEqual((self.out / "baseline.log").stat().st_size, 8 << 20)

    def test_external_lock_untouched(self):
        lock = self.app / "Cargo.lock"
        external = self.app.parent / "outside"
        original = lock.read_bytes()
        lock.rename(external)
        lock.symlink_to(external)
        self.check(failure="regular app file")
        self.assertEqual(external.read_bytes(), original)

    def test_checkout_drift(self):
        self.check(RUNNER + "echo changed >> Cargo.lock\n", failure="changed app")


if __name__ == "__main__":
    for key in list(os.environ):
        if key.startswith("GIT_"):
            del os.environ[key]
    os.environ.update(GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1")
    unittest.main()
