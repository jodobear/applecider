"""Exercise guidance selection against real Git objects without network access."""

import os
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from shared import passed_pr
from shared.test_passed_pr import JOBS, receipt
from shared.scope import (check_docs, check_guidance, check_references, git, guidance, plain, reference_blocks,
                          referenced_paths, unwrap_emphasis)


class Guidance(unittest.TestCase):
    def setUp(self):
        # Keep fixture warnings out of the real workflow annotations.
        annotations = patch("shared.scope.print", create=True)
        self.output = annotations.start()
        self.addCleanup(annotations.stop)
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(scratch.name)
        git("init", "--initial-branch=master", "--quiet")
        git("config", "user.name", "Fixture")
        git("config", "user.email", "fixture@example.invalid")
        git("config", "commit.gpgsign", "false")
        self.files = ("AGENTS.md", "CONTRIBUTING.md")
        self.guide = Path(self.files[0])
        self.guide.write_text("Read [rules](CONTRIBUTING.md#review).\n")
        Path(self.files[1]).write_text("# Review\nCheck results.\n")
        self.base = self.commit()
        self.guide.write_text("Follow [rules](CONTRIBUTING.md#review).\n")

    def commit(self):
        git("add", "-A")
        git("commit", "-qm", "fixture")
        return git("rev-parse", "HEAD").strip()

    def select(self, *, docs=()):
        self.head = self.commit()
        self.merge = git("commit-tree", "HEAD^{tree}", "-p", self.base, "-p", self.head,
                         "-m", "merge").strip()
        return guidance(self.base, self.merge, self.head, self.files, docs=docs)

    def test_documentation_prose_and_relative_links(self):
        page = Path("docs/DESIGN.md")
        page.parent.mkdir()
        docs = (str(page),)
        original = "# Design\n\nThe window shows the current session.\n\n```sh\ncargo test\n```\n"
        page.write_text(original)
        self.base = self.commit()
        page.write_text(original.replace("current session", "active session") +
                        "\nThe inspector has a session list and Static, Floating and Collapsed bar\n"
                        "modes. See [desktop controls](../CONTRIBUTING.md#review).\n"
                        "Automatic tiling, workspaces and napplet permissions remain design goals.\n")
        changes = self.select(docs=docs)
        self.assertEqual(list(changes), list(docs))
        check_guidance(self.merge, changes, self.files, set(), docs=docs)
        self.assertFalse(guidance(self.base, self.merge, self.head, self.files))
        for target in ("../missing.md", "../CONTRIBUTING.md#missing", "../../AGENTS.md"):
            page.write_text(original + f"\nSee [the rules]({target}).\n")
            changes = self.select(docs=docs)
            with self.assertRaisesRegex(ValueError, "missing|invalid"):
                check_guidance(self.merge, changes, self.files, set(), docs=docs)
            with self.assertRaisesRegex(ValueError, "missing|invalid"):
                check_references(self.base, self.merge, self.files, set(), docs=docs)

    def test_documentation_examples_and_mixed_changes(self):
        page = Path("README.md")
        docs = (str(page),)
        original = "The current session.\n\n~~~sh\ncargo test\n~~~\n\n```rust\nlet a = 1;\n```\n"
        page.write_text(original)
        self.base = self.commit()
        page.write_text(original.replace("cargo test", "touch marker"))
        changes = self.select(docs=docs)
        self.assertEqual(list(changes), list(docs))
        check_guidance(self.merge, changes, self.files, set(), docs=docs)
        self.assertFalse(Path("marker").exists())
        for edit in (original.replace("1;", "2;"), original.split("```")[0],
                     original + "~~~rust\nlet a = 2;\n~~~\n"):
            with self.subTest(edit=edit):
                page.write_text(edit)
                self.assertFalse(self.select(docs=docs))
        page.write_text(original.replace("current", "active"))
        Path("Cargo.toml").touch()
        self.assertFalse(self.select(docs=docs))

    def test_quoted_rust_examples_stay_on_full_checks(self):
        page = Path("README.md")
        docs = (str(page),)
        text = "A local example.\n\n"
        example = "> ```rust\n> let n = 1;\n> ```\n"
        page.write_text(text)
        self.base = self.commit()
        page.write_text(text + example)
        self.assertFalse(self.select(docs=docs))
        self.base = self.head
        for edit in (example.replace("1;", "2;"), ""):
            page.write_text(text + edit)
            self.assertFalse(self.select(docs=docs))
        page.write_text(text + example + "\nThis example stays local.\n")
        self.assertEqual(list(self.select(docs=docs)), list(docs))

    def test_full_docs_checks_unedited_pages_and_source_lines(self):
        Path("src").mkdir()
        Path("src/lib.rs").write_text("fn demo() {}\n")
        page = Path("README.md")
        page.write_text("See [source](src/) and [the first\nline](src/lib.rs#L1).\n")
        self.base = self.commit()
        check_docs(self.base)
        page.write_text("See [missing](src/lib.rs#L2).\n")
        self.base = self.commit()
        self.guide.write_text("Check results.\n")
        changes = self.select()
        check_guidance(self.merge, changes, self.files, set())
        with self.assertRaisesRegex(ValueError, "missing line"):
            check_docs(self.merge)

    def test_regular_edits_and_source_binding(self):
        changed = self.select()
        self.assertEqual(list(changed), ["AGENTS.md"])
        check_guidance(self.merge, changed, self.files, set())
        self.assertFalse(guidance(self.head, self.merge, self.base, self.files))
        self.assertFalse(guidance(self.base, self.merge, self.head, ("README.md",)))
        other = git("commit-tree", self.base + "^{tree}", "-p", self.base, "-p", self.head,
                    "-m", "different tree").strip()
        self.assertFalse(guidance(self.base, other, self.head, self.files))

    def test_adapter_against_committed_objects(self):
        adapter = Path(__file__).resolve().parents[1] / "passed-pr"
        if "AGENTS.md" not in runpy.run_path(str(adapter))["GUIDES"]:
            git("restore", "AGENTS.md")
            Path("CONTRIBUTING.md").write_text("# Review\nCheck all results.\n")
        self.select()
        # The checkout can differ. Only the exact event revisions count.
        self.guide.write_text("Uncommitted `example`.\n")
        env = dict(os.environ, GITHUB_SHA=self.merge, BEFORE=self.base, PR_HEAD=self.head,
                   GITHUB_REPOSITORY="o/r", GITHUB_EVENT_NAME="pull_request", GITHUB_OUTPUT="result")
        command = [sys.executable, "-B", str(adapter)]
        subprocess.run([*command, "plan"], env=env, capture_output=True, check=True)
        self.assertEqual(Path("result").read_text(), "scope=guidance\n")
        subprocess.run([*command, "guidance"], env=env, capture_output=True, check=True)
        env["PR_HEAD"] = self.base
        subprocess.run([*command, "plan"], env=env, capture_output=True, check=True)
        self.assertEqual(Path("result").read_text(), "scope=guidance\nscope=full\n")
        failed = subprocess.run([*command, "guidance"], env=env, capture_output=True)
        self.assertNotEqual(failed.returncode, 0)

    def test_mixed_change(self):
        Path("Cargo.lock").touch()
        self.assertFalse(self.select())

    def test_mode_change(self):
        self.guide.chmod(0o755)
        self.assertFalse(self.select())

    def test_rename(self):
        self.guide.rename("README.md")
        self.assertFalse(self.select())

    def test_delete(self):
        self.guide.unlink()
        self.assertFalse(self.select())

    def test_symlink(self):
        self.guide.unlink()
        self.guide.symlink_to(self.files[1])
        self.assertFalse(self.select())

    def test_broken_incoming_anchor(self):
        Path(self.files[1]).write_text("# Different title\n")
        changed = self.select()
        self.assertTrue(changed)
        with self.assertRaisesRegex(ValueError, "anchor"):
            check_guidance(self.merge, changed, self.files, set())

    def test_anchor_referenced_only_from_nested_document(self):
        Path("docs").mkdir()
        Path("docs/notes.md").write_text("[Scope](../CONTRIBUTING.md#pr-scope)\n")
        rules = Path(self.files[1])
        rules.write_text("# Review\n## PR scope\n")
        self.base = self.commit()
        rules.write_text("# Review\n## New scope\n")
        changed = self.select()
        self.assertTrue(changed)
        with self.assertRaisesRegex(ValueError, "anchor in docs/notes.md"):
            check_guidance(self.merge, changed, self.files, set())

    def test_fenced_comments_are_not_headings(self):
        Path("README.md").write_text(
            "## Usage\n````sh\n```\n# Generate local API reference.\n````\n~~~\n# Example\n~~~\n")
        self.base = self.commit()
        for anchor in ("generate-local-api-reference", "example", "usage"):
            with self.subTest(anchor=anchor):
                self.guide.write_text(f"See [guide](README.md#{anchor}).\n")
                changed = self.select()
                self.assertTrue(changed)
                if anchor == "usage":
                    check_guidance(self.merge, changed, self.files, set())
                else:
                    with self.assertRaisesRegex(ValueError, "anchor"):
                        check_guidance(self.merge, changed, self.files, set())

    def test_full_selection_still_rejects_broken_references(self):
        Path("Cargo.lock").touch()
        for text in ('Read [guide](missing.md', '[API](missing.md "Docs")',
                     'See scripts/missing-check.', 'See [rules](CONTRIBUTING.md#missing).'):
            with self.subTest(text=text):
                self.guide.write_text(text + "\n")
                self.assertFalse(self.select())
                with self.assertRaisesRegex(ValueError, "malformed link|missing file|missing anchor"):
                    check_references(self.base, self.merge, self.files, set())
        self.guide.write_text('Read [rules](CONTRIBUTING.md#review "Docs").\n')
        self.assertFalse(self.select())
        check_references(self.base, self.merge, self.files, set())

    def test_full_verdict_cannot_hide_malformed_links(self):
        self.guide.write_text("Read [guide](missing.md\n")
        self.assertFalse(self.select())
        env = dict(GITHUB_SHA=self.merge, BEFORE=self.base, PR_HEAD=self.head,
                   GITHUB_REPOSITORY="o/r", GITHUB_EVENT_NAME="pull_request",
                   GITHUB_RUN_ID="42", GITHUB_RUN_ATTEMPT="1", SCOPE="full", CHECK_RESULT="success")
        with patch.dict(os.environ, env), patch.object(sys, "argv", ["passed-pr", "verdict"]), \
                patch.object(passed_pr, "verdict", return_value=True):
            with self.assertRaisesRegex(ValueError, "malformed link"):
                passed_pr.main("checks.yml", ["checks / native"], self.files, set())

    def test_unreviewed_external_link(self):
        self.guide.write_text("Read [more](https://example.invalid).\n")
        changed = self.select()
        with self.assertRaisesRegex(ValueError, "external"):
            check_guidance(self.merge, changed, self.files, set())
        check_guidance(self.merge, changed, self.files, {"https://example.invalid"})

    def test_missing_path(self):
        for path in ("docs/missing.md", "scripts/missing-check"):
            with self.subTest(path=path):
                self.guide.write_text(f"Read {path}.\n")
                changed = self.select()
                self.assertTrue(changed)
                with self.assertRaisesRegex(ValueError, "missing file"):
                    check_guidance(self.merge, changed, self.files, set())

    def test_explicit_paths_require_tracked_files_under_any_root(self):
        for line in ("See deev/check-g4-suite.", "Read tools/check-publish.",
                     "Read CONTRIBUTING.md and tools/check-publish.",
                     "Read [one](AGENTS.md) and [two](CONTRIBUTING.md) and tools/check-publish.",
                     "Read [rules](CONTRIBUTING.md) and tools/check-publish."):
            with self.subTest(line=line):
                self.guide.write_text(line + "\n")
                changed = self.select()
                self.assertTrue(changed)
                with self.assertRaisesRegex(ValueError, "missing file"):
                    check_guidance(self.merge, changed, self.files, set())
                with self.assertRaisesRegex(ValueError, "missing file"):
                    check_references(self.base, self.merge, self.files, set())

    def test_plain_path_context(self):
        for separator in (", ", " and ", " or ", ", and ", ", or "):
            line = f"See [rules](README.md){separator}tools/check."
            with self.subTest(separator=separator):
                self.assertEqual(list(referenced_paths(line, set(), set())), ["tools/check"])
        for text, expected in (
            ("Read tools/check.", ["tools/check"]),
            ("See also tools/check.", ["tools/check"]),
            ("Please read tools/check.", ["tools/check"]),
            ("See `tools/check`.", ["tools/check"]),
            ("See `tool sub/command`.", []),
            ("Example `tools/check`.", []),
            ("Review known/check.", ["known/check"]),
            ("Keep tags/releases separate.", []),
            ("Check /other/check and other/a.md.", ["/other/check", "other/a.md"]),
            ("Read tools/check. Review tags/releases.", ["tools/check"]),
            ("See [rules](README.md) for tags/releases and input/output.", []),
        ):
            with self.subTest(text=text):
                self.assertEqual(list(referenced_paths(text, {"known"}, {"known/check"})), expected)

    def test_full_selection_checks_explicit_paths_in_prose(self):
        Path("Cargo.lock").touch()
        for line in ("- See deev/check-g4-suite.", "Read tools/check-publish.",
                     "Review the changes. See also other/check.",
                     "See [rules](CONTRIBUTING.md), tools/check-publish.",
                     "Read [rules](CONTRIBUTING.md) or tools/check-publish.",
                     "See `tools/check-publish`.", "Read `CONTRIBUTING.md` and other/check.",
                     "For details, read tools/check-publish."):
            with self.subTest(line=line):
                self.guide.write_text(line + "\n")
                self.assertFalse(self.select())
                with self.assertRaisesRegex(ValueError, "missing file"):
                    check_references(self.base, self.merge, self.files, set())

    def test_explicit_paths_and_slash_separated_prose(self):
        Path("tools").mkdir()
        Path("tools/check-publish").touch()
        self.base = self.commit()
        self.guide.write_text("Read tools/check-publish.\n")
        changed = self.select()
        self.assertTrue(changed)
        check_guidance(self.merge, changed, self.files, set())
        self.guide.write_text("Read tools/check-publish. Keep tags/releases separate.\n"
                              "See [rules](CONTRIBUTING.md) for tags/releases.\n"
                              "Read `tools/check-publish`. Example `dev/not-a-command`.\n")
        self.select()
        check_references(self.base, self.merge, self.files, set())

    def test_full_check_preserves_file_lists_and_sentence_boundaries(self):
        Path("dev").mkdir()
        Path("dev/check-publish").touch()
        for name in ("Cargo.toml", "Cargo.lock", "LICENSE", "notes.txt"):
            Path(name).touch()
        for text in ("Read Cargo.toml, Cargo.lock, and tools/check-publish.",
                     "Read Cargo.lock and tools/check-publish.",
                     "See LICENSE or tools/check-publish.",
                     "See [guide](CONTRIBUTING.md), notes.txt, LICENSE and tools/check-publish.",
                     "See ``tools/check-publish``.", "Read `` tools/check-publish ``."):
            with self.subTest(text=text):
                self.guide.write_text(text + "\n")
                self.assertFalse(self.select())
                with self.assertRaisesRegex(ValueError, "missing file"):
                    check_references(self.base, self.merge, self.files, set())
        for text in ("Read dev/check-publish. And tags/releases need approval.",
                     "Read dev/check-publish. Or input/output needs review.",
                     "See Cargo.lock. And input/output needs review.",
                     "Read Cargo.toml, Cargo.lock, LICENSE and dev/check-publish.",
                     "See ``dev/check-publish``. And tags/releases need approval."):
            with self.subTest(text=text):
                self.guide.write_text(text + "\n")
                self.assertFalse(self.select())
                check_references(self.base, self.merge, self.files, set())

    def test_wrapped_and_emphasized_paths_reach_full_verdict(self):
        Path("README.md").touch()
        for text in ("Read README.md and\ntools/check-publish.", "See **deev/check-g4-suite**.",
                     "Read\n  tools/check.", "See also\n*tools/check*.",
                     "Read **README.md**\n  and __tools/check__.",
                     "Read [guide](README.md),\n  and _tools/check_.",
                     "See **`tools/check`**.", "See ***tools/check***.",
                     "See **_tools/check_**.", "**Read README.md and\ntools/check**.",
                     "See **tools/check\nand README.md**.",
                     "> Read README.md and\n> tools/check.", "- Read README.md and\n  tools/check.",
                     "See\n  also\n  tools/check.", "Read README.md,  and tools/check.",
                     "Read README.md and\n  **tools/check**."):
            with self.subTest(text=text):
                self.guide.write_text(text + "\n")
                self.assertFalse(self.select())
                env = dict(GITHUB_SHA=self.merge, BEFORE=self.base, PR_HEAD=self.head,
                           GITHUB_REPOSITORY="o/r", GITHUB_EVENT_NAME="pull_request",
                           GITHUB_RUN_ID="42", GITHUB_RUN_ATTEMPT="1", SCOPE="full", CHECK_RESULT="success")
                with patch.dict(os.environ, env), patch.object(sys, "argv", ["passed-pr", "verdict"]), \
                        patch.object(passed_pr, "verdict", return_value=True):
                    with self.assertRaisesRegex(ValueError, "missing file"):
                        passed_pr.main("checks.yml", ["checks / native"], self.files, set())

    def test_rendered_paths_reach_full_verdict(self):
        Path("README.md").touch()
        Path("dev").mkdir()
        for name in ("check-g4", "check-g4-suite", "check-publish"):
            Path("dev", name).touch()
        self.base = self.commit()
        checks = ["checks / native"]
        for missing, tracked in (
            ("*See **deev/check-g4-suite** for details.*", "*See **dev/check-g4-suite** for details.*"),
            ("> Read README.md and\ntools/check-publish.", "> Read README.md and\ndev/check-publish."),
            ("See `\ndeev/check-g4-suite\n`.", "See `\ndev/check-g4-suite\n`."),
            ("See **dev/check-g4**-sutie.", "See **dev/check-g4**-suite."),
            ("See **dev/check**-publsh.", "See **dev/check**-publish."),
        ):
            for text in (missing, tracked):
                with self.subTest(text=text):
                    self.guide.write_text(text + "\n")
                    self.assertFalse(self.select())
                    env = dict(GITHUB_SHA=self.merge, BEFORE=self.base, PR_HEAD=self.head,
                               GITHUB_REPOSITORY="o/r", GITHUB_EVENT_NAME="pull_request",
                               GITHUB_RUN_ID="42", GITHUB_RUN_ATTEMPT="2", SCOPE="full", CHECK_RESULT="success")
                    data = receipt("checks.yml", checks)
                    for job in data[JOBS]["jobs"]:
                        job["head_sha"] = self.head
                    data[JOBS]["jobs"][-1].update(status="in_progress", conclusion=None)
                    with patch.dict(os.environ, env), patch.object(sys, "argv", ["passed-pr", "verdict"]), \
                            patch.object(passed_pr, "api", data.__getitem__):
                        if text == missing:
                            with self.assertRaisesRegex(ValueError, "missing file"):
                                passed_pr.main("checks.yml", checks, self.files, set())
                        else:
                            passed_pr.main("checks.yml", checks, self.files, set())

    def test_rendered_path_boundaries(self):
        for text in ("*See **tools/check** for details.*", "**See *tools/check* for details.**",
                     "*See **tools/check***.", "**See *tools/check***.",
                     "*See **_tools/check_** for details.*", "See ``\ntools/check\n``.",
                     "See *`\ntools/check\n`*.", "*See **tools/check**--it works.*"):
            with self.subTest(text=text):
                self.assertEqual(list(referenced_paths(text, set(), set())), ["tools/check"])
        for text in ("See **dev/check**-publish.", "See _dev/check_-publish.",
                     "*See **dev/check**-publish.*", "See **dev/check**-**publish**."):
            with self.subTest(text=text):
                self.assertEqual(list(referenced_paths(text, set(), set())), ["dev/check-publish"])
        for text in ("> Read README.md and\ntools/check.", ">> Read README.md and\n> tools/check.",
                     "> Read README.md\nand\n> tools/check."):
            with self.subTest(text=text):
                self.assertEqual(list(reference_blocks(text)), [text.replace(">", "").replace("\n ", "\n").strip()])
        for end in ("\n\ntools/check.", "\n- tools/check.", "\n## tools/check.", "\n>> tools/check."):
            with self.subTest(end=end):
                self.assertEqual(len(list(reference_blocks("> Read README.md and" + end))), 2)

    def test_ambiguous_reference_requires_review_and_keeps_link_checks(self):
        self.guide.write_text("Compare *input/output* formats.\n")
        self.assertFalse(self.select())
        check_references(self.base, self.merge, self.files, set())
        self.output.assert_called_once()
        self.assertIn("::warning file=AGENTS.md::", self.output.call_args.args[0])
        self.assertNotIn("input/output", self.output.call_args.args[0])
        self.guide.write_text("Compare *input/output* formats. Read [rules](missing.md).\n")
        self.assertFalse(self.select())
        with self.assertRaisesRegex(ValueError, "missing file"):
            check_references(self.base, self.merge, self.files, set())

    def test_formatted_root_filename_requires_review(self):
        Path("README.md").touch()
        self.guide.write_text("See **README.md**-backup.\n")
        self.assertFalse(self.select())
        check_references(self.base, self.merge, self.files, set())
        self.output.assert_called_once()
        self.assertIn("::warning file=AGENTS.md::", self.output.call_args.args[0])

    def test_emphasis_preserves_inline_filenames(self):
        Path("dev").mkdir()
        Path("dev/check").touch()
        Path("tools").mkdir()
        Path("tools/__init__.py").touch()
        self.base = self.commit()
        for text in ("_Please see `dev/check_`_.", "__See ``dev/check_``__.",
                     "See **`dev/check_`**--it runs tests.",
                     "See *`deev/check-g4-suite`*--run it first.",
                     "**_See `dev/check_`_**.", "_Read [guide](tools/__init__.py) and `dev/check_`_."):
            with self.subTest(text=text):
                self.guide.write_text(text + "\n")
                self.assertFalse(self.select())
                with self.assertRaisesRegex(ValueError, "missing file"):
                    check_references(self.base, self.merge, self.files, set())
        for text in ("_Please see `tools/__init__.py`_.", "_Read ``tools/__init__.py``_.",
                     "_Read [guide](tools/__init__.py) and `dev/check`_.",
                     "**_See `tools/__init__.py` and `dev/check`_**."):
            with self.subTest(text=text):
                self.guide.write_text(text + "\n")
                self.select()
                check_references(self.base, self.merge, self.files, set())

    def test_emphasis_keeps_literal_spans_and_path_components(self):
        for literal in ("`dev/check_`", "``tools/__init__.py``", "[file](tools/__init__.py)",
                        '[file](dev/check_ "Title")', "[a_b](dev/check_)", "`_tools/check_`"):
            with self.subTest(literal=literal):
                self.assertEqual(unwrap_emphasis(f"_Read {literal}_."), f"Read {literal}.")
        for path in ("tools/__init__.py", "tools/_entry_/check", "tools/my_file-name",
                     "tools/_file_.md", "tools/check_", "tools/_check_", "_entry_/check",
                     "_entry_--name/check", "_entry_--name.md", "tools/my-_file_-name"):
            with self.subTest(path=path):
                self.assertEqual(list(referenced_paths(f"See {path}.", set(), set())), [path])

    def test_punctuation_after_emphasized_spans(self):
        for mark in ("*", "**", "***", "_", "__", "___"):
            for suffix in ("--run it first.", "-use it.", ".Next", "/other", ".", ", then stop."):
                for literal in ("`dev/check_`", "``tools/__init__.py``", "[guide](dev/check_)"):
                    with self.subTest(mark=mark, suffix=suffix, literal=literal):
                        line = f"See {mark}{literal}{mark}{suffix}"
                        self.assertEqual(unwrap_emphasis(line), f"See {literal}{suffix}")

    def test_nested_emphasis_before_dashes(self):
        Path("dev").mkdir()
        Path("dev/check").touch()
        Path("dev/check-g4-suite").touch()
        self.base = self.commit()
        for missing, tracked in (
            ("See **_`dev/check_`_**--it runs tests.", "See **_`dev/check`_**--it runs tests."),
            ("See _**`deev/check-g4-suite`**_--run it first.",
             "See _**`dev/check-g4-suite`**_--run it first."),
            ("See **deev/check-g4-suite**--run it first.", "See **dev/check-g4-suite**--run it first."),
        ):
            with self.subTest(missing=missing):
                self.guide.write_text(missing + "\n")
                self.assertFalse(self.select())
                with self.assertRaisesRegex(ValueError, "missing file"):
                    check_references(self.base, self.merge, self.files, set())
            with self.subTest(tracked=tracked):
                self.guide.write_text(tracked + "\n")
                self.select()
                check_references(self.base, self.merge, self.files, set())

    def test_dash_stays_outside_emphasized_path(self):
        for opener in ("*", "**", "***", "**_", "_**", "*__", "__*", "_", "__"):
            for path in ("deev/check-g4-suite", "tools/__init__.py", "tools/my_file-name",
                         "tools/my-_file_-name", "tools/_entry_--name/check", "dev/check_"):
                for literal in (path, f"`{path}`", f"``{path}``"):
                    with self.subTest(opener=opener, literal=literal):
                        text = f"See {opener}{literal}{opener[::-1]}--run it first."
                        self.assertEqual(list(referenced_paths(text, set(), set())), [path])

    def test_emphasized_sentence_checks_the_complete_path(self):
        Path("tools/_entry_--name").mkdir(parents=True)
        target = Path("tools/_entry_--name/check")
        target.touch()
        self.base = self.commit()
        self.guide.write_text("_See tools/_entry_--name/check_.\n")
        self.assertFalse(self.select())
        check_references(self.base, self.merge, self.files, set())

        target.unlink()
        Path("tools/_entry").touch()
        self.select()
        with self.assertRaisesRegex(ValueError, "missing file"):
            check_references(self.base, self.merge, self.files, set())

    def test_paths_inside_emphasized_sentences(self):
        for mark in ("_", "__", "*", "**", "_**", "**_"):
            for path in ("tools/_entry_--name/check", "tools/my-_file_-name", "tools/__init__.py",
                         "tools/_check_-name", "_entry_--name/check", "tools/check_"):
                for sentence in (f"See {path}", f"Read {path} for details", f"See also\n{path}"):
                    with self.subTest(mark=mark, sentence=sentence):
                        line = f"{mark}{sentence}{mark[::-1]}."
                        self.assertEqual(list(referenced_paths(line, set(), set())), [path])

    def test_separate_paths_keep_their_own_underscores(self):
        sentence = "_See tools/_entry_--name/check and tools/example_."
        self.assertEqual(list(referenced_paths(sentence, set(), set())),
                         ["tools/_entry_--name/check", "tools/example"])
        for path in ("tools/other_", "tools/other_file", "tools/_entry_--name/check"):
            with self.subTest(path=path):
                text = f"See _tools/check_ and {path}."
                self.assertEqual(list(referenced_paths(text, set(), set())), ["tools/check", path])

    def test_emphasized_path_before_slash_prose(self):
        for mark in ("_", "__", "_**", "**_", "*", "**"):
            for suffix in ("--CI/CD uses it.", "-input/output formats.", "--CI/CD and testing."):
                with self.subTest(mark=mark, suffix=suffix):
                    line = f"{mark}See deev/check{mark[::-1]}{suffix}"
                    self.assertEqual(list(referenced_paths(line, set(), set())), ["deev/check"])

    def test_dashed_filename_before_another_reference(self):
        for other in ("tools/example.py", "`tools/example`", "tools/_example", "tools/example"):
            for join in (" and ", ", ", " or\n", ", and "):
                with self.subTest(other=other, join=join):
                    line = f"_See tools/_entry_--name/check{join}{other}_."
                    self.assertEqual(list(referenced_paths(line, set(), set())),
                                     ["tools/_entry_--name/check", other.strip("`")])
        line = "See _tools/check_--run and tools/other_."
        self.assertEqual(list(referenced_paths(line, {"tools"}, set())), ["tools/check", "tools/other_"])

    def test_emphasized_list_with_trailing_prose(self):
        for path in ("tools/_entry_--name/check", "tools/_check_-name"):
            for other in ("tools/example", "tools/file.py", "`tools/check`"):
                for join in (" and ", " AND ", ", Or\n", " OR ", ", "):
                    for tail in ("", " for details", " for\nmore details"):
                        with self.subTest(path=path, other=other, join=join, tail=tail):
                            line = f"_See {path}{join}{other}{tail}_."
                            self.assertEqual(list(referenced_paths(line, set(), set())),
                                             [path, other.strip("`")])

    def test_emphasized_list_requires_full_target(self):
        Path("tools/_entry_--name").mkdir(parents=True)
        for name in ("tools/_entry", "tools/example", "tools/example_"):
            Path(name).touch()
        self.base = self.commit()
        target = Path("tools/_entry_--name/check")
        for end in ("and tools/example for details", "AND tools/example", "OR tools/example for details"):
            with self.subTest(end=end):
                self.guide.write_text(f"_See {target} {end}_.\n")
                self.select()
                with self.assertRaisesRegex(ValueError, "missing file"):
                    check_references(self.base, self.merge, self.files, set())
                target.touch()
                self.select()
                check_references(self.base, self.merge, self.files, set())
                target.unlink()

    def test_dashes_in_emphasized_lists_and_after_sentences(self):
        for name in ("dev/check", "tools/_check", "tools/_valid_-name", "tools/example", "tools/example_"):
            target = Path(name)
            target.parent.mkdir(exist_ok=True)
            target.touch()
        self.base = self.commit()
        for missing, tracked in (
            ("_See deev/check_--CI/CD uses it.", "_See dev/check_--CI/CD uses it."),
            ("_See tools/_check_-name and tools/example_.", "_See tools/_valid_-name and tools/example_."),
        ):
            with self.subTest(missing=missing):
                self.guide.write_text(missing + "\n")
                self.select()
                with self.assertRaisesRegex(ValueError, "missing file"):
                    check_references(self.base, self.merge, self.files, set())
            with self.subTest(tracked=tracked):
                self.guide.write_text(tracked + "\n")
                self.select()
                check_references(self.base, self.merge, self.files, set())

    def test_emphasis_after_dash_starts_a_new_span(self):
        for dash in ("--build", "--CI/CD"):
            for join in (" and ", " AND ", ", Or\n", ", "):
                for other in ("_testing notes_", "_tests_", "__run tests__", "_tools/other_"):
                    with self.subTest(dash=dash, join=join, other=other):
                        text = f"_See dev/check_{dash}{join}{other}."
                        expected = ["dev/check"]
                        if "/" in other:
                            expected.append("tools/other")
                        self.assertEqual(list(referenced_paths(text, {"dev", "tools"}, set())), expected)
        for other in ("tools/_example", "`_tools/example`", "`tools/_example_`"):
            line = f"_See tools/_check_-name and {other} for details_."
            self.assertEqual(list(referenced_paths(line, set(), set())),
                             ["tools/_check_-name", other.strip("`")])
        line = "_See tools/_check_--build and _run tests_."
        self.assertEqual(list(referenced_paths(line, set(), set())), ["tools/_check"])
        line = "_See tools/_dir/check_--build and _tools/other_."
        self.assertEqual(list(referenced_paths(line, {"tools"}, set())), ["tools/_dir/check", "tools/other"])

    def test_separate_emphasis_requires_original_path(self):
        Path("dev").mkdir()
        Path("dev/check_--build").touch()
        self.base = self.commit()
        target = Path("dev/check")
        for end in ("--CI/CD and _testing notes_", "--build and _run tests_", "--build AND _tests_"):
            with self.subTest(end=end):
                self.guide.write_text(f"_See dev/check_{end}.\n")
                self.select()
                with self.assertRaisesRegex(ValueError, "missing file"):
                    check_references(self.base, self.merge, self.files, set())
                target.touch()
                self.select()
                check_references(self.base, self.merge, self.files, set())
                target.unlink()

    def test_paired_underscores_before_an_underscored_directory(self):
        for path in ("tools/_entry_--name/check", "tools/_check_-name", "tools/my-_file_-name"):
            for tail in ("", " for details"):
                with self.subTest(path=path, tail=tail):
                    line = f"_See {path} and _tools/example{tail}_."
                    self.assertEqual(list(referenced_paths(line, set(), set())), [path, "_tools/example"])

    def test_wrapped_path_context_changes(self):
        self.guide.write_text("Review results and\ntools/check.\n")
        self.base = self.commit()
        self.guide.write_text("Read CONTRIBUTING.md and\ntools/check.\n")
        self.select()
        with self.assertRaisesRegex(ValueError, "missing file"):
            check_references(self.base, self.merge, self.files, set())

    def test_reference_block_boundaries(self):
        self.assertEqual(list(reference_blocks("Review results\n- item\n  continued\n1. next")),
                         ["Review results", "- item\ncontinued", "1. next"])
        Path("tools").mkdir()
        Path("tools/check_file").touch()
        Path("_tools").mkdir()
        Path("_tools/check_").touch()
        for text in ("Read CONTRIBUTING.md and\n**tools/check_file**.",
                     "See _tools/check_file_.", "See __tools/check_file__.",
                     "See **_tools/check_file_**.", "See ___tools/check_file___.",
                     "See `_tools/check_`.", "See **[guide](_tools/check_)**.",
                     "See **tools/check_file\nand CONTRIBUTING.md**.",
                     "> Read CONTRIBUTING.md and\n> tools/check_file.",
                     "Read CONTRIBUTING.md and\n> input/output formats.",
                     "Read [guide](CONTRIBUTING.md) and\n  `tools/check_file`.",
                     "See examples and\ninput/output formats.",
                     "Read CONTRIBUTING.md and\n\ninput/output formats.",
                     "Read CONTRIBUTING.md and\n```text\nexample\n```\ninput/output formats.",
                     "Read CONTRIBUTING.md.\nAnd input/output formats.",
                     "## Read\ninput/output formats.", "Read\n- input/output formats."):
            with self.subTest(text=text):
                self.guide.write_text(text + "\n")
                self.select()
                check_references(self.base, self.merge, self.files, set())

    def test_only_new_reference_blocks_require_validation(self):
        self.guide.write_text("See deev/check.\n")
        self.base = self.commit()
        self.guide.write_text("See deev/check.\n\nRead CONTRIBUTING.md.\n")
        self.select()
        check_references(self.base, self.merge, self.files, set())
        self.guide.write_text("See deev/check.\n\nSee deev/check.\n")
        self.select()
        with self.assertRaisesRegex(ValueError, "missing file"):
            check_references(self.base, self.merge, self.files, set())

    def test_directories_do_not_continue_file_lists(self):
        Path("examples").mkdir()
        Path("examples/guide").touch()
        Path("LICENSE").touch()
        Path("Cargo.lock").touch()
        self.base = self.commit()
        for noun in ("examples", "scripts", "docs"):
            with self.subTest(noun=noun):
                self.guide.write_text(f"See {noun} and input/output formats.\n")
                changed = self.select()
                self.assertFalse(changed)
                check_references(self.base, self.merge, self.files, set())
        for line in ("Review examples/missing.", "Review scripts/missing.",
                     "Read LICENSE and tools/missing.", "Read Cargo.lock and tools/missing."):
            with self.subTest(line=line):
                self.guide.write_text(line + "\n")
                self.select()
                with self.assertRaisesRegex(ValueError, "missing file"):
                    check_references(self.base, self.merge, self.files, set())

    def test_reference_tokens_do_not_shadow_list_syntax(self):
        files = {"Read", "See", "also", "and", "or", "Cargo.lock", "LICENSE", "guide.md.in"}
        for line, expected in (
            ("Read Cargo.lock and tools/check.", ["tools/check"]),
            ("See also LICENSE or tools/check.", ["tools/check"]),
            ("Read guide.md.in and tools/check.", ["guide.md.in", "tools/check"]),
            ("Read `` tools/check ``.", ["tools/check"]),
            ("Read dev/check. And tags/releases need approval.", ["dev/check"]),
            ("See Cargo.lock. Or tags/releases need approval.", []),
        ):
            with self.subTest(line=line):
                self.assertEqual(list(referenced_paths(line, files, files)), expected)

    def test_link_titles_require_full_checks(self):
        for title in ('"Run cargo test"', '"unknown-tool -x input.txt"', "'Docs'"):
            with self.subTest(title=title):
                self.guide.write_text(f"Check [guide](CONTRIBUTING.md {title}).\n")
                self.assertFalse(self.select())
                check_references(self.base, self.merge, self.files, set())

    def test_relative_links_and_hidden_paths(self):
        workflow = Path(".github/workflows/ci.yml")
        workflow.parent.mkdir(parents=True)
        workflow.touch()
        self.base = self.commit()
        self.guide.write_text("Read [rules](./CONTRIBUTING.md#review) and .github/workflows/ci.yml.\n")
        changed = self.select()
        self.assertTrue(changed)
        check_guidance(self.merge, changed, self.files, set())
        check_references(self.base, self.merge, self.files, set())
        for target, error in (("./CONTRIBUTING.md#missing", "missing anchor"),
                              ("../CONTRIBUTING.md", "invalid local link"),
                              ("/CONTRIBUTING.md", "invalid local link")):
            with self.subTest(target=target):
                self.guide.write_text(f"Read [rules]({target}).\n")
                self.select()
                with self.assertRaisesRegex(ValueError, error):
                    check_references(self.base, self.merge, self.files, set())

    def test_file_and_directory_spellings_are_distinct(self):
        for text in ("See [rules](CONTRIBUTING.md/).", "See [rules](CONTRIBUTING.md/.).",
                     "See [rules](./CONTRIBUTING.md/#review).", "See CONTRIBUTING.md/.",
                     "See /docs/missing.md.", "See /CONTRIBUTING.md.", "See /scripts/check."):
            with self.subTest(text=text):
                self.guide.write_text(text + "\n")
                changed = self.select()
                self.assertTrue(changed)
                with self.assertRaisesRegex(ValueError, "missing file|invalid local link"):
                    check_guidance(self.merge, changed, self.files, set())
                with self.assertRaisesRegex(ValueError, "missing file|invalid local link"):
                    check_references(self.base, self.merge, self.files, set())

    def test_wrapped_project_links(self):
        self.assertTrue(plain("Read this.", "[One](https://example.invalid) and\n[Two](README.md)."))

    def test_bare_command_in_committed_guide(self):
        example = "kili id npub 79be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798"
        prose = self.guide.read_text()
        self.guide.write_text(prose + example + "\n")
        self.assertFalse(self.select())
        self.base = self.head
        self.guide.write_text(prose)
        self.assertFalse(self.select())

    def test_quoted_executable_in_committed_guide(self):
        prose = self.guide.read_text()
        self.base = self.commit()
        key = "79be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798"
        for name in ("kili", '"kili"', "'kili'"):
            example = f"Check output with {name} id npub {key}\nKeep the result.\n"
            for content in (prose + "\n" + example, prose):
                self.guide.write_text(content)
                with self.subTest(name=name, adding=content != prose):
                    self.assertFalse(self.select())
                self.base = self.head

    def test_command_prompts_in_committed_guides(self):
        Path("README.md").write_text("Project.\n")
        prose = self.guide.read_text()
        self.base = self.commit()
        for example in ("Check output with: wc README.md AGENTS.md\nKeep the result.",
                        "Check output with ls .",
                        "Check the source tree. Paste ls src tests docs into your terminal.",
                        "Check the source tree. Paste [ls](README.md) src tests docs into your terminal.",
                        "Check the source tree. Paste ls src tests docs\nin the terminal.",
                        "Check the source tree and paste ls src tests docs.",
                        "Check the source tree. First, tree acceptance relay\nRecord the results.",
                        "Check the source tree. First, [tree](README.md) acceptance relay\nRecord the results."):
            for content in (prose + "\n" + example + "\n", prose):
                self.guide.write_text(content)
                with self.subTest(example=example, adding=content != prose):
                    self.assertFalse(self.select())
                self.base = self.head

    def test_introductions_cannot_turn_arguments_into_prose(self):
        for intro in ("First,", "First", "Review,", "When authorized,", "Check the tree,",
                      "Check the tree, then", "Check the tree then", "Check the results first,",
                      "Check the results. First,", "Check the results. [First](README.md),"):
            for command in ("tree acceptance relay", "[tree](README.md) acceptance relay", "file acceptance relay"):
                for ending in (".", "\nRecord the results."):
                    text = f"{intro} {command}{ending}"
                    with self.subTest(text=text):
                        self.assertFalse(plain("Check results.", text))
                        self.assertFalse(plain(text, "Check results."))
        for text in ("Check results, verify ON.", "Review the changes, verify ON\nRecord results.",
                     "Check the tree. Check tree acceptance relay\nRecord the results.",
                     "Check tree acceptance relay\nKeep evidence.",
                     "Check results, keep tree acceptance relay\nKeep the results.",
                     "Check results, comments, tree acceptance relay.",
                     "Check results, tree acceptance relay, comments.",
                     "Check results,\nRead the results.", "Check results and\nRecord the results.",
                     "Check results\n[Two](README.md).", "Check the results\nKomori.",
                     "Check the results second tree acceptance relay.",
                     "Check results, [tree](README.md) acceptance relay.",
                     "Check results, then verify the merged tree acceptance relay."):
            with self.subTest(text=text):
                self.assertFalse(plain("Check results.", text))
                self.assertFalse(plain(text, "Check results."))
        for text in ("Check results first. Record the results.",
                     "Check results, then verify the merged tree.",
                     "When authorized, require independent review.",
                     "Record revisions, blockers, fixing PRs and verification."):
            with self.subTest(text=text):
                self.assertTrue(plain("Check results.", text))

    def test_only_reviewed_words_and_sentence_openings(self):
        for text in ("Check results. Paste file evidence.", "Check results and paste file evidence.",
                     "Check results and [paste](README.md) file evidence.",
                     "Read [unfamiliar](README.md) and docs/input.",
                     "Read the unfamiliar rules.", "Read the rules. Unfamiliar task.",
                     "Check the tree. file evidence\nKeep the result.",
                     "Check results! file evidence.", "Check results. Read results. file evidence.",
                     "Check results. [file](README.md) evidence.", "Check results. Open file evidence.",
                     "Check results. go work.", "Check results and ls src tests.",
                     "Read the rules. Check ls src tests.", "Check results and ls.",
                     "Check the rules. Use file evidence.", "Read the rules and use file evidence.",
                     "Check the chec\u212a results.", "Check results..", "Read the unfamiliar.",
                     "Check results. Publication rules.", "Read the [unfamiliar](README.md) rules.",
                     "Check results and unknown-tool input."):
            with self.subTest(text=text):
                self.assertFalse(plain("Read results.", text))
                self.assertFalse(plain(text, "Read results."))
        for text in ("Check the source tree. Read the rules.", "Check results! Keep the evidence.",
                     "Check the results. Open a second linked issue only for a distinct action.",
                     "Read the rules. Follow the rules. Record the results."):
            with self.subTest(text=text):
                self.assertTrue(plain("Read results.", text))

    def test_command_context_does_not_depend_on_the_executable_name(self):
        for text in ("Check output with tool input.", "Read results using newtool input.",
                     "Check results via [tool](README.md) input.", "Check results: tool input.",
                     "Check results [with](README.md) tool input.", "Check output with\nall files.",
                     "Check results WITH tool input.", "Read results. Example tool input.",
                     "Check results. Try tool input.", "Check results like tool input.",
                     "Check results; tool input.", "Check tool .", "Read tool 123.",
                     "Read [Check ls .](README.md).", "Read [Check ls 123](README.md).",
                     "Check output from wc src tests.", "Check results by running wc src tests.",
                     "Check results such  as tool input.", "Check results. Use ls src tests.",
                     "Read results from tool input.", "Read output tool input.",
                     "Check results by tool input.", "Check results after running tool input.",
                     "Check results after executing tool input.", "Check results invoking tool input.",
                     "Check results. Use one tool input.", "Check results. Enter tool input.",
                     "Check results. Type tool input.", "Check commands tool input.",
                     "Check wc README.md AGENTS.md.", "Read tool README.md.",
                     "Read [tool](README.md) AGENTS.md.", "Check tool docs/input.",
                     "Read tool and docs/input.", "Read docs/input and tool args.",
                     "Read results with linked issues tool input."):
            with self.subTest(text=text):
                self.assertFalse(plain("Read results.", text))
                self.assertFalse(plain(text, "Read results."))
        for text in ("Keep any needed issue where the fix belongs, with linked issues only for distinct actions.",
                     "Record reproductions, revisions, fixing PRs and verification; skip routine mirrors.",
                     "Use one GitHub issue in the repository that owns the fix.",
                     "Follow the review rules. Use the existing project owner.",
                     "Read README.md and .github/workflows/ci.yml.", "Read [rules](README.md) and docs/input."):
            with self.subTest(text=text):
                self.assertTrue(plain("Read results.", text))

    def test_quotes_are_not_command_boundaries(self):
        for name in ('ki"li"', "k'i'li", "ki''li", 'ki""li', '"new-tool"', "'s'",
                     "'echo'", '"Pipsqueak"', "'komori'", "kili'", 'kili"', "ki'sli",
                     "'s", "ki's li's", "['kili'](README.md)", '["kili"](README.md)'):
            text = f"Check output with {name} input."
            with self.subTest(name=name):
                self.assertFalse(plain("Read results.", text))
                self.assertFalse(plain(text, "Read results."))
        self.assertTrue(plain("Read the project's rules.", "Read the repository's rules."))

    def test_indented_code_and_executables_in_committed_guides(self):
        prose = self.guide.read_text()
        self.base = self.commit()
        for example in (" \tRead results.", "-     Read results.",
                        "Try kili.exe id npub 79be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798."):
            for content in (prose + "\n" + example + "\n", prose):
                self.guide.write_text(content)
                with self.subTest(example=example, adding=content != prose):
                    self.assertFalse(self.select())
                self.base = self.head

    def test_command_examples_inside_prose(self):
        for text in ("  \tRead results.", "   \tRead results.", "1.     Read results.",
                     "Read [KILI.EXE](README.md) id npub input.", "Check helper.cmd arguments.",
                     "Check example.sh input.", "Follow tool.py instructions.", "Read helper-.exe input.",
                     "Check Pipsqueak and Komori status.", "Read [Komori](README.md) status.",
                     "Try unknown args.", "Check Kili id npub input.", "Read PIPSQUEAK help.",
                     "Read komori status.", "Check helper.exe.", "Check [tool.exe](README.md)."):
            with self.subTest(text=text):
                self.assertFalse(plain("Read this.", text))
                self.assertFalse(plain(text, "Read this."))
        self.assertTrue(plain("Read this.", "- Read results.\n  Keep the evidence."))
        self.assertTrue(plain("Read this.", "Read README.md and .github/workflows/ci.yml."))
        self.assertTrue(plain("Read this.", "Kili, Pipsqueak and Komori need no repeat permission."))

    def test_project_lists_and_emphasis_preserve_command_arguments(self):
        for name in ("kili", "[kili](README.md)", "KOMORI", "[Pipsqueak](README.md)",
                     "cargo", "[git](README.md)"):
            for separator in (" ", "\n"):
                text = f"Read {name}{separator}Pipsqueak and\nKomori."
                with self.subTest(text=text):
                    self.assertFalse(plain("Read this.", text))
                    self.assertFalse(plain(text, "Read this."))
        for label in ("_kili_", "__Kili__", "_komori_", "**pipsqueak**"):
            text = f"Read [{label}](README.md) id npub input."
            with self.subTest(label=label):
                self.assertFalse(plain("Read this.", text))
                self.assertFalse(plain(text, "Read this."))
        self.assertTrue(plain("Read this.", "Kili, Pipsqueak and\nKomori."))

    def test_unchanged_list_fence_requires_full_checks(self):
        for marker in ("- ", "1. ", "+ - "):
            for fence in ("```", "~~~~"):
                opening = marker + fence + "text\n"
                old = opening + "\nKeep the evidence.\n"
                new = opening + " " * len(marker) + "Read results.\n\nKeep the evidence.\n"
                with self.subTest(marker=marker, fence=fence):
                    self.assertFalse(plain(old, new))
                    self.assertFalse(plain(new, old))
                    # Blank lines isolate the fence check from edit boundaries.
                    isolated = opening + "\n" + new.removeprefix(opening)
                    self.assertFalse(plain(old, isolated))
                    self.assertFalse(plain(isolated, old))

    def test_unchanged_html_code_blocks_require_full_checks(self):
        for tag in ("pre", "code", "kbd", "samp", "textarea", "script", "style", "listing", "xmp", "plaintext"):
            for opening in (f"<{tag}>", f'<{tag.upper()} class="example">'):
                old = f"{opening}\n\nRead results.\n\n</{tag}>"
                new = old.replace("Read results.", "Check results.")
                with self.subTest(opening=opening):
                    self.assertFalse(plain(old, new))
                    self.assertFalse(plain(new, old))
        self.assertFalse(plain("<Pre>\n\nRead results.", "<Pre>\n\nKeep results."))
        self.assertTrue(plain("Read results.", "Read [code](README.md)."))
        self.assertTrue(plain("Use `<prefix>`.\n\nRead results.", "Use `<prefix>`.\n\nCheck results."))

    def test_unchanged_command_before_edited_arguments(self):
        Path("README.md").write_text("Guide.\n")
        for label in ("kili", "_kili_", "echo"):
            prefix = f"Read [{label}](README.md)\n"
            self.guide.write_text(prefix)
            self.base = self.commit()
            for suffix in ("Pipsqueak and\nKomori.\n", ""):
                self.guide.write_text(prefix + suffix)
                with self.subTest(label=label, adding=bool(suffix)):
                    self.assertFalse(self.select())
                self.base = self.head

    def test_edits_must_preserve_block_boundaries(self):
        for old, new in (
            ("Read kili\n\nRead results.", "Read kili\nRead results."),
            ("Read kili\nRead results.", "Read kili\nKeep the evidence."),
            ("Read results.\nkili id", "Keep the evidence.\nkili id"),
            ("Read kili\n\nKeep results.", "Read kili\nRead results.\n\nKeep results."),
            ("Read kili\n", "Read kili\n  Read results.\n"),
            ("- Read kili\n", "- Read kili\nRead results.\n"),
            ("Read kili\n", "Read kili\n- Read results.\n"),
        ):
            with self.subTest(old=old, new=new):
                self.assertFalse(plain(old, new))
                self.assertFalse(plain(new, old))
        for prefix in ("Read kili\n\n", "## Review\n", "- Check results.\n"):
            with self.subTest(prefix=prefix):
                self.assertTrue(plain(prefix + "- Read results.\n", prefix + "- Keep results.\n"))
        self.assertTrue(plain("Check results.\n## Review", "Read results.\n## Review"))
        self.assertTrue(plain("Read results.\n\nRead kili", "Check results.\n\nRead kili"))

    def test_bare_commands_have_no_argument_limit(self):
        for text in ("unknown-tool one two three", "new_tool one two THREE four five six",
                     "- tool one two three four", "  * tool\tone two three  ",
                     "tool one two input.txt", "tool one two path/to/file",
                     "1. tool one two three", "[tool one two three](README.md)",
                     "Check [tool one two three](README.md).",
                     "Try kili id npub input.", "See [kili id](README.md).",
                     "First line,\ntool one and two\nthen more prose.",
                     "First line,\necho tests and CI\nthen more prose."):
            with self.subTest(text=text):
                self.assertFalse(plain("Read this.", text))
                self.assertFalse(plain(text, "Read this."))

    def test_wrapped_coordination_prose(self):
        text = ("Authorization includes the issue reports, technical comments,\n"
                "cross-links and scoped PRs needed to complete that task across these four\n"
                "repositories. Continue coordination.\n"
                "- Link the fixing PR. Return consumer\n"
                "  verification results to the owning issue or PR and close only after its\n"
                "  acceptance is met.")
        self.assertTrue(plain("Read this.", text))
        self.assertTrue(plain(text, "Read this."))

    def test_wrapped_commands_cannot_use_argument_punctuation_as_prose(self):
        for command in ("rg error, src tests", "rg fn. src tests",
                        "unknown-tool first, second third", "unlisted word. Next sentence.",
                        "rg the PR and src", "RG_CONFIG_PATH=test rg pattern", "Check MODE=debug.",
                        "Look at [rg fn. src](README.md).", "Read [rg fn. src](README.md)."):
            # The final line can itself force full checks. Test without it too.
            for suffix in ("", "\nthen more prose.", "\nwith more prose."):
                text = f"First line,\n{command}{suffix}"
                for old, new in (("Read this.", text), (text, "Read this.")):
                    with self.subTest(old=old, new=new):
                        self.assertFalse(plain(old, new))

        self.assertTrue(plain("Read this.", "Verify changes across\nall affected repositories."))
        self.assertFalse(plain("Verify changes across\n", "Verify changes across\nall affected repositories."))
        self.assertTrue(plain("Read this.", "Follow [shared rules](CONTRIBUTING.md)."))
        self.assertFalse(plain("Read this.", "Follow [shared rules one two](CONTRIBUTING.md)."))

    def test_punctuation_and_markdown_do_not_hide_commands(self):
        for text in ("ls . AGENTS.md CONTRIBUTING.md", "ls AGENTS.md CONTRIBUTING.md LICENSE;",
                     "ls .", "ls src;", "ls README.md && pwd", "ls src .; pwd",
                     "First line,\nrg and LICENSE src\nthen more prose.",
                     "First line,\nrg and PR src\nthen more prose.",
                     "First line,\nall checks and PR rules\nwith more prose.",
                     "[ls](CONTRIBUTING.md) AGENTS.md CONTRIBUTING.md LICENSE",
                     "[ls](CONTRIBUTING.md) AGENTS.md.",
                     "**ls AGENTS.md CONTRIBUTING.md LICENSE**", "*ls* AGENTS.md",
                     "__ls__ AGENTS.md", "_ls AGENTS.md_", "- **ls** AGENTS.md",
                     "## ls AGENTS.md", "1. [ls](CONTRIBUTING.md) AGENTS.md", "./tool one two",
                     "[**ls**](CONTRIBUTING.md) AGENTS.md", "ls [src](CONTRIBUTING.md)"):
            for old, new in (("Read this.", text), (text, "Read this.")):
                with self.subTest(old=old, new=new):
                    self.assertFalse(plain(old, new))

        self.assertTrue(plain("Read this.", "Record results; skip routine mirrors."))

    def test_capitalization_does_not_make_an_executable_prose(self):
        for command in ("GET data:,one data:,two data:,three", "Write-Output one two three",
                        "GET data:,one", "Unknown one two three.", "Get-Item README.md",
                        "Kili id npub input", "KILI id npub input", "Kili.exe id npub input"):
            for text in (command, f"- {command}", f"[{command}](CONTRIBUTING.md)",
                         f"See [{command}](CONTRIBUTING.md)."):
                with self.subTest(text=text):
                    self.assertFalse(plain("Read this.", text))
                    self.assertFalse(plain(text, "Read this."))
        self.assertTrue(plain("Read this.", "Kili, Pipsqueak and Komori share checks."))

    def test_markdown_line_breaks_cannot_hide_commands(self):
        for sep in ("\n", "\r\n", "\r", "\v", "\f", "\x1c", "\x1d", "\x1e", "\x85", "\u2028", "\u2029"):
            text = sep.join(("First line,", "rg fn. src tests", "then more prose."))
            with self.subTest(sep=sep):
                self.assertFalse(plain("Read this.", text))
                self.assertFalse(plain(text, "Read this."))
        self.assertTrue(plain("Read this.\r\n", "Follow these rules.\r\n"))

    def test_shell_keywords_are_not_general_sentence_openings(self):
        for command in ("If exist README.md type README.md",
                        "If not exist missing.txt type AGENTS.md",
                        "For %f in (README.md AGENTS.md) do type %f",
                        "For %%f in (README.md AGENTS.md) do type %%f",
                        "Verify ON", "Verify OFF", "Verify"):
            for text in (command, "- " + command, "## " + command,
                         f"See [{command}](CONTRIBUTING.md).",
                         command + "\nwith more prose."):
                with self.subTest(text=text):
                    self.assertFalse(plain("Read this.", text))
                    self.assertFalse(plain(text, "Read this."))
        self.assertTrue(plain("Read this.", "For an authorized merge, verify the results."))

    def test_familiar_openings_need_complete_paragraphs(self):
        for line in ("Check results", "Link the file", "Read three words", "Verify the target"):
            with self.subTest(line=line):
                self.assertFalse(plain("Read this.", line))
                self.assertFalse(plain(line + "\n\nRead this.", "Read this."))
                self.assertTrue(plain("Read this.", line + "."))
        for line in ("Read %PATH%.", "Read README.md & dir.", "Check (results)."):
            self.assertFalse(plain("Read this.", line))

    def test_heading_words_are_not_command_prefixes(self):
        for text in ("PR README.md AGENTS.md Cargo.tom?", "## PR README.md AGENTS.md Cargo.toml",
                     "## PR scope README.md", "## PR src tests", "PR src tests.",
                     "See [PR README.md](CONTRIBUTING.md).", "## Look README.md",
                     "## Inspect README.md", "## See README.md", "## Link the file",
                     "## Read README.md", "Read README.m?", "Look pattern src.",
                     "Inspect README.md.", "See ..", "See README.md AGENTS.md.",
                     "Read README.m? and AGENTS.md.",
                     "Read README.m?\nwith more prose.", "Follow [PR](README.md).",
                     "See README.md AGENTS.md\nwith more prose."):
            with self.subTest(text=text):
                self.assertFalse(plain("Read this.", text))
                self.assertFalse(plain(text, "Read this."))
        self.assertTrue(plain("## PR scope\n", "## New scope\n"))

    def test_examples_and_commands_stay_full(self):
        for text in ("```sh\necho hello\n```", "~~~\nexercise\n~~~", "    example",
                     "Run `unknown command`.", "cargo test", "$ do-something", "do-new --help",
                     "unknown-tool -x input.txt", "Run [cargo test](README.md).",
                     "Check [cargo test](README.md).", "Invoke [new-tool](README.md).",
                     "Run $(touch unexpected).", "Run [`echo hi`](guide.md).", "dev/check tools", "<pre>sample</pre>"):
            with self.subTest(text=text):
                self.assertFalse(plain("Read this.", text))
                self.assertFalse(plain(text, "Read this."))
        self.assertFalse(Path("unexpected").exists())
