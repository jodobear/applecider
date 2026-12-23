"""Private closeouts must keep failed tasks and missing measurements distinct."""
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

TOOL = Path(__file__).with_name('measure')


class Closeouts(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))

    def call(self, action, *args, code=0):
        result = subprocess.run([TOOL, action, self.directory, *args], capture_output=True, text=True)
        self.assertEqual(result.returncode, code, result.stderr)
        return result.stdout.strip()

    def record(self, project, task, *args, cohort='consumer', code=0):
        return self.call('record', project, cohort, task, 'a' * 40, 'trial', *args, code=code)

    def test_unknowns_and_mixed_cohorts(self):
        self.record('kili', 'one', '--first-pass', 'no', '--tool-retries', '2')
        self.record('kili', 'two', '--first-pass', 'yes', '--tool-retries', '0')
        self.record('kili', 'three')
        self.record('kili', 'four', cohort='other')
        self.record('timeline', 'one')
        group, other, timeline = json.loads(self.call('summary'))
        self.assertEqual(group['tasks'], 3)
        self.assertEqual(group['first_pass'], dict(yes=1, observed=2))
        self.assertEqual(group['tool_retries'], dict(total=2, median=1, observed=2))
        self.assertIsNone(group['wait_seconds']['total'])
        self.assertEqual(other['cohort'], 'other')
        self.assertEqual(timeline['project'], 'timeline')

    def test_duplicate_never_overwrites_or_counts_twice(self):
        path = Path(self.record('applecider', 'one'))
        self.assertEqual(path.stat().st_mode & 0o077, 0)
        original = path.read_text()
        self.record('applecider', 'one', cohort='other', code=2)
        self.assertEqual(path.read_text(), original)
        (self.directory / 'copy.json').write_text(original)
        self.call('summary', code=2)

    def test_private_records_stay_outside_other_checkouts(self):
        root = self.directory
        for kind in ('checkout', 'linked'):
            with self.subTest(kind=kind):
                repo = root / kind
                repo.mkdir()
                if kind == 'checkout':
                    (repo / '.git').mkdir()
                    (repo / '.git/HEAD').write_text('ref: refs/heads/master\n')
                else:
                    (repo / '.git').write_text('gitdir: ../checkout/.git/worktrees/linked\n')
                alias = root / (kind + '-alias')
                alias.symlink_to(repo, target_is_directory=True)
                self.directory = alias / 'private' / 'records'
                self.record('timeline', 'one', code=2)
                self.assertFalse((repo / 'private').exists())

    def test_empty_or_invalid_data(self):
        self.call('summary', code=2)
        self.record('timeline', '../one', code=2)
        self.record('timeline', 'one', '--corrections', '-1', code=2)
        path = Path(self.record('timeline', 'one'))
        row = json.loads(path.read_text())
        row['review_defects'] = False
        path.write_text(json.dumps(row))
        self.call('summary', code=2)


if __name__ == '__main__':
    unittest.main()
