#!/usr/bin/env python3
"""Exercise selector through its public CLI using isolated external state."""

from concurrent.futures import ThreadPoolExecutor
import copy
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
COMMAND = ROOT / 'dev/next-task'


class Selector(unittest.TestCase):
    def setUp(self):
        self.scratch = tempfile.TemporaryDirectory(prefix='selector-', dir=os.environ.get('SELECTOR_TEST_TMPDIR', os.environ.get('TMPDIR')))
        self.addCleanup(self.scratch.cleanup)
        self.folder = Path(self.scratch.name)
        self.state = self.folder / 'state.json'
        self.backlog = self.folder / 'backlog.json'
        self.data = json.loads((ROOT / 'docs/backlog.json').read_text())
        self.write_backlog()

    def write_backlog(self):
        self.backlog.write_text(json.dumps(self.data))

    def call(self, *args, valid=True):
        result = subprocess.run([str(COMMAND), '--backlog', str(self.backlog), '--state', str(self.state), *args], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0 if valid else 2, result.stderr)
        if valid:
            return json.loads(result.stdout)
        self.assertEqual(result.stdout, '')
        self.assertIn('next-task:', result.stderr)

    def finish(self, owner, task):
        return self.call('complete', '--owner', owner, '--task', task,
                         '--revision', 'a' * 40, '--check', 'tests passed', '--artifact', 'review:local')

    def test_initial_order_and_restart(self):
        self.assertEqual(self.call('validate')['eligible'], ['D1', 'D2', 'D3'])
        self.assertEqual(self.call('next')['task']['id'], 'D1')
        self.assertFalse(self.state.exists())
        first = self.call('claim', '--owner', 'a')
        self.assertEqual(first['task']['id'], 'D1')
        self.assertFalse(first['resumed'])
        before = self.state.read_bytes()
        self.assertTrue(self.call('claim', '--owner', 'a')['resumed'])
        self.assertEqual(self.state.read_bytes(), before)
        self.assertEqual(self.call('claim', '--owner', 'b')['task']['id'], 'D2')
        self.assertEqual(self.call('claim', '--owner', 'c')['task']['id'], 'D3')
        self.assertIsNone(self.call('claim', '--owner', 'd')['task'])
        self.finish('a', 'D1')
        self.finish('b', 'D2')
        self.assertIsNone(self.call('next')['task'])
        self.finish('c', 'D3')
        for task in ['E', 'F', 'G', 'H', 'I']:
            self.assertEqual(self.call('claim', '--owner', 'a')['task']['id'], task)
            self.finish('a', task)
        self.assertIsNone(self.call('next')['task'])

    def test_concurrent_different_owners(self):
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(lambda i: self.call('claim', '--owner', str(i)), range(8)))
        ids = [r['task']['id'] for r in results if r['task']]
        self.assertEqual(sorted(ids), ['D1', 'D2', 'D3'])
        self.assertEqual(len(json.loads(self.state.read_text())['tasks']), 3)

    def test_concurrent_same_owner_dispatches_once(self):
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(lambda _: self.call('claim', '--owner', 'a'), range(8)))
        self.assertEqual(sum(not r['resumed'] for r in results), 1)
        self.assertEqual({r['task']['id'] for r in results}, {'D1'})

    def test_conflicting_ownership_waits(self):
        self.data['tasks'][1]['owns'] = ['applecider/docs/']
        self.write_backlog()
        self.call('claim', '--owner', 'a')
        self.assertEqual(self.call('claim', '--owner', 'b')['task']['id'], 'D3')
        self.finish('a', 'D1')
        self.assertEqual(self.call('next')['task']['id'], 'D2')

    def test_invalid_backlogs(self):
        good = copy.deepcopy(self.data)
        for change in [
            lambda d: d['tasks'].append(copy.deepcopy(d['tasks'][0])),
            lambda d: d['tasks'][0].update(depends_on=['missing']),
            lambda d: d['tasks'][0].update(depends_on=['D2']),
            lambda d: d['tasks'][0].update(depends_on=['D2', 'D2']),
            lambda d: d['tasks'][0].update(owns=['../secret']),
            lambda d: d['tasks'][0].update(closure=[]),
            lambda d: d.update(version=True),
        ]:
            self.data = copy.deepcopy(good)
            change(self.data)
            if self.data['tasks'][0]['depends_on'] == ['D2']:
                self.data['tasks'][1]['depends_on'] = ['D1']
            self.write_backlog()
            self.call('validate', valid=False)
            self.assertFalse(self.state.exists())
        self.backlog.write_text('{"version":1,"version":1,"tasks":[]}')
        self.call('validate', valid=False)

    def test_malformed_states_preserved(self):
        claimed = {'status': 'claimed', 'owner': 'a'}
        invalid = [
            '{', '{"version":1,"tasks":{},"tasks":{}}',
            '{"version":1,"tasks":{"D1":{},"D1":{}}}',
            json.dumps({'version': 1, 'tasks': {'D1': claimed, 'D2': claimed}}),
            json.dumps({'version': 1, 'tasks': {'E': claimed}}),
            json.dumps({'version': 1, 'tasks': {'Z': claimed}}),
            json.dumps({'version': 1, 'tasks': {'D1': {'status': 'pending'}}}),
            json.dumps({'version': 1, 'tasks': {'D1': []}}),
            json.dumps({'version': 1, 'tasks': {'D1': dict(claimed, status='done')}}),
        ]
        for raw in invalid:
            self.state.write_text(raw)
            self.call('claim', '--owner', 'a', valid=False)
            self.assertEqual(self.state.read_text(), raw)

    def test_existing_conflicts_fail(self):
        self.data['tasks'][1]['owns'] = ['applecider/']
        self.write_backlog()
        self.state.write_text(json.dumps({'version': 1, 'tasks': {
            'D1': {'status': 'claimed', 'owner': 'a'},
            'D2': {'status': 'claimed', 'owner': 'b'}}}))
        self.call('validate', valid=False)

    def test_completion_requires_owner_and_evidence(self):
        self.call('claim', '--owner', 'a')
        before = self.state.read_bytes()
        for owner, revision, check in [('b', 'a' * 40, 'passed'), ('a', 'bad', 'passed'), ('a', 'a' * 40, '')]:
            self.call('complete', '--owner', owner, '--task', 'D1', '--revision', revision,
                      '--check', check, '--artifact', 'review:local', valid=False)
            self.assertEqual(self.state.read_bytes(), before)

    def test_state_inside_checkout_rejected(self):
        self.state = ROOT / 'selector-state-must-not-exist.json'
        self.call('validate', valid=False)
        self.assertFalse(self.state.exists())


if __name__ == '__main__':
    unittest.main(verbosity=2)
