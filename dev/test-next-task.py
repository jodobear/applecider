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

    def state_data(self, **records):
        return {'version': 3, 'backlog': self.data, 'tasks': records}

    def write_backlog(self):
        self.backlog.write_text(json.dumps(self.data))

    def call(self, *args, valid=True):
        result = subprocess.run([str(COMMAND), '--backlog', str(self.backlog), '--state', str(self.state), *args], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0 if valid else 2, result.stderr)
        if valid:
            return json.loads(result.stdout)
        self.assertEqual(result.stdout, '')
        self.assertIn('next-task:', result.stderr)
        return result.stderr

    def finish(self, owner, task):
        return self.call('complete', '--owner', owner, '--task', task,
                         '--revision', 'a' * 40, '--check', 'tests passed', '--artifact', 'review:local')

    def test_terminal_scope_and_retired_ownership(self):
        tasks = {t['id']: t for t in self.data['tasks']}
        self.assertNotIn('H', tasks)
        self.assertEqual(tasks['I']['owns'], ['headless-timeline/'])
        self.assertEqual(tasks['I']['depends_on'], ['E5'])
        self.assertEqual(tasks['E5']['owns'].count('kili/'), 1)
        for task in ('F', 'G'):
            self.assertEqual(tasks[task]['owns'], ['kili/'])
        for task in tasks.values():
            for path in task['owns']:
                self.assertIn(path.split('/')[0],
                              {'applecider', 'headless-timeline', 'kili'})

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
        for task in ['E', 'E5', 'F', 'G', 'I']:
            self.assertEqual(self.call('claim', '--owner', 'a')['task']['id'], task)
            self.finish('a', task)
        self.assertIsNone(self.call('next')['task'])

    def test_e5_blocks_f_and_preserves_claimed_f_recovery_evidence(self):
        current = copy.deepcopy(self.data)
        self.data['tasks'] = [t for t in self.data['tasks'] if t['id'] != 'E5']
        next(t for t in self.data['tasks'] if t['id'] == 'F')['depends_on'] = ['E']
        next(t for t in self.data['tasks'] if t['id'] == 'I')['depends_on'] = ['G']
        self.write_backlog()
        for task in ['D1', 'D2', 'D3', 'E']:
            self.assertEqual(self.call('claim', '--owner', 'a')['task']['id'], task)
            self.finish('a', task)
        self.assertEqual(self.call('claim', '--owner', 'f-worker')['task']['id'], 'F')
        original = self.state.read_bytes()
        archived = json.loads(original)
        done = copy.deepcopy({k: v for k, v in archived['tasks'].items()
                              if v['status'] == 'done'})
        self.data = current
        self.write_backlog()
        for command in [('validate',), ('next',), ('claim', '--owner', 'f-worker'),
                        ('complete', '--owner', 'f-worker', '--task', 'F',
                         '--revision', 'a' * 40, '--check', 'ok', '--artifact', 'review')]:
            self.assertIn('backlog changed', self.call(*command, valid=False))
            self.assertEqual(self.state.read_bytes(), original)
        # Manual recovery on a separate scratch file, never shared live state.
        self.state = self.folder / 'reconciled.json'
        self.state.write_text(json.dumps(self.state_data(**done)))
        self.assertEqual(self.call('validate')['eligible'], ['E5'])
        self.assertEqual(self.call('next')['task']['id'], 'E5')
        self.assertEqual(self.call('claim', '--owner', 'gate')['task']['id'], 'E5')
        self.assertIsNone(self.call('claim', '--owner', 'f-worker')['task'])
        self.finish('gate', 'E5')
        self.assertEqual(self.call('validate')['eligible'], ['F', 'I'])
        self.assertEqual(self.call('claim', '--owner', 'f-worker')['task']['id'], 'F')
        self.assertEqual(self.call('claim', '--owner', 'timeline-worker')['task']['id'], 'I')
        self.assertIsNone(self.call('next')['task'])
        self.finish('f-worker', 'F')
        self.assertEqual(self.call('next')['task']['id'], 'G')
        self.assertEqual(self.call('validate')['eligible'], ['G'])
        self.finish('timeline-worker', 'I')
        self.assertEqual(self.call('validate')['eligible'], ['G'])
        recovered = json.loads(self.state.read_text())['tasks']
        self.assertEqual({k: recovered[k] for k in done}, done)
        self.assertEqual((self.folder / 'state.json').read_bytes(), original)

    def test_selective_reconciliation_retains_unrelated_claim_and_done(self):
        for task in ['D1', 'D2', 'D3', 'E', 'E5']:
            self.assertEqual(self.call('claim', '--owner', 'a')['task']['id'], task)
            self.finish('a', task)
        self.call('claim', '--owner', 'f-worker')
        self.call('claim', '--owner', 'timeline-worker')
        self.finish('f-worker', 'F')
        self.call('claim', '--owner', 'g-worker')
        original = self.state.read_bytes()
        archived = json.loads(original)
        next(t for t in self.data['tasks'] if t['id'] == 'F')['closure'].append('New acceptance')
        self.write_backlog()
        for owner in ['g-worker', 'timeline-worker']:
            self.assertIn('backlog changed', self.call('claim', '--owner', owner, valid=False))
            self.assertEqual(self.state.read_bytes(), original)
        affected = {'F'}
        while True:
            expanded = affected | {t['id'] for t in self.data['tasks']
                                   if affected.intersection(t['depends_on'])}
            if expanded == affected:
                break
            affected = expanded
        self.assertEqual(affected, {'F', 'G'})
        # Operator retains all archived evidence, requeues affected work only.
        retained = {k: v for k, v in archived['tasks'].items() if k not in affected}
        self.state = self.folder / 'selective.json'
        self.state.write_text(json.dumps(self.state_data(**retained)))
        self.call('validate')
        self.assertTrue(self.call('claim', '--owner', 'timeline-worker')['resumed'])
        self.assertEqual(json.loads(self.state.read_text())['tasks'], retained)
        self.assertEqual((self.folder / 'state.json').read_bytes(), original)
        self.assertEqual(archived['tasks']['F']['status'], 'done')
        self.assertEqual(archived['tasks']['G']['owner'], 'g-worker')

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
            json.dumps(self.state_data(D1=claimed, D2=claimed)),
            json.dumps(self.state_data(E=claimed)),
            json.dumps(self.state_data(Z=claimed)),
            json.dumps(self.state_data(D1={'status': 'pending'})),
            json.dumps(self.state_data(D1=[])),
            json.dumps(self.state_data(D1=dict(claimed, status='done'))),
        ]
        for raw in invalid:
            self.state.write_text(raw)
            self.call('claim', '--owner', 'a', valid=False)
            self.assertEqual(self.state.read_text(), raw)

    def test_existing_conflicts_fail(self):
        self.data['tasks'][1]['owns'] = ['applecider/']
        self.write_backlog()
        self.state.write_text(json.dumps(self.state_data(
            D1={'status': 'claimed', 'owner': 'a'},
            D2={'status': 'claimed', 'owner': 'b'})))
        self.call('validate', valid=False)

    def test_completion_requires_owner_and_evidence(self):
        self.call('claim', '--owner', 'a')
        before = self.state.read_bytes()
        for owner, revision, check in [('b', 'a' * 40, 'passed'), ('a', 'bad', 'passed'), ('a', 'a' * 40, '')]:
            self.call('complete', '--owner', owner, '--task', 'D1', '--revision', revision,
                      '--check', check, '--artifact', 'review:local', valid=False)
            self.assertEqual(self.state.read_bytes(), before)

    def test_invalid_scope_spellings_preserve_state(self):
        self.call('claim', '--owner', 'a')
        before = self.state.read_bytes()
        original = copy.deepcopy(self.data)
        invalid = [
            'applecider//dev/next-task', 'applecider/dev//',
            '/applecider/dev', '//applecider/dev', '', '/',
            'applecider/./dev', 'applecider/../dev',
            'applecider/dev/..', 'applecider/dev/.',
            'applecider/dev\\next-task', 'applecider/dev/*',
            'applecider/dev/?', 'applecider/dev/[x]',
            ' applecider/dev', 'applecider/dev ',
            'applecider/dev/\nnext-task', 'applecider/dev/\x00next-task',
            'C:/applecider/dev',
        ]
        for scope in invalid:
            with self.subTest(scope=scope):
                self.data = copy.deepcopy(original)
                self.data['tasks'][1]['owns'] = [scope]
                self.write_backlog()
                for existing in [True, False]:
                    self.state = self.folder / ('state.json' if existing else 'fresh.json')
                    self.assertIn('ownership', self.call('claim', '--owner', 'b', valid=False))
                    if existing:
                        self.assertEqual(self.state.read_bytes(), before)
                    else:
                        self.assertFalse(self.state.exists())

    def test_duplicate_scope_aliases_rejected(self):
        for owns in [
            ['applecider/dev/next-task', 'applecider/dev/next-task'],
            ['applecider/dev/next-task', 'applecider/dev/next-task/'],
            ['applecider/dev/', 'applecider/dev'],
        ]:
            with self.subTest(owns=owns):
                self.data['tasks'][0]['owns'] = owns
                self.write_backlog()
                self.assertIn('duplicate ownership', self.call('validate', valid=False))
                self.assertFalse(self.state.exists())

    def test_file_directory_aliases_conflict(self):
        for scope in ['applecider/dev/next-task', 'applecider/dev/next-task/',
                      'applecider/dev/', 'applecider/']:
            with self.subTest(scope=scope):
                self.state.unlink(missing_ok=True)
                self.data['tasks'][1]['owns'] = [scope]
                self.write_backlog()
                self.call('claim', '--owner', 'a')
                self.assertEqual(self.call('claim', '--owner', 'b')['task']['id'], 'D3')
                state = json.loads(self.state.read_text())
                state['tasks']['D2'] = dict(status='claimed', owner='c')
                self.state.write_text(json.dumps(state))
                before = self.state.read_bytes()
                self.assertIn('conflicting active ownership', self.call('validate', valid=False))
                self.assertEqual(self.state.read_bytes(), before)

    def test_sibling_prefix_does_not_conflict(self):
        self.data['tasks'][1]['owns'] = ['applecider/dev/next-task-extra']
        self.write_backlog()
        self.call('claim', '--owner', 'a')
        self.assertEqual(self.call('claim', '--owner', 'b')['task']['id'], 'D2')

    def test_changed_recorded_definition_blocks_restart(self):
        original = copy.deepcopy(self.data)
        for done in [False, True]:
            for field, value in [
                ('title', 'Unrelated work'), ('owns', ['unrelated/']),
                ('closure', ['Different acceptance']), ('depends_on', ['D2']),
            ]:
                with self.subTest(done=done, field=field):
                    self.state.unlink(missing_ok=True)
                    self.data = copy.deepcopy(original)
                    self.write_backlog()
                    self.call('claim', '--owner', 'a')
                    if done:
                        self.finish('a', 'D1')
                    before = self.state.read_bytes()
                    self.data['tasks'][0][field] = value
                    self.write_backlog()
                    for command in [('validate',), ('next',), ('claim', '--owner', 'a'),
                                    ('complete', '--owner', 'a', '--task', 'D1',
                                     '--revision', 'a' * 40, '--check', 'ok', '--artifact', 'review')]:
                        self.assertIn('backlog changed', self.call(*command, valid=False))
                        self.assertEqual(self.state.read_bytes(), before)
                    self.data = copy.deepcopy(original)
                    self.write_backlog()
                    self.call('validate')
                    if not done:
                        self.assertTrue(self.call('claim', '--owner', 'a')['resumed'])

    def test_unclaimed_backlog_changes_block_both_directions(self):
        original = copy.deepcopy(self.data)
        changes = [
            lambda d: d['tasks'][1].update(depends_on=['D1']),
            lambda d: d['tasks'][1].update(title='Updated pending work'),
            lambda d: d['tasks'][1].update(owns=['applecider/docs/']),
            lambda d: d['tasks'][1].update(closure=['Different acceptance']),
            lambda d: d['tasks'][1]['closure'].reverse(),
            lambda d: d['tasks'].reverse(),
            lambda d: d['tasks'].pop(),
            lambda d: d['tasks'].append(dict(id='J', title='New task', depends_on=[],
                                           owns=['new/'], closure=['Review'])),
        ]
        for index, change in enumerate(changes):
            revised = copy.deepcopy(original)
            change(revised)
            for initial, other in [(original, revised), (revised, original)]:
                with self.subTest(change=index, revised_first=initial is revised):
                    self.state.unlink(missing_ok=True)
                    self.data = copy.deepcopy(initial)
                    self.write_backlog()
                    self.call('claim', '--owner', 'a')
                    claimed = next(iter(json.loads(self.state.read_text())['tasks']))
                    before = self.state.read_bytes()
                    self.data = copy.deepcopy(other)
                    self.write_backlog()
                    for command in [('validate',), ('next',),
                                    ('claim', '--owner', 'a'), ('claim', '--owner', 'b'),
                                    ('complete', '--owner', 'a', '--task', claimed,
                                     '--revision', 'a' * 40, '--check', 'ok', '--artifact', 'review')]:
                        self.assertIn('backlog changed', self.call(*command, valid=False))
                        self.assertEqual(self.state.read_bytes(), before)
                    self.data = copy.deepcopy(initial)
                    self.write_backlog()
                    self.assertTrue(self.call('claim', '--owner', 'a')['resumed'])

    def test_equivalent_json_formatting_preserves_binding(self):
        self.call('claim', '--owner', 'a')
        before = self.state.read_bytes()
        self.backlog.write_text(json.dumps(self.data, indent=4, sort_keys=True) + '\n')
        self.call('validate')
        self.assertEqual(self.call('next')['task']['id'], 'D2')
        self.assertTrue(self.call('claim', '--owner', 'a')['resumed'])
        self.assertEqual(self.state.read_bytes(), before)
        self.assertEqual(self.call('claim', '--owner', 'b')['task']['id'], 'D2')
        self.finish('a', 'D1')

    def test_legacy_state_requires_reconciliation(self):
        for version in [1, 2]:
            for status in [None, 'claimed', 'done']:
                records = {}
                if status:
                    record = dict(status=status, owner='a')
                    if version == 2:
                        record['definition'] = self.data['tasks'][0]
                    if status == 'done':
                        record.update(revision='a' * 40, checks=['ok'], artifacts=['review'])
                    records['D1'] = record
                raw = json.dumps(dict(version=version, tasks=records))
                self.state.write_text(raw)
                for command in [('validate',), ('next',), ('claim', '--owner', 'a'),
                                ('complete', '--owner', 'a', '--task', 'D1',
                                 '--revision', 'a' * 40, '--check', 'ok', '--artifact', 'review')]:
                    self.assertIn('ROADMAP.md', self.call(*command, valid=False))
                    self.assertEqual(self.state.read_text(), raw)

    def test_state_inside_checkout_rejected(self):
        self.state = ROOT / 'selector-state-must-not-exist.json'
        self.call('validate', valid=False)
        self.assertFalse(self.state.exists())


if __name__ == '__main__':
    unittest.main(verbosity=2)
