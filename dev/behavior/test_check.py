"""Offline runner controls. Fixtures never replace production observations."""
import io
import importlib.machinery
import importlib.util
import json
from contextlib import contextmanager
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

loader = importlib.machinery.SourceFileLoader('behavior_check', str(Path(__file__).with_name('check')))
spec = importlib.util.spec_from_loader(loader.name, loader)
check = importlib.util.module_from_spec(spec)
loader.exec_module(check)


class RunnerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.base = self.root / 'dev/behavior'
        (self.base / 'reference').mkdir(parents=True)
        (self.root / 'tests').mkdir()
        self.row = dict(id='shared-case', package='core', behavior='Concrete result.',
                        source='packages/core/src/test.ts', phase='E', kind='parity', ts={'value': 1}, rust={'value': 1})
        self.native = dict(id='native-case', phase='E', behavior='Native result.', kind='native', suite='timeline', test='exact_name')
        (self.root / 'tests/timeline.rs').write_text('')
        self.write_reference([self.row])
        self.write_requirements([self.native])
        summary = 'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0s'
        self.outputs = {'ts': '{"shared-case":{"value":1}}',
                        'rust': 'E5_OBSERVED={"shared-case":{"value":1}}\n' + summary,
                        'native-case': 'test exact_name ... ok\n' + summary}

    def write_reference(self, rows):
        path = self.base / 'reference/cases.json'
        path.write_text(json.dumps(rows))
        (self.base / 'reference.sha256').write_text(check.digest(path))

    def write_requirements(self, rows):
        path = self.base / 'requirements.json'
        path.write_text(json.dumps(rows))
        (self.base / 'requirements.sha256').write_text(check.digest(path))

    def args(self, **kw):
        return type('Args', (), dict(case=None, list=False, gaps=False, **kw))()

    @contextmanager
    def tools(self, outputs):
        calls = []

        def run(executor, label, command, extra=None):
            calls.append(label)
            executor.commands.append({'command': command, 'log': '/tmp/fixture.log'})
            return outputs[label]

        with patch.object(check.subprocess, 'check_output', return_value='a' * 40), patch.object(check.Executor, 'run', run):
            yield calls

    def run_report(self, args, outputs):
        with self.tools(outputs):
            return check.report(self.root, args)

    def cli(self, *args, calls=(), code=0):
        stdout = io.StringIO()
        with patch.object(check, 'ROOT', self.root), patch.object(sys, 'argv', ['check', *args]), \
             self.tools(self.outputs) as attempted, patch('sys.stdout', stdout):
            self.assertEqual(check.main(), code)
        self.assertEqual(attempted, list(calls))
        return json.loads(stdout.getvalue()) if '--json' in args else stdout.getvalue()

    def test_case_selection(self):
        for mode in ((), ('--list',), ('--gaps',)):
            for value in ('', '  ', 'missing', ' native-case'):
                with self.subTest(mode=mode, value=value):
                    result = self.cli(*mode, '--case', value, '--json', code=1)
                    self.assertFalse(result['ok'])
                    self.assertTrue(result['error'])
                    self.assertEqual(result['cases'], [])
            for focus, ids, calls in [
                ((), ['shared-case', 'native-case'], ['ts', 'rust', 'native-case']),
                (('--case', 'shared-case'), ['shared-case'], ['ts', 'rust']),
                (('--case', 'native-case'), ['native-case'], ['native-case']),
            ]:
                with self.subTest(mode=mode, focus=focus):
                    result = self.cli(*mode, *focus, '--json', calls=[] if mode else calls)
                    self.assertTrue(result['ok'])
                    self.assertEqual([r['id'] for r in result['cases']], [] if '--gaps' in mode else ids)
                    self.assertIs(result['reference_loaded'], 'shared-case' in ids)
                    self.assertEqual(len(result['packages']), 13)
                    self.assertEqual(len(result['commands']), 0 if mode else len(calls))

    def test_native_scope(self):
        (self.base / 'reference/cases.json').unlink()
        native = self.cli('--list', '--case', 'native-case')
        self.assertIn('native timeline exact_name --exact', native)
        self.assertNotIn('--ignored', native)
        self.assertNotIn('core', native)
        self.assertIn('outside the gaps filter', self.cli('--gaps', '--case', 'native-case'))

        (self.root / 'tests/profile_cli.rs').touch()
        self.write_requirements([dict(self.native, suite='profile_cli')])
        self.outputs['profile-build'] = json.dumps({'target': {'name': 'profile'}, 'executable': sys.executable})
        profile = self.cli('--list', '--case', 'native-case')
        self.assertIn('profile_cli exact_name --exact', profile)
        self.assertIn('builds the profile example', profile)
        self.assertIn('--ignored', profile)
        result = self.cli('--case', 'native-case', '--json', calls=['profile-build', 'native-case'])
        self.assertEqual(result['commands'][1]['command'][-2:], ['--exact', '--ignored'])

    def test_reference_scope(self):
        gap = dict(self.row, id='open', kind='gap')
        del gap['rust']
        self.outputs['ts'] = '{"shared-case":{"value":1},"open":{"value":1}}'
        original = self.outputs['rust']
        for kind, rust in (('parity', 1), ('deviation', 2)):
            self.write_reference([dict(self.row, kind=kind, rust={'value': rust}), gap])
            self.outputs['rust'] = original.replace('"value":1', f'"value":{rust}')
            paired = self.cli('--case', 'shared-case', calls=['ts', 'rust'])
            self.assertIn(f'[{kind}]: passed', paired)
            self.assertIn('all TS cases and all paired Rust cases', paired)
            self.assertIn('core 1/2', paired)
        listing = self.cli('--gaps', '--case', 'open')
        self.assertIn('No tests run', listing)
        self.assertIn('core 0/2', listing)
        focused = self.cli('--case', 'open', calls=['ts'])
        self.assertIn('all TS cases only', focused)
        self.assertIn('Exit 0 still means no Rust evidence', focused)
        self.assertNotIn('paired Rust cases', focused)

    def test_strict_json(self):
        for value in ('{"x":1,"x":2}', 'NaN', 'Infinity', '{}\n{}', ''):
            with self.subTest(value=value), self.assertRaises(ValueError):
                check.decode(value)

    def test_type_mismatches_fail(self):
        for expected, actual in ((True, 1), (1, 1.0), ([], {}), (None, False), ([1], ['1'])):
            row = dict(self.row, ts=expected, rust=expected)
            self.assertEqual(check.compare(row, actual, expected)['status'], 'failed')

    def test_diff_names_expected_and_observed(self):
        result = check.compare(self.row, {'value': 2}, {'value': 1})
        self.assertEqual(result['status'], 'failed')
        self.assertIn('--- intended', result['diff'])
        self.assertIn('+++ observed', result['diff'])

    def test_gap_promotion_needs_rust_evidence(self):
        gap = dict(self.row, kind='gap')
        del gap['rust']
        result = check.compare(gap, gap['ts'], None)
        self.assertEqual(result['status'], 'rust-gap')
        self.assertNotIn('rust', result['actual'])
        self.write_reference([gap])
        # Preserve a positive paired control; a catalogue of only gaps is invalid.
        self.write_reference([gap, dict(self.row, id='paired-control')])
        check.reference_cases(self.root)
        promoted = dict(gap, kind='parity', rust=gap['ts'])
        self.write_reference([promoted])
        check.reference_cases(self.root)
        self.assertEqual(check.compare(promoted, promoted['ts'], None)['status'], 'failed')
        self.assertEqual(check.compare(promoted, promoted['ts'], promoted['rust'])['status'], 'passed')

    def test_deviation_preserves_both_expectations(self):
        row = dict(self.row, kind='deviation', rust={'value': 2})
        self.write_reference([row])
        check.reference_cases(self.root)
        result = check.compare(row, row['ts'], row['rust'])
        self.assertEqual(result['status'], 'passed')
        self.assertEqual(result['observation'], 'observed-divergence')
        self.assertEqual(check.compare(row, row['ts'], row['ts'])['status'], 'failed')

    def test_spec_removal_fails_without_reseal(self):
        for name, load in [('reference/cases.json', check.reference_cases), ('requirements.json', check.requirements)]:
            path = self.base / name
            original = path.read_text()
            path.write_text('[]')
            with self.assertRaisesRegex(check.Invalid, 'changed'):
                load(self.root)
            path.write_text(original)

    def test_schema_rejects_empty_duplicate_unknown_and_kind_drift(self):
        invalid = [[], [self.row, self.row], [dict(self.row, kind='other')],
                   [dict(self.row, extra=True)], [dict(self.row, package='other')],
                   [dict(self.row, id='Bad_ID')], [dict(self.row, phase='Z')],
                   [dict(self.row, source='packages/core/src/../secret')],
                   [dict(self.row, rust=False)], [dict(self.row, kind='gap')]]
        for rows in invalid:
            with self.subTest(rows=rows):
                self.write_reference(rows)
                with self.assertRaises(check.Invalid):
                    check.reference_cases(self.root)

    def test_missing_extra_empty_results_fail(self):
        for observed in ({}, {'x': 1}, {'shared-case': 1, 'extra': 2}, []):
            with self.subTest(observed=observed), self.assertRaises(check.Invalid):
                check.check_keys(observed, ['shared-case'], 'TS')

    def test_rust_strict_marker_and_summary(self):
        marker = 'E5_OBSERVED={"shared-case":{"value":1}}\n'
        summary = 'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0s\n'
        self.assertEqual(check.rust_observed('cargo prefix\n' + marker + summary + 'suffix', ['shared-case']), {'shared-case': {'value': 1}})
        for output in (summary, marker + marker + summary, marker, 'unexpected ' + marker + summary,
                       'test public_observations_match_checked_expectations ... ' + marker + marker + summary,
                       marker + summary.replace('1 passed', '0 passed'),
                       marker + summary.replace('0 ignored', '1 ignored'), marker + summary * 2,
                       marker.replace('"value":1', '"value":1,"value":2') + summary):
            with self.subTest(output=output), self.assertRaises(ValueError):
                check.rust_observed(output, ['shared-case'])

    def test_exact_native_evidence(self):
        good = 'test exact_name ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 3 filtered out; finished in 0s\n'
        check.exact_evidence(good, 'exact_name')
        for output in (good.replace('exact_name', 'other'), good.replace('1 passed', '0 passed'),
                       good.replace('0 ignored', '1 ignored'), good.replace('... ok', '... ignored'),
                       good + 'test extra ... ok\n', good + good):
            with self.subTest(output=output), self.assertRaises(check.Invalid):
                check.exact_evidence(output, 'exact_name')

    def test_listing_runs_no_toolchains(self):
        args = self.args()
        args.list = True
        with patch.object(check.subprocess, 'check_output', return_value='abc'), patch.object(check.Executor, 'run', side_effect=AssertionError('must not run')):
            result = check.report(self.root, args)
        self.assertEqual(result['counts'], {'not-run': 2})
        self.assertEqual(len(result['packages']), 13)
        self.assertFalse(result['packages']['core']['exercised'])

    def test_catalogue_gap_rows_have_no_exercised_coverage(self):
        gap = dict(self.row, id='open', kind='gap')
        del gap['rust']
        self.write_reference([self.row, gap])
        for mode in ('list', 'gaps'):
            with self.subTest(mode=mode):
                args = self.args()
                setattr(args, mode, True)
                result = self.run_report(args, {})
                self.assertTrue(result['ok'])
                self.assertFalse(result['commands'])
                self.assertEqual(result['packages']['core']['exercised'], [])
                self.assertEqual(result['packages']['core']['named'], ['shared-case', 'open'])
                self.assertEqual(next(r for r in result['cases'] if r['id'] == 'open')['status'], 'rust-gap')

    def test_focused_unexecutable_case_retains_guidance_but_exits_nonzero(self):
        for kind in ('pending', 'external', 'out-of-scope'):
            with self.subTest(kind=kind):
                row = dict(id='unimplemented', phase='G', behavior='Required caller behavior.',
                           kind=kind, next='Add executable caller regression.')
                self.write_requirements([row])
                listing = self.cli('--gaps', '--case', row['id'])
                self.assertIn('no executable test', listing)
                self.assertIn(row['next'], listing)
                result = self.cli('--case', row['id'], '--json', code=1)
                self.assertFalse(result['ok'])
                self.assertIn('no executable evidence', result['error'])
                self.assertEqual(result['cases'][0]['status'], kind)
                self.assertEqual(result['cases'][0]['next'], row['next'])
                self.assertEqual(result['cases'][0]['observation'], 'no-evidence')
                self.assertFalse(result['commands'])

    def test_rust_single_thread_inline_prefix(self):
        output = ('running 1 test\ntest public_observations_match_checked_expectations ... '
                  'E5_OBSERVED={"shared-case":{"value":1}}\nok\n\n'
                  'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\n')
        self.assertEqual(check.rust_observed(output, ['shared-case']), {'shared-case': {'value': 1}})

    def test_native_focus_requires_no_reference(self):
        (self.base / 'reference/cases.json').unlink()
        args = self.args()
        args.case = 'native-case'
        output = 'test exact_name ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0s\n'
        result = self.run_report(args, {'native-case': output})
        self.assertTrue(result['ok'])
        self.assertEqual(result['counts'], {'passed': 1})
        self.assertEqual(result['commands'][0]['command'][-1], '--exact')

    def test_full_report_joins_native_and_reference(self):
        outputs = self.outputs
        self.assertEqual(self.run_report(self.args(), outputs)['counts'], {'passed': 2})
        outputs['ts'] = '{"shared-case":{"value":999}}'
        red = self.run_report(self.args(), outputs)
        self.assertFalse(red['ok'])
        self.assertEqual(red['counts'], {'failed': 1, 'passed': 1})
        outputs['ts'] = '{}'
        failed = self.run_report(self.args(), outputs)
        self.assertFalse(failed['ok'])
        self.assertEqual(len(failed['commands']), 1)
        self.assertEqual(failed['cases'], [])

    def test_gap_focus_only_runs_ts_and_never_counts_rust_pass(self):
        gap = dict(self.row, id='ts-only', kind='gap')
        del gap['rust']
        self.write_reference([self.row, gap])
        args = self.args()
        args.case = 'ts-only'
        result = self.run_report(args, {'ts': '{"shared-case":{"value":1},"ts-only":{"value":1}}'})
        self.assertTrue(result['ok'])
        self.assertEqual(result['counts'], {'rust-gap': 1})
        self.assertEqual(len(result['commands']), 1)
        self.assertNotIn('rust', result['cases'][0]['actual'])

    def test_pending_requirements_never_count_as_pass(self):
        row = dict(id='durable-write', phase='G', behavior='Durable authorization.',
                   kind='pending', next='Add crash and permission regression.')
        self.write_requirements([row])
        args = self.args()
        args.case = 'durable-write'
        result = self.run_report(args, {})
        self.assertFalse(result['ok'])
        self.assertIn('no executable evidence', result['error'])
        self.assertEqual(result['counts'], {'pending': 1})
        self.assertEqual(result['cases'][0]['observation'], 'no-evidence')
        self.assertFalse(result['commands'])

    def test_full_run_keeps_gaps_pending_and_exclusions_without_false_failure(self):
        gap = dict(self.row, id='ts-only', kind='gap')
        del gap['rust']
        self.write_reference([self.row, gap])
        pending = dict(id='durable-write', phase='G', behavior='Durable authorization.',
                       kind='pending', next='Add crash regression.')
        excluded = dict(pending, id='rendering-hooks', kind='out-of-scope')
        external = dict(pending, id='client-replay', kind='external', next='Run client checks.')
        self.write_requirements([self.native, pending, external, excluded])
        result = self.run_report(self.args(), {
            'ts': '{"shared-case":{"value":1},"ts-only":{"value":1}}',
            'rust': 'test public_observations_match_checked_expectations ... '
                    'E5_OBSERVED={"shared-case":{"value":1}}\nok\n'
                    'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0s',
            'native-case': 'test exact_name ... ok\n'
                           'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0s'})
        self.assertTrue(result['ok'])
        self.assertEqual(result['counts'], {'passed': 2, 'rust-gap': 1, 'pending': 1,
                                             'external': 1, 'out-of-scope': 1})
        self.assertEqual(result['next_gaps'], ['ts-only', 'durable-write'])
        self.assertEqual(len(result['commands']), 3)
        self.assertEqual(result['packages']['core']['exercised'], ['shared-case', 'ts-only'])
        self.assertNotIn('rust', next(r for r in result['cases'] if r['id'] == 'ts-only')['actual'])

    def test_invalid_native_types_fail_with_actionable_error(self):
        for field in ('suite', 'test'):
            self.write_requirements([dict(self.native, **{field: 7})])
            with self.assertRaisesRegex(check.Invalid, 'invalid'):
                check.requirements(self.root)

    def test_runner_nonzero_is_failure_even_with_valid_output(self):
        executor = check.Executor(self.root)
        with self.assertRaisesRegex(check.Invalid, 'exit 3'):
            executor.run('control', [sys.executable, '-c', 'print("{}"); raise SystemExit(3)'])

    def test_unknown_case_fails(self):
        args = self.args()
        args.case = 'missing'
        with self.assertRaisesRegex(check.Invalid, 'unknown case'):
            check.report(self.root, args)


if __name__ == '__main__':
    unittest.main()
