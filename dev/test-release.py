"""Release acceptance: fail invalid candidates before Cargo or any write."""
import importlib.util
import sys
import hashlib
import tarfile
import json
import os
import shutil
import subprocess
import textwrap
from pathlib import Path
import tempfile
import tomllib
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('release', Path(__file__).resolve().with_name('release.py'))
release = importlib.util.module_from_spec(spec)
spec.loader.exec_module(release)
PACKAGE = tomllib.loads((Path(spec.origin).parent.parent / 'Cargo.toml').read_text())['package']['name']


class ReleaseTests(unittest.TestCase):
    def notes(self, version, text=None, manifest_version=None):
        return release.release_notes(
            {'package': {'version': manifest_version or version}},
            text if text is not None else f'## [Unreleased]\n\n## [{version}]\nShipped read workflow; writes unsupported.\n', version)

    def test_normal_and_prerelease_notes(self):
        for version in ['0.1.0', '0.9.0-alpha.1', '1.0.0-rc.0', '1.0.0', '2.0.0-beta.2']:
            self.assertEqual(self.notes(version), 'Shipped read workflow; writes unsupported.\n')

    def test_reject_invalid_versions(self):
        for version in ['v0.1.0', '01.0.0', '0.1', '0.1.0-alpha.01', '0.1.0+build', '../tag', '0.1.0\n']:
            with self.subTest(version=version), self.assertRaises(ValueError):
                self.notes(version)

    def test_version_mismatch(self):
        with self.assertRaisesRegex(ValueError, 'Cargo.toml'):
            self.notes('0.2.0', manifest_version='0.1.0')

    def test_missing_duplicate_or_empty_notes(self):
        for text in ['## [Unreleased]\nNext work\n', '## [0.1.0]\n', '## [0.1.0]\nTODO\n',
                     '## [0.1.0]\nOne\n## [0.1.0]\nTwo\n']:
            with self.subTest(text=text), self.assertRaises(ValueError):
                self.notes('0.1.0', text)

    def test_notes_exclude_previous_release(self):
        self.assertEqual(self.notes('0.2.0', '## [0.2.0]\nNew\n\n## [0.1.0]\nOld\n'), 'New\n')

    def test_dirty_checkout_rejected_before_artifacts(self):
        manifest = '[package]\nname="applecider"\nversion="0.1.0"\n'
        with tempfile.TemporaryDirectory() as scratch:
            output = Path(scratch) / 'output'
            def content(path, *args, **kwargs):
                return manifest if path.name == 'Cargo.toml' else '## [0.1.0]\nRead support\n'
            with patch.object(Path, 'read_text', content), patch.object(release, 'run', return_value=' M src/lib.rs') as run:
                with self.assertRaisesRegex(ValueError, 'clean checkout'):
                    release.prepare('0.1.0', output)
                run.assert_called_once_with('git', 'status', '--porcelain')
            self.assertFalse(output.exists())


class PublishTests(unittest.TestCase):
    def validate(self, conclusion='success', workflow='.github/workflows/release.yml', tag_sha='a' * 40, tag_type='tag'):
        workflow_file = Path(__file__).resolve().parent.parent / '.github/workflows/publish.yml'
        source = workflow_file.read_text().split("<<'PYVERIFY'\n", 1)[1].split('          PYVERIFY', 1)[0]
        source = textwrap.dedent(source)
        run = dict(conclusion=conclusion, path=workflow, event='workflow_dispatch', head_sha='a' * 40)
        with patch.dict(os.environ, {'RELEASE_VERSION': '0.1.0', 'CANDIDATE_RUN': '42', 'GITHUB_REPOSITORY': 'owner/repo'}), \
             patch.object(subprocess, 'check_output', side_effect=[json.dumps(run), tag_type, tag_sha]), \
             patch.object(subprocess, 'run') as checkout:
            exec(compile(source, str(workflow_file), 'exec'), {})
            checkout.assert_called_once_with(['git', 'checkout', '--detach', 'a' * 40], check=True)

    def test_matching_successful_candidate(self):
        self.validate()

    def test_failed_or_wrong_workflow_rejected(self):
        for kwargs in [dict(conclusion='failure'), dict(workflow='.github/workflows/checks.yml')]:
            with self.subTest(kwargs=kwargs), self.assertRaisesRegex(SystemExit, 'successful Release candidate'):
                self.validate(**kwargs)

    def test_moved_or_lightweight_tag_rejected(self):
        for kwargs in [dict(tag_sha='b' * 40), dict(tag_type='commit')]:
            with self.subTest(kwargs=kwargs), self.assertRaisesRegex(SystemExit, 'Annotated tag'):
                self.validate(**kwargs)


class PreparationTests(unittest.TestCase):
    """Exercise preparation with real files/archives; stub compiler/network boundaries."""
    def setUp(self):
        self.scratch = tempfile.TemporaryDirectory()
        self.addCleanup(self.scratch.cleanup)
        self.root = Path(self.scratch.name)
        self.previous = Path.cwd()
        os.chdir(self.root)
        self.addCleanup(os.chdir, self.previous)
        self.package = PACKAGE
        self.host = 'x86_64-unknown-linux-gnu'
        self.commands = []
        (self.root / 'Cargo.toml').write_text(
            f'[package]\nname="{self.package}"\nversion="0.1.0"\n'
            '[dependencies]\napplecider={rev="' + 'a' * 40 + '"}\n')
        (self.root / 'CHANGELOG.md').write_text('## [0.1.0]\nRead workflow; writes unsupported.\n')
        if self.package == 'applecider':
            (self.root / 'Cargo.toml').write_text('[package]\nname="applecider"\nversion="0.1.0"\n')
        (self.root / 'Cargo.lock').write_text('locked fixture\n')
        self.runner = patch.object(release, 'run', side_effect=self.command)
        self.runner.start()
        self.addCleanup(self.runner.stop)

    def command(self, *args, **kwargs):
        self.commands.append(args)
        if args[:2] == ('git', 'status'):
            return ''
        if args[:2] == ('git', 'rev-parse'):
            return 'b' * 40
        if args == ('rustc', '-Vv'):
            return f'rustc fixture\nhost: {self.host}\n'
        if args[:2] == ('cargo', 'metadata'):
            manifest = Path(args[args.index('--manifest-path') + 1])
            dep = tomllib.loads(manifest.read_text())['dependencies']['applecider']
            return json.dumps({'packages': [{'name': 'applecider', 'source': None,
                'manifest_path': str(Path(dep['path']) / 'Cargo.toml')}]})
        if args[:2] == ('cargo', 'package'):
            target = Path(args[args.index('--target-dir') + 1])
            fixture = target / 'fixture'
            (fixture / 'src').mkdir(parents=True)
            (fixture / 'Cargo.toml').write_bytes((self.root / 'Cargo.toml').read_bytes())
            (fixture / 'src/lib.rs').write_text('pub struct Fixture;\n')
            archive = target / 'package' / 'applecider-0.1.0.crate'
            archive.parent.mkdir()
            (fixture / 'dev/behavior/reference').mkdir(parents=True)
            shutil.copy(Path(spec.origin).parent / 'behavior/reference/events.json', fixture / 'dev/behavior/reference/events.json')
            shutil.copytree(Path(spec.origin).parent.parent / 'docs/feed', fixture / 'docs/feed')
            (fixture / 'tests/profile_trace/sdk').mkdir(parents=True)
            (fixture / 'tests/profile_trace/sdk/history.json').write_text('[]')
            (fixture / 'rust-toolchain.toml').write_text('[toolchain]\nchannel="1.100.1"\n')
            with tarfile.open(archive, 'w:gz') as stream:
                stream.add(fixture, arcname='applecider-0.1.0')
            return ''
        if args[:2] in [('cargo', 'test'), ('cargo', 'check'), ('cargo', 'run'), ('cargo', 'doc')]:
            manifest = Path(args[args.index('--manifest-path') + 1])
            self.assertTrue(manifest.is_file())
            if args[1] == 'doc':
                self.assertEqual(kwargs['env']['RUSTDOCFLAGS'], '-D warnings')
                self.assertNotIn('CARGO_ENCODED_RUSTDOCFLAGS', kwargs['env'])
            if args[1] == 'run':
                consumer = tomllib.loads(manifest.read_text())
                dependency = consumer['dependencies']['applecider']
                self.assertEqual(dependency['features'], ['nip19'])
                self.assertTrue(Path(dependency['path']).is_relative_to(manifest.parent.parent / 'unpacked'))
                source = (manifest.parent / 'src/main.rs').read_text()
                self.assertIn('pointer::{decode, Target}', source)
                self.assertIn('pointer.target.matches(&candidate)', source)
                self.assertIn('assert!(decode(', source)
            return 'packaged nip19 consumer passed\n' if args[1] == 'run' else 'test result: ok. 0 passed\ntest result: ok. 1 passed\n'
        if args[0] == sys.executable:
            self.assertEqual(args[1:], ('-B', 'check.py'))
            self.assertTrue((kwargs['cwd'] / 'check.py').is_file())
            self.assertEqual((kwargs['cwd'] / 'examples/events.json').read_bytes(),
                             (Path(spec.origin).parent / 'behavior/reference/events.json').read_bytes())
            return 'Finite, live, profile, interruption and cache refusal checks passed\n'
        if args[:2] == ('cargo', 'build'):
            if '--bins' in args:
                self.assertIn('--locked', args)
                return ''
            target = Path(args[args.index('--target-dir') + 1])
            # Model Cargo's actual output layout, both before and after explicit --target.
            if '--target' in args:
                target /= args[args.index('--target') + 1]
            binary = target / 'release' / self.package
            binary.parent.mkdir(parents=True)
            binary.write_bytes(b'fixture binary\n')
            binary.chmod(0o755)
            return ''
        if args[:2] == ('git', 'archive'):
            with tarfile.open(args[args.index('-o') + 1], 'w:gz') as stream:
                stream.add(self.root / 'Cargo.toml', arcname=self.package + '-0.1.0/Cargo.toml')
            return ''
        raise AssertionError(args)

    def test_successful_preparation_artifacts_and_checksums(self):
        output = self.root / 'out'
        release.prepare('0.1.0', output)
        identity = json.loads((output / 'release.json').read_text())
        self.assertEqual(identity['commit'], 'b' * 40)
        self.assertEqual(identity['version'], '0.1.0')
        self.assertEqual(identity['sdk_commit'], ('b' if self.package == 'applecider' else 'a') * 40)
        self.assertEqual(identity['lock_sha256'], hashlib.sha256((self.root / 'Cargo.lock').read_bytes()).hexdigest())
        self.assertEqual((output / 'notes.md').read_text(), 'Read workflow; writes unsupported.\n')
        sums = dict(line.split('  ', 1)[::-1] for line in (output / 'SHA256SUMS').read_text().splitlines())
        self.assertEqual(set(sums), {p.name for p in output.iterdir()} - {'SHA256SUMS'})
        for name, digest in sums.items():
            self.assertEqual(hashlib.sha256((output / name).read_bytes()).hexdigest(), digest)
        if self.package == 'applecider':
            with tarfile.open(output / 'applecider-0.1.0.crate') as stream:
                self.assertIn('applecider-0.1.0/src/lib.rs', stream.getnames())
            self.assertEqual(sum(c[:2] == ('cargo', 'test') for c in self.commands), 4)
            self.assertTrue(any(c[:2] == ('cargo', 'check') for c in self.commands))
            docs = [c for c in self.commands if c[:2] == ('cargo', 'doc')]
            self.assertEqual(len(docs), 2)
            for feature in [False, True]:
                tests = [c for c in self.commands if c[:2] == ('cargo', 'test') and ('--features' in c) == feature]
                self.assertEqual(len(tests), 2)
                self.assertTrue(any('--all-targets' in c for c in tests))
                self.assertTrue(any('--doc' in c for c in tests))

            enabled = [c for c in self.commands if c[:2] == ('cargo', 'run')]
            self.assertEqual(len(enabled), 1)
            self.assertNotIn('--offline', enabled[0])
            self.assertIn('nip19-consumer/Cargo.toml', enabled[0][enabled[0].index('--manifest-path') + 1])
            def fail_optional(*args, **kwargs):
                if args[:2] == ('cargo', 'run'):
                    raise subprocess.CalledProcessError(1, args, 'optional consumer failed')
                return self.command(*args, **kwargs)
            with patch.object(release, 'run', side_effect=fail_optional):
                with self.assertRaises(subprocess.CalledProcessError):
                    release.prepare('0.1.0', self.root / 'failed-optional')
        else:
            with tarfile.open(output / f'{self.package}-0.1.0-{self.host}.tar.gz') as stream:
                self.assertEqual(stream.extractfile(self.package).read(), b'fixture binary\n')
                self.assertEqual(stream.getmember(self.package).mode & 0o111, 0o111)
            self.assertTrue((output / f'{self.package}-0.1.0-source.tar.gz').is_file())
            build = next(c for c in self.commands if c[:2] == ('cargo', 'build'))
            self.assertIn('--target', build)
            self.assertEqual(identity['target'], self.host)

    def test_each_test_invocation_requires_positive_passed_count(self):
        for selected in range(4):
            for stdout in ['', 'test result: ok. 0 passed; 0 failed; 1 ignored\n']:
                with self.subTest(selected=selected, stdout=stdout):
                    calls = 0
                    def empty(*args, **kwargs):
                        nonlocal calls
                        result = self.command(*args, **kwargs)
                        if args[:2] == ('cargo', 'test'):
                            calls += 1
                            if calls == selected + 1:
                                return stdout
                        return result
                    output = self.root / f'empty-{selected}-{len(stdout)}'
                    with patch.object(release, 'run', side_effect=empty):
                        with self.assertRaisesRegex(ValueError, 'No tests passed'):
                            release.prepare('0.1.0', output)
                    self.assertFalse((output / 'SHA256SUMS').exists())

    def test_consumer_requires_exact_success_marker(self):
        for command, marker in [
            (('cargo', 'run'), 'packaged nip19 consumer passed'),
            ((sys.executable, '-B'), 'Finite, live, profile, interruption and cache refusal checks passed'),
        ]:
            self.check_success_marker(command, marker)

    def check_success_marker(self, command, marker):
        for index, stdout in enumerate(['', marker + ' extra\n', 'prefix ' + marker + '\n']):
            def noop(*args, **kwargs):
                result = self.command(*args, **kwargs)
                return stdout if args[:2] == command else result
            output = self.root / f'noop-{command[1]}-{index}'
            with self.subTest(command=command, stdout=stdout), patch.object(release, 'run', side_effect=noop):
                with self.assertRaisesRegex(ValueError, 'success marker'):
                    release.prepare('0.1.0', output)
            self.assertFalse((output / 'SHA256SUMS').exists())

    def test_encoded_rustdoc_flags_keep_warnings_denied(self):
        for index, flags in enumerate(['', '-A\x1fwarnings']):
            with self.subTest(flags=flags), patch.dict(os.environ, {'CARGO_ENCODED_RUSTDOCFLAGS': flags}):
                release.prepare('0.1.0', self.root / f'encoded-{index}')

    def test_source_identity_refuses_alternate_sources(self):
        crate = self.root / 'unpacked/applecider-0.1.0'
        good = dict(name='applecider', source=None, manifest_path=str(crate / 'Cargo.toml'))
        for packages in [[], [good, good], [dict(good, source='git+file:///other')],
                         [dict(good, source='registry+https://example.invalid')],
                         [dict(good, manifest_path=str(self.root / 'other/Cargo.toml'))]]:
            with self.subTest(packages=packages), patch.object(release, 'run', return_value=json.dumps({'packages': packages})):
                with self.assertRaisesRegex(ValueError, 'extracted Applecider'):
                    release.verify_consumer_source(self.root, crate)
        with patch.object(release, 'run', return_value=json.dumps({'packages': [good]})):
            release.verify_consumer_source(self.root, crate)

    def test_each_qualification_failure_stops_candidate(self):
        for boundary in [('cargo', 'doc'), ('cargo', 'build'), (sys.executable, '-B')]:
            with self.subTest(boundary=boundary):
                output = self.root / ('failed-' + boundary[1].lstrip('-'))
                def fail(*args, **kwargs):
                    if args[:2] == boundary:
                        raise subprocess.CalledProcessError(1, args, 'qualification failed')
                    return self.command(*args, **kwargs)
                with patch.object(release, 'run', side_effect=fail):
                    with self.assertRaises(subprocess.CalledProcessError):
                        release.prepare('0.1.0', output)
                self.assertFalse((output / 'SHA256SUMS').exists())
                package = next(c for c in reversed(self.commands) if c[:2] == ('cargo', 'package'))
                self.assertFalse(Path(package[package.index('--target-dir') + 1]).parent.exists())


    def test_unsupported_client_host_rejected_before_artifacts_or_build(self):
        if self.package == 'applecider':
            self.skipTest('Library distributes source, without a binary target restriction')
        for self.host in ['aarch64-apple-darwin', 'aarch64-unknown-linux-gnu', 'x86_64-unknown-linux-musl']:
            with self.subTest(host=self.host):
                output = self.root / self.host
                with self.assertRaisesRegex(ValueError, 'x86_64-unknown-linux-gnu'):
                    release.prepare('0.1.0', output)
                self.assertFalse(output.exists())
        self.assertFalse(any(c[0] == 'cargo' for c in self.commands))

    def test_preflight_validates_without_compiler_or_output(self):
        manifest, notes = release.validate('0.1.0')
        self.assertEqual(manifest['package']['name'], self.package)
        self.assertTrue(notes.strip())
        self.assertEqual(self.commands, [('git', 'status', '--porcelain')])
        self.assertEqual({p.name for p in self.root.iterdir()}, {'Cargo.toml', 'Cargo.lock', 'CHANGELOG.md'})

    def test_validation_failure_runs_no_build_and_writes_nothing(self):
        (self.root / 'CHANGELOG.md').write_text('## [Unreleased]\n')
        with self.assertRaises(ValueError):
            release.prepare('0.1.0', self.root / 'out')
        self.assertFalse((self.root / 'out').exists())
        self.assertFalse(self.commands)


class CargoPreparationTests(unittest.TestCase):
    """Run the CLI against tiny committed crates, local Git SDK, and real Cargo."""
    @unittest.skipUnless(PACKAGE == 'applecider', "Feed demo belongs to Applecider")
    def test_local_feed_manifest_preserves_unicode_paths(self):
        import runpy
        source = Path(spec.origin).resolve().parent.parent
        stage = runpy.run_path(str(source / "docs/feed/stage.py"))["stage"]
        with tempfile.TemporaryDirectory() as directory:
            crate = Path(directory) / "🍎"
            crate.symlink_to(source, target_is_directory=True)
            consumer = Path(directory) / "consumer"
            stage(crate, consumer)
            manifest = tomllib.loads((consumer / "Cargo.toml").read_text(encoding="utf-8"))
            self.assertEqual(manifest["dependencies"]["applecider"], {"path": str(crate)})

    @unittest.skipUnless(PACKAGE == 'applecider', "Feed demo belongs to Applecider")
    def test_demo_leaves_packaged_docs_clean(self):
        guide = Path(spec.origin).resolve().parent.parent / 'docs/feed'
        with tempfile.TemporaryDirectory() as directory:
            feed = Path(directory) / 'docs/feed'
            feed.mkdir(parents=True)
            shutil.copy(guide / 'check.py', feed)
            # Stop before Cargo. Run with bytecode enabled even under python -B.
            (feed / 'stage.py').write_text('def stage(crate, consumer): raise SystemExit(42)\n')
            before = set(feed.rglob('*'))
            demo = subprocess.run([sys.executable, '-E', 'check.py', '--demo'], cwd=feed)
            self.assertEqual(demo.returncode, 42)
            self.assertEqual(set(feed.rglob('*')), before)

    def test_real_cargo_preparation_and_preflight(self):
        helper = Path(spec.origin).resolve()
        library = PACKAGE == 'applecider'
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sdk = root / 'sdk'
            sdk.mkdir()
            (sdk / 'src').mkdir()
            (sdk / 'Cargo.toml').write_text('[package]\nname="applecider"\nversion="0.1.0"\nedition="2024"\nlicense="MIT"\ndescription="Release test fixture"\n')
            (sdk / 'src/lib.rs').write_text('/// ```\n/// assert_eq!(2 + 2, 4);\n/// ```\n#[derive(Default)] pub struct Store;\npub mod store { pub type EventStore = super::Store; }\npub mod sdk { pub struct WebSocketClient; }\n#[test] fn fixture() { assert_eq!(2 + 2, 4); }\n')
            (sdk / '.gitignore').write_text('/target\n')
            (sdk / 'CHANGELOG.md').write_text('## [0.1.0]\nLocal fixture.\n')
            if library:
                # This tiny API models the release helper's consumer wiring only.
                # Actual pointer verification is exercised against the real crate separately.
                with (sdk / 'src/lib.rs').open('a') as code:
                    code.write(r'''
pub struct Event { pub id: String, pub pubkey: String, pub created_at: u64, pub kind: u64,
    pub tags: Vec<Vec<String>>, pub content: String, pub sig: String }
pub struct VerifiedEvent(Event);
impl TryFrom<Event> for VerifiedEvent { type Error = (); fn try_from(e: Event) -> Result<Self, ()> { Ok(Self(e)) } }
#[cfg(feature="nip19")]
pub mod pointer {
    use super::VerifiedEvent;
    pub struct Pointer { pub target: Target, pub relay_hints: Vec<String> }
    #[derive(Clone, Copy)] pub struct Key(u8);
    impl std::str::FromStr for Key { type Err = (); fn from_str(s: &str) -> Result<Self, ()> { Ok(Self(if s.starts_with("17162") { 2 } else { 1 })) } }
    pub enum Target { Event {}, Address { identifier: String, author: Key, kind: u32 } }
    pub struct Filter { pub ids: Option<Vec<String>>, pub authors: Option<Vec<String>>, pub kinds: Option<Vec<u64>>, pub tags: std::collections::HashMap<String, Vec<String>> }
    pub fn decode(s: &str) -> Result<Pointer, ()> {
        if s == "nevent1qqs0pnxur8lzawhpw09yr6myhqdwhxdhkc286w35fmk6pmn25nalkns32202q" {
            Ok(Pointer {target: Target::Event {}, relay_hints: vec![]})
        } else if s.starts_with("naddr1") {
            Ok(Pointer { target: Target::Address {identifier: "stray".into(), author: Key(1), kind: 0}, relay_hints: vec![] })
        } else { Err(()) }
    }
    impl Target {
        pub fn filter(&self) -> Filter {
            match self {
                Self::Event {} => Filter { ids: Some(vec!["f0ccdc19fe2ebae173ca41eb64b81aeb99b7b6147d3a344eeda0ee6aa4fbfb4e".into()]), authors: None, kinds: None, tags: Default::default() },
                Self::Address { identifier, kind, .. } => Filter {ids: None, authors: Some(vec!["385c3a6ec0b9d57a4330dbd6284989be5bd00e41c535f9ca39b6ae7c521b81cd".into()]), kinds: Some(vec![u64::from(*kind)]), tags: [("#d".into(), vec![identifier.clone()])].into() }
            }
        }
        pub fn matches(&self, e: &VerifiedEvent) -> bool {
            match self {
                Self::Event {} => self.filter().ids.unwrap()[0] == e.0.id,
                Self::Address { identifier, author, kind } => author.0 == 1 && u64::from(*kind) == e.0.kind && e.0.tags == vec![vec!["d".to_owned(), identifier.clone()]],
            }
        }
    }
}
''')
                (sdk / 'dev/behavior/reference').mkdir(parents=True)
                shutil.copy(helper.parent / 'behavior/reference/events.json', sdk / 'dev/behavior/reference/events.json')
            if library:
                (sdk / 'dev').mkdir(exist_ok=True)
                shutil.copy(helper.with_name('consumer'), sdk / 'dev')
                # Exercise the real package selection against both kinds of documentation.
                include = tomllib.loads((helper.parent.parent / 'Cargo.toml').read_text())['package']['include']
                with (sdk / 'Cargo.toml').open('a') as manifest:
                    manifest.write(f'include = {json.dumps(include)}\n[features]\nnip19=[]\n')
                (sdk / 'docs').mkdir()
                feed = sdk / 'docs/feed'
                feed.mkdir()
                shutil.copy(helper.parent.parent / "docs/feed/stage.py", feed)
                (feed / 'Cargo.toml.example').write_text('[package]\nname="feed"\nversion="0.1.0"\nedition="2024"\n[dependencies]\napplecider={git="https://example.invalid/sdk",rev="unused"}\n')
                for name in ['first.rs', 'live.rs', 'relay.rs']:
                    (feed / name).write_text('fn main() {}\n')
                (feed / 'relay.rs').write_text('fn main() { assert!(!include_str!("events.json").is_empty()); }\n')
                (feed / 'check.py').write_text('from pathlib import Path\nimport json\nassert json.loads(Path("examples/events.json").read_text())["OLD_41"]\nassert Path("target/debug/feed").is_file()\nassert Path("target/debug/live").is_file()\nassert Path("target/debug/examples/relay").is_file()\nprint("Finite, live, profile, interruption and cache refusal checks passed")\n')
                (sdk / 'tests/profile_trace/sdk').mkdir(parents=True)
                (sdk / 'tests/profile_trace/sdk/history.json').write_text('[]')
                (sdk / 'rust-toolchain.toml').write_text('[toolchain]\nchannel="1.100.1"\n')
                (sdk / 'docs/README.md').write_text('Reader guide.\n')
                (sdk / 'docs/UPSTREAM.md').write_text('Contributor scratch directory.\n')
            env = dict(os.environ, RUSTUP_TOOLCHAIN='1.100.1', CARGO_HOME=str(root / 'cargo-cache'))
            def run(*args, cwd=sdk):
                result = subprocess.run(args, cwd=cwd, env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
                self.assertEqual(result.returncode, 0, result.stdout)
                return result.stdout.strip()
            def commit(path):
                run('git', 'init', '--initial-branch=master', cwd=path)
                run('git', 'add', '.', cwd=path)
                run('git', '-c', 'user.name=Release test', '-c', 'user.email=release-test@example.invalid', '-c', 'commit.gpgsign=false', 'commit', '-m', 'fixture', cwd=path)
                return run('git', 'rev-parse', 'HEAD', cwd=path)
            run('cargo', 'generate-lockfile', '--offline')
            sha = commit(sdk)
            project = sdk
            if not library:
                project = root / 'client'
                (project / 'src').mkdir(parents=True)
                (project / 'Cargo.toml').write_text('[package]\nname="release-fixture"\nversion="0.1.0"\nedition="2024"\n[dependencies]\napplecider={git=' + json.dumps(sdk.as_uri()) + ',rev=' + json.dumps(sha) + '}\n')
                (project / 'src/main.rs').write_text('fn main() { let _ = applecider::store::EventStore::default(); println!("fixture ok"); }\n')
                (project / '.gitignore').write_text('/target\n')
                (project / 'CHANGELOG.md').write_text('## [0.1.0]\nLocal fixture.\n')
                run('cargo', 'generate-lockfile', cwd=project)
                commit(project)
            env['CARGO_NET_OFFLINE'] = 'true'
            run(sys.executable, '-B', str(helper), '0.1.0', '--check', cwd=project)
            host = run('rustc', '-vV').split('host: ', 1)[1].splitlines()[0]
            runner_env = {'CARGO_TARGET_' + host.upper().replace('-', '_') + '_RUNNER': 'true'}
            noop = subprocess.run([sys.executable, '-B', str(helper), '0.1.0',
                                   str(root / 'noop-tests')], cwd=project,
                                  env=dict(env, **runner_env), capture_output=True, text=True)
            self.assertNotEqual(noop.returncode, 0, noop.stdout + noop.stderr)
            self.assertIn('No tests passed', noop.stderr)
            self.assertFalse((root / 'noop-tests/SHA256SUMS').exists())
            if library:
                source_file = sdk / 'src/lib.rs'
                original = source_file.read_text()
                source_file.write_text(original + '\n/// [MissingReleaseItem]\npub struct Warning;\n')
                run('git', 'add', 'src/lib.rs')
                run('git', '-c', 'user.name=Release test', '-c', 'user.email=release-test@example.invalid', '-c', 'commit.gpgsign=false', 'commit', '-m', 'Add warning control')
                for flag in ('RUSTDOCFLAGS', 'CARGO_ENCODED_RUSTDOCFLAGS'):
                    with self.subTest(flag=flag):
                        output = root / f'warning-{flag}'
                        capped = env.copy()
                        capped.pop('CARGO_ENCODED_RUSTDOCFLAGS', None)
                        capped[flag] = '--cap-lints=warn'
                        warning = subprocess.run([sys.executable, '-B', str(helper), '0.1.0', str(output)],
                                                 cwd=project, env=capped, capture_output=True, text=True)
                        self.assertNotEqual(warning.returncode, 0, warning.stdout + warning.stderr)
                        self.assertIn('MissingReleaseItem', warning.stdout + warning.stderr)
                        self.assertFalse((output / 'SHA256SUMS').exists())
                source_file.write_text(original)
                run('git', 'add', 'src/lib.rs')
                run('git', '-c', 'user.name=Release test', '-c', 'user.email=release-test@example.invalid', '-c', 'commit.gpgsign=false', 'commit', '-m', 'Restore warning-free fixture')
                sha = run('git', 'rev-parse', 'HEAD')
            output = root / 'artifacts'
            run(sys.executable, '-B', str(helper), '0.1.0', str(output), cwd=project)
            identity = json.loads((output / 'release.json').read_text())
            self.assertEqual(identity['sdk_commit'], sha)
            for line in (output / 'SHA256SUMS').read_text().splitlines():
                digest, name = line.split('  ', 1)
                self.assertEqual(hashlib.sha256((output / name).read_bytes()).hexdigest(), digest)
            if library:
                with tarfile.open(output / 'applecider-0.1.0.crate') as stream:
                    stream.extractall(root / 'installed', filter='data')
                crate = root / 'installed/applecider-0.1.0'
                noop_scratch = root / 'noop-pointer'
                noop_scratch.mkdir()
                with patch.dict(os.environ, dict(env, **runner_env)):
                    with self.assertRaisesRegex(ValueError, 'success marker'):
                        release.check_nip19_consumer(crate, noop_scratch)
                self.assertEqual((crate / 'docs/README.md').read_text(), 'Reader guide.\n')
                self.assertFalse((crate / 'docs/UPSTREAM.md').exists())
                # Same package name, different source. Reject it even without a checkout.
                check = subprocess.run([crate / 'dev/consumer', 'check', sdk], cwd=crate,
                                       env=dict(env, TMPDIR=str(root), APPLECIDER_EVIDENCE_DIR=str(root)),
                                       capture_output=True, text=True)
                self.assertNotEqual(check.returncode, 0)
                self.assertIn('dependency differs', check.stderr)
                evidence, = root.glob('applecider-consumer-check.*')
                self.assertEqual((evidence / 'package-vcs.json').read_bytes(),
                                 (crate / '.cargo_vcs_info.json').read_bytes())
                self.assertFalse((evidence / 'revision').exists())
                self.assertFalse((evidence / 'build-attempts').exists())
            else:
                with tarfile.open(output / 'release-fixture-0.1.0-x86_64-unknown-linux-gnu.tar.gz') as stream:
                    stream.extractall(root / 'installed', filter='data')
                self.assertEqual(run(str(root / 'installed/release-fixture')), 'fixture ok')
            self.assertEqual(run('git', 'tag', '--list', cwd=project), '')
            self.assertEqual(run('git', 'status', '--porcelain', cwd=project), '')


if __name__ == '__main__':
    unittest.main()
