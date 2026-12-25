# Releases

The library and SDK share a version. Clients version independently and pin the SDK in their manifests and lockfiles. See the [compatibility policy](https://github.com/jodobear/applecider/blob/master/CONTRIBUTING.md#api-compatibility).

## Candidate

### Readiness review

Before selecting a candidate commit, record the following in the release PR.

- Name the shipped scope and exact commits. Work available only on local
  branches is excluded until separately reviewed and merged. Update release
  notes to describe the selected tree, migrations and known limitations.
- Check package name, repository URL, README commands and artifact names against
  the current repository. The former Timeline client is now
  [Pipsqueak](https://github.com/jodobear/pipsqueak). Clients choose their own
  versions and retain exact SDK pins.
- Record successful CI and affected downstream checks for the candidate tree.
  Preserve intermittent failures and their limits when a retry passes. Decide
  whether each unresolved failure blocks the advertised release behavior.
- Build the candidate from a clean checkout. Check archive contents, source
  identity and checksums. Exercise the packaged crate through a fresh consumer
  and run client smoke checks using the extracted executable.
- Verify publishing ownership, environment protection and required configuration
  before publication. Record unavailable checks as pending. A successful
  candidate build does not establish that publishing is configured.

The release PR should link the successful candidate run and record its commit,
version, artifact checks and remaining limitations. Refresh the candidate after
any change to that commit. Tagging and publication follow the approval below.

### Build candidate

1. Release PR updates manifest/lockfile; adds `## [VERSION]` to CHANGELOG.md. Note migrations, Rust/target requirements, limits. Versions: `X.Y.Z`, optional `-alpha.N`, `-beta.N`, `-rc.N`.
2. Pass [checks and review](https://github.com/jodobear/applecider/blob/master/CONTRIBUTING.md#checks) and affected [downstream replays](TESTING.md#downstream-replay).
3. Run **Release candidate** on reviewed commit, VERSION without `v`. Metadata validation precedes CI/build. Inspect artifacts, `release.json`, `SHA256SUMS`. Retention: 30 days.

Use a clean checkout, Python 3.12+ and Rust 1.100.1. Leave Cargo's
`build.target` and `CARGO_BUILD_TARGET` unset. The loopback checks run
the host binaries from `target/debug`.

```sh
python3 dev/release.py VERSION --check
python3 dev/release.py VERSION /absolute/new/output
```

The build runs all targets, doctests and rustdoc on the extracted crate with
default features and again with `nip19`. Empty test runs and documentation
warnings fail the build.

Cargo must resolve Applecider to that extract alone for three consumers.
One checks the default API. One tests `nevent` and `naddr` filters against
signed fixtures. The [feed guide](feed/README.md) runs both readers against
its loopback relay. Check the guide's public Git pin separately.

Clients require Linux x86-64 GNU host. Candidate never tags or publishes.

## Publish later

Authorize setup: protect environment `release` with reviewers/ref restrictions; confirm crates.io ownership; add environment secret `CARGO_REGISTRY_TOKEN` for Applecider only. Enable repo variable `RELEASE_PUBLISH_ENABLED=true`. Unsupported protection means leave disabled.

Approve release; create/push annotated `vVERSION` on candidate commit. Run **Publish release** with VERSION and successful candidate run ID. Workflow verifies identity/checksums; publishes crate then GitHub assets. Clients publish assets only.

Failure/timeout: inspect remote state before retry. If crate exists, verify source/version; finish GitHub release manually. Never overwrite versions or move released tags. Verify installed result.
