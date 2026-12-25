#!/usr/bin/env python3
"""Prepare release artifacts. Never tag, upload, or publish."""
import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import tarfile
import sys
import tempfile
import tomllib
from pathlib import Path


def run(*args, **kwargs):
    output = subprocess.check_output(args, text=True, **kwargs)
    if args[0] == "cargo" and args[1] != "metadata":
        print(output, end="", flush=True)
    return output


def release_notes(manifest, changelog, version):
    if not re.fullmatch(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(?:-(?:alpha|beta|rc)\.(0|[1-9][0-9]*))?", version):
        raise ValueError("Expected X.Y.Z or X.Y.Z-alpha.N/beta.N/rc.N")
    if manifest["package"]["version"] != version:
        raise ValueError("Version must match Cargo.toml")
    heading = f"## [{version}]"
    if changelog.splitlines().count(heading) != 1:
        raise ValueError("Add exactly one changelog heading: " + heading)
    notes = changelog.split(heading + "\n", 1)[1].split("\n## [", 1)[0].strip()
    if not notes or notes == "TODO":
        raise ValueError("Release notes must describe shipped behavior and limits")
    return notes + "\n"


def validate(version):
    manifest = tomllib.loads(Path("Cargo.toml").read_text())
    notes = release_notes(manifest, Path("CHANGELOG.md").read_text(), version)
    if run("git", "status", "--porcelain").strip():
        raise ValueError("Release preparation requires a clean checkout")
    return manifest, notes


def build_artifacts(package, version, output, scratch):
    run("cargo", "package", "--locked", "--target-dir", str(scratch / "target"))
    archive = scratch / "target/package" / f"{package}-{version}.crate"
    shutil.copy2(archive, output)
    unpacked = scratch / "unpacked"
    with tarfile.open(archive) as stream:
        stream.extractall(unpacked, filter="data")
    crate = unpacked / f"{package}-{version}"
    for features in [(), ("--features", "nip19")]:
        common = ("--locked", "--manifest-path", str(crate / "Cargo.toml"),
                  "--target-dir", str(scratch / "tests"), *features)
        for selection in ["--all-targets", "--doc"]:
            output_text = run("cargo", "test", selection, *common)
            passed = sum(map(int, re.findall(r"^test result: ok\. (\d+) passed\b", output_text, re.MULTILINE)))
            if not passed:
                raise ValueError(f"No tests passed: cargo test {selection} {features}")
        # An inherited --cap-lints can override even a later -D warnings.
        doc_env = dict(os.environ, RUSTDOCFLAGS="-D warnings")
        doc_env.pop("CARGO_ENCODED_RUSTDOCFLAGS", None)
        run("cargo", "doc", "--no-deps", *common, env=doc_env)
    consumer = scratch / "consumer"
    (consumer / "src").mkdir(parents=True)
    (consumer / "Cargo.toml").write_text('[package]\nname="release-consumer"\nversion="0.0.0"\nedition="2024"\n[dependencies]\napplecider={path=' + json.dumps(str(crate)) + '}\n')
    (consumer / "src/main.rs").write_text('use applecider::store::EventStore;\nfn main() { let _ = EventStore::default(); let _ = std::mem::size_of::<applecider::sdk::WebSocketClient>(); }\n')
    verify_consumer_source(consumer, crate)
    run("cargo", "check", "--locked", "--manifest-path", str(consumer / "Cargo.toml"), "--target-dir", str(scratch / "consumer-target"))
    check_nip19_consumer(crate, scratch)
    check_feed_consumer(crate, scratch)


def verify_consumer_source(consumer, crate):
    """Resolve the complete graph, then refuse every other Applecider source."""
    metadata = json.loads(run("cargo", "metadata", "--format-version", "1",
                              "--manifest-path", str(consumer / "Cargo.toml")))
    packages = [p for p in metadata["packages"] if p["name"] == "applecider"]
    if len(packages) != 1 or packages[0]["source"] is not None or Path(
            packages[0]["manifest_path"]).resolve() != (crate / "Cargo.toml").resolve():
        raise ValueError("Consumer must resolve only the extracted Applecider crate")


def check_feed_consumer(crate, scratch):
    """Run the standalone guide against this archive, separately from its Git pin."""
    consumer = scratch / "feed-consumer"
    (consumer / "src/bin").mkdir(parents=True)
    (consumer / "examples").mkdir()
    guide = crate / "docs/feed"
    manifest = tomllib.loads((guide / "Cargo.toml.example").read_text())
    # Override the whole dependency table structurally. No pin-text substitution.
    manifest["dependencies"]["applecider"] = {"path": str(crate)}
    text = ""
    for section, values in manifest.items():
        text += "[" + section + "]\n"
        for key, value in values.items():
            if isinstance(value, dict):
                value = "{" + ",".join(k + "=" + json.dumps(v) for k, v in value.items()) + "}"
            else:
                value = json.dumps(value)
            text += key + "=" + value + "\n"
    (consumer / "Cargo.toml").write_text(text)
    for source, destination in [
        (guide / "first.rs", "src/main.rs"), (guide / "live.rs", "src/bin/live.rs"),
        (guide / "relay.rs", "examples/relay.rs"), (guide / "check.py", "check.py"),
        (crate / "tests/profile_trace/sdk/history.json", "examples/history.json"),
        (crate / "dev/behavior/reference/events.json", "examples/events.json"),
        (crate / "rust-toolchain.toml", "rust-toolchain.toml"),
    ]:
        shutil.copy2(source, consumer / destination)
    verify_consumer_source(consumer, crate)
    run("cargo", "build", "--locked", "--bins", "--example", "relay",
        "--manifest-path", str(consumer / "Cargo.toml"), "--target-dir", str(consumer / "target"))
    output = run(sys.executable, "-B", "check.py", cwd=consumer)
    if "Finite, live, profile, interruption and cache refusal checks passed" not in output.splitlines():
        raise ValueError("Packaged feed checks missing success marker")


def event_fields(event):
    """Keep the signed fixture's fields intact in the Rust consumer."""
    def literal(value):
        if isinstance(value, str):
            return json.dumps(value, ensure_ascii=False) + ".into()"
        if isinstance(value, list):
            return "vec![" + ",".join(map(literal, value)) + "]"
        return str(value)
    return ",".join(name + ":" + literal(event[name])
                    for name in ["id", "pubkey", "created_at", "kind", "tags", "content", "sig"])


def check_nip19_consumer(crate, scratch):
    """Run public pointer operations from a fresh extracted-package consumer."""
    consumer = scratch / "nip19-consumer"
    (consumer / "src").mkdir(parents=True)
    (consumer / "Cargo.toml").write_text(
        '[package]\nname="release-nip19-consumer"\nversion="0.0.0"\nedition="2024"\n'
        '[dependencies]\napplecider={path=' + json.dumps(str(crate)) + ',features=["nip19"]}\n')
    fixtures = json.loads((crate / "dev/behavior/reference/events.json").read_text())
    if fixtures["OLD_41"]["tags"]:
        raise ValueError("Expected untagged packaged pointer fixture")
    source = r'''use applecider::{Event, VerifiedEvent, pointer::{decode, Target}};
fn main() {
    let text = "nevent1qqs0pnxur8lzawhpw09yr6myhqdwhxdhkc286w35fmk6pmn25nalkns32202q";
    let pointer = decode(text).expect("public nevent");
    assert!(matches!(pointer.target, Target::Event { .. }));
    let filter = pointer.target.filter();
    assert_eq!(filter.ids.as_deref(), Some(["f0ccdc19fe2ebae173ca41eb64b81aeb99b7b6147d3a344eeda0ee6aa4fbfb4e".to_owned()].as_slice()));
    assert!(pointer.relay_hints.is_empty());
    let event = Event { FIXTURE };
    let candidate = VerifiedEvent::try_from(event).expect("verified packaged fixture");
    assert!(pointer.target.matches(&candidate));
    assert!(decode("not-a-pointer").is_err());
    assert!(decode("note1lrxdcx0796aww8x2g84khwq6awvh0dky05arxzacmr4xlf0m4d8qd6x3t7").is_err());
    assert!(decode(&text[..text.len()-1]).is_err());
    let address = decode("naddr1qqzhxarjv9usygpctsaxas9e64ayxvxm6c5ynzd7t0gqusw9xhuu5wdk4e79yxupe5psgqqqqqqq6tf5nt").expect("public naddr");
    let named = Event { NAMED_FIXTURE };
    let named = VerifiedEvent::try_from(named).expect("verified address fixture");
    let filter = address.target.filter();
    assert!(filter.ids.is_none());
    assert_eq!(filter.authors.as_deref(), Some(["385c3a6ec0b9d57a4330dbd6284989be5bd00e41c535f9ca39b6ae7c521b81cd".to_owned()].as_slice()));
    assert_eq!(filter.kinds.as_deref(), Some([0].as_slice()));
    assert_eq!(filter.tags.get("#d"), Some(&vec!["stray".to_owned()]));
    assert!(address.relay_hints.is_empty());
    assert!(address.target.matches(&named));
    assert!(!pointer.target.matches(&named));
    assert!(!address.target.matches(&candidate));
    if let Target::Address { identifier, author, kind } = address.target {
        assert!(!Target::Address { identifier: "other".into(), author, kind }.matches(&named));
        assert!(!Target::Address { identifier: identifier.clone(), author, kind: 1 }.matches(&named));
        assert!(!Target::Address { identifier, author: "17162c921dc4d2518f9a101db33695df1afb56ab82f5ff3e5da6eec3ca5cd917".parse().unwrap(), kind }.matches(&named));
    } else { panic!("expected address"); }
    println!("packaged nip19 consumer passed");
}
'''
    (consumer / "src/main.rs").write_text(
        source.replace("NAMED_FIXTURE", event_fields(fixtures["STRAY_D_44"]))
              .replace("FIXTURE", event_fields(fixtures["OLD_41"])))
    verify_consumer_source(consumer, crate)
    output = run("cargo", "run", "--locked", "--manifest-path", str(consumer / "Cargo.toml"),
        "--target-dir", str(scratch / "nip19-consumer-target"))
    if "packaged nip19 consumer passed" not in output.splitlines():
        raise ValueError("Packaged nip19 consumer missing success marker")


def prepare(version, output):
    manifest, notes = validate(version)
    toolchain = run("rustc", "-Vv").strip()
    if output.exists():
        raise ValueError("Output directory must not exist")
    package = manifest["package"]["name"]
    sha = run("git", "rev-parse", "HEAD").strip()
    identity = dict(package=package, version=version, commit=sha,
                    sdk_commit=sha,
                    lock_sha256=hashlib.sha256(Path("Cargo.lock").read_bytes()).hexdigest(),
                    toolchain=toolchain)
    output.mkdir(parents=True)
    (output / "release.json").write_text(json.dumps(identity, indent=2) + "\n")
    (output / "notes.md").write_text(notes)
    with tempfile.TemporaryDirectory(prefix="release-build-") as scratch:
        build_artifacts(package, version, output, Path(scratch))
    files = sorted(output.iterdir())
    (output / "SHA256SUMS").write_text("".join(hashlib.sha256(p.read_bytes()).hexdigest() + "  " + p.name + "\n" for p in files))
    print(json.dumps(identity))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("version")
    parser.add_argument("output", type=Path, nargs="?")
    parser.add_argument("--check", action="store_true", help="Validate metadata without building or writing")
    args = parser.parse_args()
    if args.check == (args.output is not None):
        parser.error("Supply either --check or an output directory")
    try:
        if args.check:
            validate(args.version)
        else:
            prepare(args.version, args.output.resolve())
    except (ValueError, subprocess.CalledProcessError) as error:
        if isinstance(error, subprocess.CalledProcessError) and error.output:
            print(error.output, end="")
        parser.exit(1, str(error) + "\n")
