#!/usr/bin/env python3
"""Prepare release artifacts. Never tag, upload, or publish."""
import argparse
import hashlib
import json
import re
import shutil
import subprocess
import tarfile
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
    run("cargo", "test", "--locked", "--all-targets", "--manifest-path", str(crate / "Cargo.toml"), "--target-dir", str(scratch / "tests"))
    run("cargo", "test", "--locked", "--doc", "--manifest-path", str(crate / "Cargo.toml"), "--target-dir", str(scratch / "tests"))
    consumer = scratch / "consumer"
    (consumer / "src").mkdir(parents=True)
    (consumer / "Cargo.toml").write_text('[package]\nname="release-consumer"\nversion="0.0.0"\nedition="2024"\n[dependencies]\napplecider={path=' + json.dumps(str(crate)) + '}\n')
    (consumer / "src/main.rs").write_text('use applecider::store::EventStore;\nfn main() { let _ = EventStore::default(); let _ = std::mem::size_of::<applecider::sdk::WebSocketClient>(); }\n')
    run("cargo", "check", "--manifest-path", str(consumer / "Cargo.toml"), "--target-dir", str(scratch / "consumer-target"))
    check_nip19_consumer(crate, scratch)


def check_nip19_consumer(crate, scratch):
    """Run public pointer operations from a fresh extracted-package consumer."""
    consumer = scratch / "nip19-consumer"
    (consumer / "src").mkdir(parents=True)
    (consumer / "Cargo.toml").write_text(
        '[package]\nname="release-nip19-consumer"\nversion="0.0.0"\nedition="2024"\n'
        '[dependencies]\napplecider={path=' + json.dumps(str(crate)) + ',features=["nip19"]}\n')
    fixture = json.loads((crate / "dev/behavior/reference/events.json").read_text())["OLD_41"]
    fields = ",".join(name + ":" + (json.dumps(fixture[name]) + ".into()" if isinstance(fixture[name], str)
                                   else "vec![]" if name == "tags" else str(fixture[name]))
                      for name in ["id", "pubkey", "created_at", "kind", "tags", "content", "sig"])
    if fixture["tags"]:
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
    println!("packaged nip19 consumer passed");
}
'''
    (consumer / "src/main.rs").write_text(source.replace("FIXTURE", fields))
    run("cargo", "run", "--offline", "--manifest-path", str(consumer / "Cargo.toml"),
        "--target-dir", str(scratch / "nip19-consumer-target"))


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
