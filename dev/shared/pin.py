"""Check an exported CI helper directory offline with python3 -IB pin.py."""

import hashlib
from pathlib import Path
import re

MODULES = ("passed_pr.py", "pin.py", "scope.py", "test_passed_pr.py", "test_scope.py")


def snapshot(revision, modules):
    if not re.fullmatch("[0-9a-f]{40}", revision) or set(modules) != set(MODULES):
        raise ValueError("expected a full Applecider commit and the complete CI module set")
    files = {**modules, "REVISION": (revision + "\n").encode("ascii")}
    files["SHA256SUMS"] = "".join(
        f"{hashlib.sha256(files[name]).hexdigest()}  {name}\n" for name in sorted(files)
    ).encode("ascii")
    return files


def verify(directory):
    if directory.is_symlink() or not directory.is_dir():
        raise ValueError("expected a regular shared directory")
    names = {*MODULES, "REVISION", "SHA256SUMS"}
    if {path.name for path in directory.iterdir()} != names:
        raise ValueError("missing or unexpected shared files")
    for name in names:
        path = directory / name
        if path.is_symlink() or not path.is_file() or path.stat().st_mode & 0o111:
            raise ValueError(f"expected a regular non-executable file: {name}")
    revision = (directory / "REVISION").read_text("ascii").removesuffix("\n")
    actual = {name: (directory / name).read_bytes() for name in names}
    if actual != snapshot(revision, {name: actual[name] for name in MODULES}):
        raise ValueError("shared files differ from the pin")
    return actual


if __name__ == "__main__":
    verify(Path(__file__).parent)
