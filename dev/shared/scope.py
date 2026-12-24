"""Classify committed guidance changes using the base checkout's rules."""

import difflib
import re
import subprocess

LINK = re.compile(r"\[([^\[\]]+)\]\(([^()\s]+)\)")
PLAIN_PATH = re.compile(r"(?:[\w.-]+/)+[\w.-]+\.[\w-]+|[\w-]+\.(?:md|rs|py|toml|json|yml)\b")


def git(*args):
    return subprocess.check_output(["git", *args], stderr=subprocess.PIPE).decode("utf-8")


def document(revision, path):
    return git("show", f"{revision}:{path}")


def edits(old, new):
    before, after = old.split("\n"), new.split("\n")
    for tag, i, j, k, end in difflib.SequenceMatcher(None, before, after, autojunk=False).get_opcodes():
        if tag != "equal":
            yield from before[i:j]
            yield from after[k:end]


def plain(old, new):
    # Do not try to parse or execute snippets, including unchanged fences
    # around edited lines. Any change to inline commands goes through full CI.
    if max(len(old), len(new)) > 65536 or max(old.count("\n"), new.count("\n")) > 1500:
        return False
    if any(re.search(r"(?m)^(?: {4}|\t| *```| *~~~)|\x00", text) for text in (old, new)):
        return False
    for line in edits(old, new):
        if any("`" in label for label, _ in LINK.findall(line)):
            return False
        text = LINK.sub("Link", line)
        if (re.search(r"[`$<>|\\{}\[\]~]|&&|--\w|://|^ *[./]/|\bdev/|^ */\w", text)
                or re.search(r"\b(?:cargo|rustup|git|python3?|bash|sh|npm|make|sudo)\s+\S", text)
                or re.fullmatch(r" *(?:[-*] )?[a-z][\w-]*(?: +[\w-]+){0,2}", text)):
            return False
    return True


def guidance(base, revision, head, allowed):
    """Return the changed documents, or an empty mapping to require full checks."""
    if not allowed or not set(allowed) <= {"AGENTS.md", "CONTRIBUTING.md"}:
        return {}
    if git("show", "-s", "--format=%P", revision).split() != [base, head]:
        return {}
    if git("rev-parse", f"{head}^{{tree}}") != git("rev-parse", f"{revision}^{{tree}}"):
        return {}
    raw = git("diff", "--raw", "-z", "--no-renames", "--no-abbrev", base, revision, "--")
    fields = raw.split("\0")
    if fields.pop() or not 0 < len(fields) < 600 or len(fields) % 2:
        return {}
    changed = {}
    for meta, path in zip(fields[::2], fields[1::2]):
        if path not in allowed or not re.fullmatch(r":100644 100644 [a-f0-9]{40} [a-f0-9]{40} M", meta):
            return {}
        old, new = document(base, path), document(revision, path)
        if not plain(old, new):
            return {}
        changed[path] = (old, new)
    return changed


def check_target(revision, source, target):
    path, _, anchor = target.partition("#")
    path = path or source
    if not re.fullmatch(r"[\w./-]+", path) or ".." in path.split("/") or path.startswith("/"):
        raise ValueError(f"invalid local link in {source}")
    if git("cat-file", "-t", f"{revision}:{path}").strip() != "blob":
        raise ValueError(f"missing file in {source}")
    if anchor:
        titles = re.findall(r"^#{1,6} +(.+)$", document(revision, path), re.MULTILINE)
        if anchor not in {re.sub(r"[^\w -]", "", t.lower()).replace(" ", "-") for t in titles}:
            raise ValueError(f"missing anchor in {source}")


def check_guidance(revision, changed, allowed, external):
    if not changed:
        raise ValueError("no qualifying guidance change")
    # Check incoming local links too, in case a heading was removed.
    for path in allowed:
        text = document(revision, path)
        for _, target in LINK.findall(text):
            if not target.startswith("https://"):
                check_target(revision, path, target)
    for path, (old, new) in changed.items():
        for _, target in set(LINK.findall(new)) - set(LINK.findall(old)):
            if target.startswith("https://") and target not in external:
                raise ValueError(f"unreviewed external link in {path}")
        for line in set(new.split("\n")) - set(old.split("\n")):
            for match in PLAIN_PATH.finditer(LINK.sub(" ", line)):
                check_target(revision, path, match.group().rstrip("."))
