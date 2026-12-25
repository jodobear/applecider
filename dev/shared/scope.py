"""Classify committed guidance changes using the base checkout's rules."""

from collections import Counter
import difflib
import posixpath
import re
import subprocess

PR_TEMPLATE = ".github/pull_request_template.md"

LINK_START = r"\[([^\[\]\n]+)\]\(([^()\s]+)"
SIMPLE_LINK = re.compile(LINK_START + r"\)")
LINK = re.compile(LINK_START + r"""(?: +(?:"[^"\n]*"|'[^'\n]*'))?\)""")
PLAIN_PATH = re.compile(r"(?<![\w./-])(?:/[\w./-]+|[\w.-]+/[\w./-]*|[\w.-]+\.(?:md|rs|py|toml|json|yml)\b)")
INLINE = rf"(?P<link>{LINK.pattern})|(?<!`)(?P<ticks>`+)(?P<code>[^`]+)(?P=ticks)(?!`)"
REFERENCE = re.compile(rf"{INLINE}|{PLAIN_PATH.pattern}(?:\.[\w.-]+)?|(?P<root>[\w.-]+)")
# Keep internal underscores when the surrounding phrase closes later.
INTERNAL_UNDERSCORE = re.compile(
    r"(?<=[\w.-])(?<!_)_+(?!_)(?=(?:-[\w./-]*)?(?:\s+[^\W_]+)*\**_+(?!\w))"
)
EMPHASIS = re.compile(
    r"(?<![\w./-])(?P<mark>_{1,3})(?P<body>\S(?:.*?\S)?)"
    r"(?:(?<=`)(?P=mark)|(?P=mark)(?!/|\.\w))(?!\w)", re.DOTALL,
)

# Reviewed openings for guidance. Neither capitalization nor punctuation
# distinguishes an unfamiliar executable from ordinary text. Unknowns run full.
SENTENCE_STARTS = {
    "A", "An", "Applecider", "Authorization", "Authorized", "Check", "First", "Follow",
    "Include", "Keep", "One", "Preserve", "Read", "Record", "Resolve", "Review", "Skip",
    "Tags", "The", "Third-party", "This", "Two", "When",
}
# These first words also name commands. Only accept the reviewed phrases.
SENTENCE_PHRASES = (
    "Apply cross-project ", "For an ", "Inspect outgoing ", "Link the ",
    "Push scoped ", "Search existing ", "Use one ", "Verify changes ", "Verify the ",
)
# Match whole headings, never a heading prefix followed by arbitrary arguments.
HEADINGS = {
    "Checks", "Cross-project coordination", "Different title", "Issues", "New scope",
    "PR format", "PR scope", "Review",
}
# Only coordination and review prose is eligible. Check every visible word,
# including link labels. Never learn vocabulary from a proposed document.
GUIDANCE_WORDS = frozenset("""
a acceptance across action actionable actions actual add affected after again agents all an
and another any applecider applecider's apply approval approved attachments authorization
authorized avoid before behavior belongs blocked blockers caller can changes check checks ci
cleanup close code comments communication complete consumer consumers continue control coordinate
coordination cover covers credentials cross-links cross-project current decisions delivery
details distinct duplicate each either evidence exact existing expected facts failures file
first fix fixing follow for fork four github go granted green guide head honor in include includes
independent inspect is issue issues its keep kili komori library link linked links local
matrix merge merged merges met metadata mirrors missing more necessary need needed network no
normal nostr observed of on one only open operations or outcome outgoing overlapping owner
ownership owning owns pass passing patches permission pipsqueak posting pr preserve privacy
private process project project's prs public public-relay publication publish push read record
redacted relay releases remain repeat repeated report reports repositories repository
repository's reproducer reproducible reproduction reproductions requesting require required
requirements resolve result results retain return reusable review revisions routine rules same
scope scoped sdk search second see self-contained separate setup share shared skip small smallest
source status still straight supply tags target task task-related team's technical text that the
their then these third-party this three through to tool traffic tree trials two use verification
verify when where within without words work write
""".split())

# Wrapped lines still need their own continuation evidence. These additional
# openings apply only after a sentence ends on the same line.
LATER_PHRASES = (
    "Add a linked issue ", "Avoid a local ", "Continue ", "Coordinate through ",
    "Either team's ", "Honor tool approval ", "Open a second linked issue ",
    "Publish", "Report reproduction,", "Return consumer", "Search first.",
    "Small self-contained ", "Supply the smallest ", "Task authorization ",
    "Tool approval ", "Use each ", "Use the existing ", "Within an authorized ",
)

# A comma can introduce another instruction, even within a familiar sentence.
CLAUSE_STARTS = {
    "Kili", "Pipsqueak", "attachments", "blockers", "cleanup", "comments", "cross-links",
    "exact", "expected", "fixing", "keep", "links", "patches", "permission", "private",
    "public", "releases", "require", "revisions", "tags", "tags/releases", "technical",
    "then", "use", "with",
}

PROSE_STARTS = {
    "a", "across", "all", "an", "and", "any", "for", "in", "of", "only", "or",
    "the", "to", "with", "within",
    "acceptance", "actual", "affected", "behavior", "changes", "cross-links", "cross-project",
    "issue", "mirrors", "necessary", "needed", "owner", "permission", "project",
    "public", "public-relay", "remain", "repositories", "required", "shared", "verification",
}


def git(*args):
    return subprocess.check_output(["git", *args], stderr=subprocess.PIPE).decode("utf-8")


def document(revision, path):
    return git("show", f"{revision}:{path}")


def edits(old, new):
    before, after = old.split("\n"), new.split("\n")
    for tag, i, j, k, end in difflib.SequenceMatcher(None, before, after, autojunk=False).get_opcodes():
        if tag != "equal":
            yield before, i, j
            yield after, k, end


def boundary(lines, index):
    if index == 0 or index == len(lines):
        return True
    left, right = lines[index - 1], lines[index]
    return (not left.strip(" \r") or not right.strip(" \r")
            or re.match(r"^#{1,6} ", left) or re.match(r"^#{1,6} ", right)
            or (left.startswith("- ") and right.startswith("- ")))


def continuation(lines, index):
    # Lowercase lines must continue prose in the same edit. An isolated
    # insertion cannot borrow context from unchanged neighboring lines.
    line = lines[index].strip()
    if (not index or not re.search(r"[A-Za-z)],?$", lines[index - 1])
            or not re.fullmatch(r"[a-z][a-z-]*(?:[.,]? [A-Za-z][A-Za-z'/-]*)+[.,]?", line)
            or line.split()[0].rstrip(".,") not in PROSE_STARTS):
        return False
    # Punctuation must attach to a word. A standalone dot can be a path.
    if re.search(r"[A-Za-z][.,](?: |$)", line):
        return True
    # Wrapped PR instructions can span three lines without punctuation.
    return (index + 1 < len(lines)
            and re.match(r" *[a-z].*[.?!](?: |$)", lines[index + 1])
            and re.search(r" (?:and|or) ", line)
            and re.search(r"\bPRs?\b", line)
            and re.search(r"\b(?:to|the)\b", line))


def continues_instruction(lines, index, text):
    # A new instruction cannot supply punctuation for the last one.
    if index + 1 == len(lines):
        return False
    if continuation(lines, index + 1):
        return True
    # A list of project names or links can wrap before a capitalized item.
    if not text.endswith((",", " and")):
        return False
    following = lines[index + 1].strip()
    visible = SIMPLE_LINK.sub(r"\1", following)
    return (re.match(r"(?:Kili|Pipsqueak|Komori)\b", visible)
            or SIMPLE_LINK.fullmatch(following.removesuffix(".")))


def command_label(label):
    words = label.split()
    if len(words) < 2:
        return label.strip().lower() in {"if", "for", "inspect", "link", "look", "pr", "see", "verify"}
    return len(words) >= 4 or (words[0] not in PROSE_STARTS and words[0] not in SENTENCE_STARTS)


def sentence(text, line):
    if text.startswith("See "):
        # Only a single reference followed by a period.
        source = line.strip()
        if not source.startswith("See ") or not source.endswith("."):
            return False
        reference = source[4:-1]
        return SIMPLE_LINK.fullmatch(reference) or PLAIN_PATH.fullmatch(reference)
    # Project lists can wrap after a link, including before the final name.
    return (not text or text.split()[0].rstrip(".,") in SENTENCE_STARTS
            or text.startswith(SENTENCE_PHRASES)
            or re.match(r"(?:Kili|Pipsqueak|Komori)(?:[.,]| and)(?: |$)", text))


def prose_words(text):
    for word in text.split():
        if word[-1] in ".,!":
            word = word[:-1]
        if not word.isascii() or word.lower() not in GUIDANCE_WORDS:
            return False
    return True


def prose_context(text, line):
    # An unfamiliar executable after a prompt looks like any other word.
    # Check visible text, including link labels, before any project list rewrite.
    for part in re.split(r"(?<=[.!])\s+", text)[1:]:
        if not sentence(part, part) and not part.startswith(LATER_PHRASES):
            return False
    for clause in re.split(r",\s+", text)[1:]:
        if not clause.startswith("verify the ") and clause.split()[0].rstrip(".,") not in CLAUSE_STARTS:
            return False
    # Sequence words may introduce arbitrary commands, including words that
    # are also common nouns. Accept only their reviewed non-command uses.
    if re.search(r"(?i)\b(?:first\b(?!\.)|then\b(?! verify the merged tree\.)|"
                 r"second\b(?! linked issue\b))", text):
        return False
    if re.search(r"(?i)\buse\b(?! (?:one (?:GitHub issue|in the repository)|"
                 r"the existing project owner|each (?:project|repository)'s existing)\b)", text):
        return False
    # Accept words with attached punctuation. Keep reviewed coordination
    # clauses, but never treat arbitrary text after a shell separator as prose.
    words = text.removesuffix(", with linked issues only for distinct actions.")
    words = words.removesuffix("; skip routine mirrors.").replace("tags/releases,", "tags,")
    if prose_words(words):
        return True
    # Paths can also be command arguments. Accept only explicit references.
    source = line.strip()
    if not source.startswith(("Read ", "See ")) or not source.endswith("."):
        return False
    references = source.split(" ", 1)[1][:-1].split(" and ")
    for ref in references:
        link = SIMPLE_LINK.fullmatch(ref)
        if not (prose_words(link[1]) if link else PLAIN_PATH.fullmatch(ref)):
            return False
    return True


def executable(text):
    # Only reviewed document suffixes are unambiguous in visible prose.
    # Link destinations are validated separately, including on full runs.
    if re.search(r"\.(?!(?:md|yml)\b|github/)\w", text):
        return True
    # Keep the reviewed list as a possible argument to a preceding command.
    # Both the list and command arguments can wrap to the next line.
    text = re.sub(r"\bPipsqueak and(?: Komori(?=[.,]| (?:need|share|without)\b)|$)", "projects", text)
    return bool(re.search(r"(?i)\b(?:run|execute|invoke|cargo|rustup|git|python3?|bash|sh|npm|make|"
                          r"sudo|echo|printf|kili|pipsqueak|komori)(?:\s+\S|$)", text))


def review_paths(text):
    # Inline links have explicit destinations. Formatted paths in prose
    # require the full run and a human check of the rendered text.
    prose = SIMPLE_LINK.sub(" ", text)
    return bool(re.search(r"[*_`>]", prose) and ("/" in prose or PLAIN_PATH.search(prose)))


def plain(old, new):
    # Do not try to parse or execute snippets, including unchanged fences
    # around edited lines. Any change to inline commands goes through full CI.
    if max(len(old), len(new)) > 65536 or max(old.count("\n"), new.count("\n")) > 1500:
        return False
    # Markdown splitlines() also recognizes separators that the LF diff
    # cannot see. Only LF and CRLF are safe for line-by-line classification.
    # A tab can reach column four after spaces. List markers can also
    # introduce indented code. Check before stripping either kind of indent.
    # Fences and HTML code elements can start outside the changed lines.
    if any(re.search(r"(?m)^(?: {4}| *(?:[-*+]|\d+[.)]) {5})|```|~~~"
                     r"|<(?i:pre|code|kbd|samp|textarea|script|style|listing|xmp|plaintext)\b"
                     r"|\r(?!\n)|[\x00\t\v\f\x1c-\x1e\x85\u2028\u2029]", text)
           for text in (old, new)):
        return False
    for document_lines, start, end in edits(old, new):
        # A soft line break can attach new arguments to an unchanged command.
        # Check the empty side too when adding or removing a paragraph break.
        if not boundary(document_lines, start) or not boundary(document_lines, end):
            return False
        lines = document_lines[start:end]
        if review_paths("\n".join(lines)):
            return False
        for index, line in enumerate(lines):
            if heading := re.fullmatch(r"#{1,6} (.+)", line.strip()):
                if heading[1] not in HEADINGS:
                    return False
                continue
            # Shell quotes can surround or split an executable name. Allow
            # only one possessive apostrophe per line, before stripping links.
            if ('"' in line or line.count("'") > 1
                    or ("'" in line and not re.search(r"[A-Za-z]'s ", line))):
                return False
            # Leave titled links intact so their brackets require full checks.
            text = SIMPLE_LINK.sub(r"\1", line).strip()
            if text and not text.endswith((".", "!")) and not continues_instruction(lines, index, text):
                return False
            text = re.sub(r"^(?:[-*+]|\d+[.)])\s+", "", text)
            if (re.search(r"^[^A-Za-z]|[`$<>|\\{}\[\]~*_?=%&^()]|;$|--\w|(?<!\w)-\w|://|\bdev/", text)
                    or not prose_context(text, line)
                    or executable(text)
                    or (not sentence(text, line) and not continuation(lines, index))
                    or any(command_label(label) for label, _ in SIMPLE_LINK.findall(line))):
                return False
    return True


def documentation(old, new):
    """Human documentation is data. Changed Rust examples require compilation."""
    def examples(text):
        # Quoted and list-contained examples still need compilation. Match
        # the opening delimiter so a shorter fence cannot hide later edits.
        blocks = re.finditer(r"(?ims)^[> \t]*(?:(?:[-+*]|\d+[.)])[ \t]+)?"
                             r"(`{3,}|~{3,})[ \t]*(?:rust|rs)\b.*?(?:^[> \t]*\1[ \t]*\r?$|\Z)", text)
        return [block[0] for block in blocks]

    return "\0" not in old + new and examples(old) == examples(new)


def guidance(base, revision, head, allowed, *, docs=()):
    """Return the changed documents, or an empty mapping to require full checks."""
    if (not allowed or not set(allowed) <= {"AGENTS.md", "CONTRIBUTING.md"}
            or any((path != PR_TEMPLATE and not re.fullmatch(r"(?:[\w-]+/)*[\w-]+\.md", path))
                   or path.split("/")[-1] in {"AGENTS.md", "CONTRIBUTING.md", "CHANGELOG.md"}
                   for path in docs)):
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
        if path not in (*allowed, *docs) or not re.fullmatch(r":100644 100644 [a-f0-9]{40} [a-f0-9]{40} M", meta):
            return {}
        old, new = document(base, path), document(revision, path)
        classify = documentation if path in docs else plain
        if not classify(old, new):
            return {}
        changed[path] = (old, new)
    return changed


def markdown(text):
    """Only consider headings and references outside code fences."""
    fence = None
    for line in text.splitlines():
        if fence:
            if re.fullmatch(rf" {{0,3}}{fence}{fence[0]}*\s*", line):
                fence = None
        elif match := re.match(r" {0,3}(`{3,}|~{3,})", line):
            fence = match[1]
            yield ""  # Do not join paragraphs on opposite sides of a fence.
        else:
            yield line


def headings(text):
    for line in markdown(text):
        if match := re.match(r" {0,3}#{1,6}\s+(.+)", line):
            title = re.sub(r"\s+#+\s*$", "", match[1]).strip().lower()
            yield re.sub(r"[^\w -]", "", title).replace(" ", "-")


def check_target(revision, files, source, target):
    path, separator, anchor = target.partition("#")
    path = path or source
    if not re.fullmatch(r"[\w./-]+", path) or ".." in path.split("/") or path.startswith("/"):
        raise ValueError(f"invalid local link in {source}")
    # Strip only leading ./ components. A directory suffix must never resolve to a file.
    path = re.sub(r"^(?:\./)+", "", path)
    if path not in files:
        raise ValueError(f"missing file in {source}")
    if separator and anchor not in headings(document(revision, path)):
        raise ValueError(f"missing anchor in {source}")


def check_page(revision, files, source, text):
    """Check inline local destinations relative to the page, without network access."""
    prose = " ".join(markdown(text))
    if "](" in LINK.sub(" ", prose):
        raise ValueError(f"malformed link in {source}")
    for _, target in LINK.findall(prose):
        if target.startswith(("https://", "http://", "mailto:")):
            continue
        path, separator, anchor = target.partition("#")
        resolved = posixpath.normpath(posixpath.join(posixpath.dirname(source), path)) if path else source
        if not separator and any(name.startswith(resolved + "/") for name in files):
            continue
        if path.endswith(("/", "/.")):
            raise ValueError(f"invalid directory link in {source}")
        if resolved in files and (line := re.fullmatch(r"L([1-9]\d*)", anchor)):
            if int(line[1]) > len(document(revision, resolved).splitlines()):
                raise ValueError(f"missing line in {source}")
            continue
        check_target(revision, files, source, resolved + separator + anchor)


def check_docs(revision):
    files = set(git("ls-tree", "-r", "-z", "--name-only", revision).rstrip("\0").split("\0"))
    pages = sorted(p for p in files if p.endswith(".md") and not p.startswith("dev/test-passed-pr-fixtures/"))
    if not pages:
        raise ValueError("no documentation found")
    for page in pages:
        check_page(revision, files, page, document(revision, page))
    print(f"Checked {len(pages)} Markdown pages at {revision}")


def check_incoming(revision, files, changed):
    for source in files:
        if not source.endswith(".md") or source in changed:
            continue
        for line in markdown(document(revision, source)):
            for _, target in LINK.findall(line):
                path, _, anchor = target.partition("#")
                resolved = posixpath.normpath(posixpath.join(posixpath.dirname(source), path))
                if resolved in changed:
                    check_target(revision, files, source, resolved + ("#" + anchor if anchor else ""))


def check_references(base, revision, allowed, external, *, docs=()):
    """Check guide edits even when mixed changes or commands require full CI."""
    diff = git("diff", "--name-status", "-z", "--no-renames", base, revision, "--", *allowed, *docs)
    if not diff:
        return
    fields = diff.rstrip("\0").split("\0")
    changed = {path: ("" if status == "A" else document(base, path),
                      "" if status == "D" else document(revision, path))
               for status, path in zip(fields[::2], fields[1::2], strict=True)}
    check_guidance(revision, changed, allowed, external, docs=docs)


def reference_blocks(text):
    """Keep soft wraps with their introducer, including unchanged context."""
    lines = []
    depth = 0
    for line in markdown(text):
        line = line.strip()
        quote = re.match(r"(?:>\s*)*", line)
        level = quote.group().count(">")
        line = line[quote.end():]
        heading = re.match(r"#{1,6}\s", line)
        item = re.match(r"(?:[-+*]|\d+[.)])\s", line)
        # A lazy continuation may omit some or all quote markers. Keep
        # the paragraph's original depth until an actual block boundary.
        if lines and (not line or heading or item or level > depth):
            yield "\n".join(lines)
            lines.clear()
        if not lines:
            depth = level
        if heading:
            yield line
        elif line:
            lines.append(line)
    if lines:
        yield "\n".join(lines)


def unwrap_emphasis(text):
    # Keep offsets into the original so that inline code, links and path
    # components retain their literal spelling.
    masked = re.sub(INLINE, lambda m: "`" * len(m[0]), text)
    # A paired component like /_entry_--name/check is literal.
    masked = re.sub(r"(?<=[/.-])_\w+_(?=-(?:\w|-[\w.-]+/))", lambda m: "x" * len(m[0]), masked)
    masked = INTERNAL_UNDERSCORE.sub(lambda m: "x" * len(m[0]), masked)
    visible = ["" if mark == "*" else char for mark, char in zip(masked, text)]
    for pair in EMPHASIS.finditer(masked):
        body = pair["body"]
        if text.startswith("-", pair.end()) and "/" not in body and not body.endswith(("`", "*")):
            continue
        for i in range(len(pair["mark"])):
            visible[pair.start() + i] = visible[pair.end("body") + i] = ""
    # A hyphen joins a filename suffix. Separate dash punctuation from prose.
    for dash in re.finditer(r"--|-[\w.-]+/", masked):
        i = dash.start()
        if i and not visible[i - 1] and "/" in masked[:i]:
            visible[i - 1] = " "
    return "".join(visible)


def referenced_paths(line, roots, files):
    # Keep links in the list so a following path stays explicit even if its
    # first directory is misspelled. Outside lists, allow prose like tags/releases.
    if "*" in line or "_" in line:
        line = unwrap_emphasis(line)
    end = 0
    explicit = False
    for match in REFERENCE.finditer(line):
        # Only tracked root files such as Cargo.lock or LICENSE continue
        # a list. Directory names like "examples" also occur in prose.
        name = match.group().rstrip(".")
        if match["root"] and (name not in files or name.lower() in {"read", "see", "also", "and", "or"}):
            continue
        prefix = re.sub(r"\s+", " ", line[end:match.start()])
        # Leave sentence punctuation in the next prefix, before any "and".
        end = match.start() + len(name)
        explicit = (bool(re.search(r"(?i)\b(?:read|see)(?:\s+also)?\s+$", prefix))
                    or (explicit and prefix.strip().lower() in {",", "and", "or", ", and", ", or"}))
        if match["link"] or match["root"]:
            continue  # Links are checked separately. Root names are already known.
        if match["code"] is not None:
            code = match["code"].strip()
            if explicit and PLAIN_PATH.fullmatch(code):
                yield code
            continue
        if explicit or name.startswith("/") or "." in name or name.split("/")[0] in roots:
            yield name


def check_guidance(revision, changed, allowed, external, *, docs=()):
    if not changed or not set(changed) <= set(allowed) | set(docs):
        raise ValueError("no qualifying guidance change")
    files = set(git("ls-tree", "-r", "-z", "--name-only", revision).rstrip("\0").split("\0"))
    roots = {path.split("/")[0] for path in files} | {"scripts", "dev", "docs", "src", "tests"}
    if any(set(headings(old)) - set(headings(new)) or not new for old, new in changed.values()):
        check_incoming(revision, files, changed)
    for path, (old, new) in changed.items():
        if path in docs:
            check_page(revision, files, path, new)
            continue
        previous = set(LINK.findall(old))
        old_lines = set(markdown(old))
        for line in markdown(new):
            for label, target in LINK.findall(line):
                if not target.startswith("https://"):
                    check_target(revision, files, path, target)
                elif (label, target) not in previous and target not in external:
                    raise ValueError(f"unreviewed external link in {path}")
            if line in old_lines:
                continue
            text = LINK.sub(" ", line)
            if "](" in text:
                raise ValueError(f"malformed link in {path}")
        blocks = Counter(reference_blocks(new)) - Counter(reference_blocks(old))
        # The full run checks explicit destinations above independently of
        # prose. Call out formatted paths without printing contributor text.
        if any(review_paths(block) for block in blocks):
            print(f"::warning file={path}::Review formatted paths in the changed guide. "
                  "Use a Markdown link for an unambiguous destination.")
        for block in blocks:
            for name in referenced_paths(block, roots, files):
                check_target(revision, files, path, name)
