"""Content digests binding a claim's `reviewed` record to its witness and mutant.

Each reviewed claim carries two SHA-256 digests (`witness` and `mutant`) bound
to the claim selector (`version`, `statement`, `assertion`, witness/mutant
selectors) and the exact code reviewed:

- Wire witness: the `.toml` witness file plus the assertion's evaluator branch
  and transitive helpers in `mqttiumd/conformance/wire_witness.py`.
- Native witness: the package `Cargo.toml` target binding (`package.name`,
  `autotests`, `[lib]` / `[[test]]` path), the selected `#[test]` function
  matched by exact Cargo module path, all non-test helpers in the enclosing
  test file or outermost `#[cfg(test)]` module, any transitively called sibling
  `#[test]` functions, and any referenced external `mod <name>;` / `include*!`
  files resolved under Rust's crate-root/module rules. Unresolvable bindings
  or dependencies fail closed (`None`).
- Diff mutant: the `.mutant` patch file.
- Runtime mutant: the core selection machinery of `mutant.rs` (mandatory;
  missing core items fail closed), the mutant's declaration, the transitive
  caller/callee closure of its items in `mutant.rs` (each with its full
  attribute stack and enclosing `#[cfg(...)]` attributes, including callees
  invoked from matched sites such as `with_alias`), and every
  `#[cfg(... feature = "mutants" ...)]` site and file-local gated helper
  (both callers and callees) with complete attribute stacks, enclosing
  `#[cfg(...)]` attributes, and enclosing function/match/controlling predicates.

All Rust scanning runs on a comment- and literal-masked copy of the source with
identical byte/character offsets (including escaped newlines inside strings) so
raw strings or comments cannot forge or hide items. Standard library only.
"""

from __future__ import annotations

import ast
import hashlib
import json
import re
import subprocess
import tomllib
from pathlib import Path

MUTANT_SOURCE = "mqttiumd/crates/mqttiumd/src/mutant.rs"
RUNTIME_SRC = "mqttiumd/crates/mqttiumd/src"
WIRE_EVALUATOR = "mqttiumd/conformance/wire_witness.py"

_VARIANT_DEF = re.compile(
    r'(?<![A-Za-z0-9_])([A-Z][A-Za-z0-9]*)\s*=>\s*"([a-z0-9-]+)"\s*,\s*"(?:\\[\s\S]|[^"\\])*"\s*;'
)
_FN_DEF = re.compile(r"(?<![A-Za-z0-9_])fn\s+([A-Za-z_][A-Za-z0-9_]*)\s*[(<]")
_CONST_STATIC_DEF = re.compile(
    r"(?<![A-Za-z0-9_])(?:const|static)\s+(?:mut\s+)?([A-Z0-9_]+)\s*:"
)
_MOD_BLOCK_DEF = re.compile(r"(?<![A-Za-z0-9_])mod\s+([A-Za-z_][A-Za-z0-9_]*)\s*\{")
_MOD_DECL = re.compile(r"(?<![A-Za-z0-9_])mod\s+([A-Za-z_][A-Za-z0-9_]*)\s*;")
_INCLUDE_MACRO = re.compile(r"\b(include|include_str|include_bytes)\s*!\s*([(\[{])")
_WORD_RE = re.compile(r"\b[A-Za-z_][A-Za-z0-9_]*\b")
_DIRECT_VARIANT_RE = re.compile(r"\bMutant\s*::\s*([A-Z][A-Za-z0-9]*)\b")
_MUTANT_CALL_RE = re.compile(r"\bmutant\s*::\s*([A-Za-z_][A-Za-z0-9_]*)\b")
_ANY_PATH_ATTR_RE = re.compile(r"^#\[\s*path\b")
_DECODE_PATH_ATTR_RE = re.compile(
    r'^#\[\s*path\s*=\s*(?:"([^"\\]*)"|r(#*)"([\s\S]*?)"\2)\s*\]\Z'
)
_MOD_MUTANT_PLUMBING_RE = re.compile(r"\bmod\s+mutant\s*;")
_USE_MUTANT_RE = re.compile(r"\buse\b[^;]*\b(?:mutant|Mutant)\b")

# `\\[\s\S]` handles Rust string line-continuations (`\` immediately before `\n`).
_RUST_LEX = re.compile(
    r"//[^\n]*"
    r"|/\*"
    r'|(?<![A-Za-z0-9_])(?:b|c)?r(#*)"'
    r'|(?<![A-Za-z0-9_])(?:b|c)?"(?:\\[\s\S]|[^"\\])*"'
    r"|(?<![A-Za-z0-9_])b?'(?:\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F_]+\}|[\s\S])|[^'\\])'"
)
_PUNCT_RE = re.compile(r"[{}()\[\];,]")
_DELIM_CLOSE = {"(": ")", "[": "]", "{": "}"}

# Core selection machinery of `mutant.rs`: mandatory in every runtime mutant
# digest (missing any of these fails closed).
_MUTANT_MANDATORY_CORE = frozenset({
    "VARIABLE",
    "active",
    "any_of",
    "named",
    "selected",
})
_MUTANT_CORE_ITEMS = _MUTANT_MANDATORY_CORE | frozenset({"ALL", "does", "name"})
_MUTANT_TEST_ITEMS = frozenset({
    "every_mutant_has_a_distinct_name_that_finds_it",
    "every_property_a_mutant_inserts_is_well_formed",
})


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _blank_preserving_newlines(segment: str) -> str:
    if "\n" not in segment:
        return " " * len(segment)
    return "\n".join(" " * len(line) for line in segment.split("\n"))


def mask_rust(text: str) -> str:
    """Replace comments and string/char literal interiors with spaces,
    preserving exact length and newline offsets."""
    out: list[str] = []
    length = len(text)
    pos = 0
    while pos < length:
        match = _RUST_LEX.search(text, pos)
        if match is None:
            out.append(text[pos:])
            break
        if match.start() > pos:
            out.append(text[pos : match.start()])
        token = match.group(0)
        if token == "/*":
            depth = 1
            end = match.end()
            while end < length and depth > 0:
                if text[end : end + 2] == "/*":
                    depth += 1
                    end += 2
                elif text[end : end + 2] == "*/":
                    depth -= 1
                    end += 2
                else:
                    end += 1
            out.append(_blank_preserving_newlines(text[match.start() : end]))
            pos = end
        elif match.group(1) is not None:
            hashes = match.group(1)
            closing = '"' + "#" * len(hashes)
            close_pos = text.find(closing, match.end())
            end = length if close_pos == -1 else close_pos + len(closing)
            out.append(_blank_preserving_newlines(text[match.start() : end]))
            pos = end
        else:
            out.append(_blank_preserving_newlines(token))
            pos = match.end()
    masked = "".join(out)
    assert len(masked) == len(text)
    return masked


_RUNTIME_MUTANT_NAMES_CACHE: dict[tuple[str, int, int], frozenset[str]] = {}


def runtime_mutant_names(root: Path) -> set[str]:
    """All runtime mutant names declared in `MUTANT_SOURCE` (shared with run.py)."""
    path = root / MUTANT_SOURCE
    try:
        st = path.stat()
    except OSError:
        return set()
    cache_key = (str(path), st.st_mtime_ns, st.st_size)
    cached = _RUNTIME_MUTANT_NAMES_CACHE.get(cache_key)
    if cached is not None:
        return set(cached)
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return set()
    masked = mask_rust(text)
    names: set[str] = set()
    for match in _VARIANT_DEF.finditer(text):
        if masked[match.start() : match.start() + len(match.group(1))].strip() == "":
            continue
        names.add(match.group(2))
    if len(_RUNTIME_MUTANT_NAMES_CACHE) > 64:
        _RUNTIME_MUTANT_NAMES_CACHE.clear()
    _RUNTIME_MUTANT_NAMES_CACHE[cache_key] = frozenset(names)
    return names


def _scan_punct(masked: str, start: int = 0):
    for match in _PUNCT_RE.finditer(masked, start):
        yield match.group(0), match.start()


def _matching_delim(masked: str, open_pos: int, open_ch: str, close_ch: str) -> int:
    depth = 0
    for ch, pos in _scan_punct(masked, open_pos):
        if ch == open_ch:
            depth += 1
        elif ch == close_ch:
            depth -= 1
            if depth == 0:
                return pos + 1
    raise ValueError(f"unclosed {open_ch!r} in Rust source")


def _extract_attributes(text: str, masked: str) -> list[tuple[int, int, str]]:
    """Every outer `#[...]` attribute as `(start, end, original_text)`."""
    attrs: list[tuple[int, int, str]] = []
    pos = 0
    length = len(masked)
    while pos < length:
        idx = masked.find("#[", pos)
        if idx == -1:
            break
        try:
            end = _matching_delim(masked, idx + 1, "[", "]")
        except ValueError:
            break
        attrs.append((idx, end, text[idx:end]))
        pos = end
    return attrs


def _attr_stack_before(
    attrs: list[tuple[int, int, str]],
    target_start: int,
    masked: str,
) -> list[tuple[int, int, str]]:
    """Contiguous outer attributes immediately preceding `target_start`."""
    stack: list[tuple[int, int, str]] = []
    cursor = target_start
    for attr in reversed(attrs):
        a_start, a_end, _ = attr
        if a_end > cursor:
            continue
        if masked[a_end:cursor].strip() == "":
            stack.append(attr)
            cursor = a_start
        elif a_end < cursor:
            break
    stack.reverse()
    return stack


def _is_cfg_attr(attr_text: str) -> bool:
    return bool(re.match(r"^#\[\s*cfg\s*\(", attr_text))


def _is_positive_mutants_cfg(attr_text: str) -> bool:
    if not _is_cfg_attr(attr_text):
        return False
    compact = re.sub(r"\s+", "", attr_text)
    if 'feature="mutants"' not in compact:
        return False
    return compact != '#[cfg(not(feature="mutants"))]'


def _is_test_attr(attr_text: str) -> bool:
    compact = re.sub(r"\s+", "", attr_text)
    return compact in ("#[test]", "#[core::prelude::v1::test]", "#[std::prelude::v1::test]")


def _is_cfg_test_attr(attr_text: str) -> bool:
    compact = re.sub(r"\s+", "", attr_text)
    return compact == "#[cfg(test)]"


def _extract_enclosing_cfg_scopes(
    text: str,
    masked: str,
    attrs: list[tuple[int, int, str]],
) -> list[tuple[int, int, str]]:
    """Every `#[cfg(...)]` attached to a braced item/block `(body_start, body_end, cfg_text)`."""
    scopes: list[tuple[int, int, str]] = []
    for _, a_end, a_text in attrs:
        if not _is_cfg_attr(a_text):
            continue
        paren = bracket = 0
        body_open = None
        for ch, tok_pos in _scan_punct(masked, a_end):
            if ch == "(":
                paren += 1
            elif ch == ")":
                paren -= 1
                if paren < 0:
                    break
            elif ch == "[":
                bracket += 1
            elif ch == "]":
                bracket -= 1
            elif ch == "{" and paren == 0 and bracket == 0:
                body_open = tok_pos
                break
            elif ch in (";", ",") and paren == 0 and bracket == 0:
                break
        if body_open is None:
            continue
        try:
            body_end = _matching_delim(masked, body_open, "{", "}")
        except ValueError:
            continue
        scopes.append((body_open, body_end, a_text))
    return scopes


def _index_brace_headers(text: str, masked: str) -> list[tuple[int, int, str]]:
    """Map every `{ ... }` block to its controlling header (enclosing `fn`,
    `if`/`else`, `match`, match arm `pat =>`, `while`, `for`, `loop`, `mod`, `impl`)."""
    blocks: list[tuple[int, int, str]] = []
    stack: list[int] = []
    for ch, pos in _scan_punct(masked):
        if ch == "{":
            stack.append(pos)
        elif ch == "}" and stack:
            open_pos = stack.pop()
            # Walk backward from `open_pos` to the nearest `;`, `{`, or `}` at the same
            # nesting level (stopping at the start of the enclosing statement/header).
            p = open_pos - 1
            paren = bracket = 0
            header_start = 0
            while p >= 0:
                c = masked[p]
                if c == ")":
                    paren += 1
                elif c == "(":
                    if paren == 0:
                        header_start = p + 1
                        break
                    paren -= 1
                elif c == "]":
                    bracket += 1
                elif c == "[":
                    if bracket == 0:
                        header_start = p + 1
                        break
                    bracket -= 1
                elif paren == 0 and bracket == 0 and c in ";{}":
                    header_start = p + 1
                    break
                p -= 1
            header = re.sub(r"\s+", " ", text[header_start:open_pos]).strip()
            blocks.append((open_pos, pos + 1, header))
    return blocks


def _item_start_with_qualifiers(masked: str, kw_pos: int, allow_fn_quals: bool = False) -> int:
    """Step backward from a `fn`/`mod`/`const`/`static` keyword across optional
    `const`/`async`/`unsafe` and `pub[(...)]` qualifiers."""
    pos = kw_pos
    if allow_fn_quals:
        while True:
            ws = pos
            while ws > 0 and masked[ws - 1].isspace():
                ws -= 1
            if ws == pos:
                break
            matched = False
            for qual in ("const", "async", "unsafe"):
                q_start = ws - len(qual)
                if (
                    q_start >= 0
                    and masked[q_start:ws] == qual
                    and (q_start == 0 or not (masked[q_start - 1].isalnum() or masked[q_start - 1] == "_"))
                ):
                    pos = q_start
                    matched = True
                    break
            if not matched:
                break
    ws = pos
    while ws > 0 and masked[ws - 1].isspace():
        ws -= 1
    if ws < pos:
        end = ws
        if end > 0 and masked[end - 1] == ")":
            open_p = masked.rfind("(", max(0, end - 64), end - 1)
            if open_p != -1 and ")" not in masked[open_p + 1 : end - 1]:
                end = open_p
        p_start = end - 3
        if (
            p_start >= 0
            and masked[p_start:end] == "pub"
            and (p_start == 0 or not (masked[p_start - 1].isalnum() or masked[p_start - 1] == "_"))
        ):
            pos = p_start
    return pos


def _extract_mod_blocks(
    text: str,
    masked: str,
    attrs: list[tuple[int, int, str]],
) -> list[tuple[str, int, int, list[tuple[int, int, str]]]]:
    """All inline `mod <name> { ... }` blocks with their attribute stacks."""
    mods: list[tuple[str, int, int, list[tuple[int, int, str]]]] = []
    for match in _MOD_BLOCK_DEF.finditer(masked):
        name = match.group(1)
        open_pos = match.end() - 1
        end = _matching_delim(masked, open_pos, "{", "}")
        item_start = _item_start_with_qualifiers(masked, match.start())
        stack = _attr_stack_before(attrs, item_start, masked)
        start = stack[0][0] if stack else item_start
        mods.append((name, start, end, stack))
    return mods


def _extract_test_spans(
    text: str,
    masked: str,
    attrs: list[tuple[int, int, str]],
    mods: list[tuple[str, int, int, list[tuple[int, int, str]]]],
) -> list[tuple[str, str, int, int]]:
    """All `#[test]` functions as `(short_name, in_file_qualified_path, start, end)`."""
    spans: list[tuple[str, str, int, int]] = []
    for match in _FN_DEF.finditer(masked):
        name = match.group(1)
        item_start = _item_start_with_qualifiers(masked, match.start(), allow_fn_quals=True)
        stack = _attr_stack_before(attrs, item_start, masked)
        if not any(_is_test_attr(a[2]) for a in stack):
            continue
        fn_pos = match.end() - 1
        paren = 0
        body_open = None
        for ch, pos in _scan_punct(masked, fn_pos):
            if ch == "(":
                paren += 1
            elif ch == ")":
                paren -= 1
            elif ch == "{" and paren == 0:
                body_open = pos
                break
            elif ch == ";" and paren == 0:
                break
        if body_open is None:
            continue
        end = _matching_delim(masked, body_open, "{", "}")
        start = stack[0][0] if stack else item_start
        enclosing = [m[0] for m in sorted(mods, key=lambda item: item[1]) if m[1] <= start and end <= m[2]]
        qualified = "::".join([*enclosing, name])
        spans.append((name, qualified, start, end))
    return spans


_RUST_TEST_CACHE: dict[tuple[str, int, int], frozenset[str]] = {}


def has_rust_test(path: Path, name: str) -> bool:
    """Whether Rust file `path` defines a `#[test]` function named `name`
    (parsed with comment/literal masking, with no fixed attribute-window limit)."""
    try:
        st = path.stat()
    except OSError:
        return False
    cache_key = (str(path), st.st_mtime_ns, st.st_size)
    names = _RUST_TEST_CACHE.get(cache_key)
    if names is None:
        try:
            text = path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            return False
        masked = mask_rust(text)
        attrs = _extract_attributes(text, masked)
        mods = _extract_mod_blocks(text, masked, attrs)
        spans = _extract_test_spans(text, masked, attrs, mods)
        names = frozenset(span[0] for span in spans)
        if len(_RUST_TEST_CACHE) > 256:
            _RUST_TEST_CACHE.clear()
        _RUST_TEST_CACHE[cache_key] = names
    return name in names


def _extract_items_with_attrs(
    text: str,
    masked: str,
    attrs: list[tuple[int, int, str]],
    enclosing_cfgs: list[tuple[int, int, str]],
) -> dict[str, list[tuple[str, str]]]:
    """Extract `fn`, `const`, `static` items as `name -> [(full_text_with_attrs_and_cfgs, masked_body)]`."""
    items: dict[str, list[tuple[str, str]]] = {}
    for match in _FN_DEF.finditer(masked):
        name = match.group(1)
        fn_pos = match.end() - 1
        paren = 0
        body_open = None
        for ch, pos in _scan_punct(masked, fn_pos):
            if ch == "(":
                paren += 1
            elif ch == ")":
                paren -= 1
            elif ch == "{" and paren == 0:
                body_open = pos
                break
            elif ch == ";" and paren == 0:
                break
        if body_open is None:
            continue
        end = _matching_delim(masked, body_open, "{", "}")
        item_start = _item_start_with_qualifiers(masked, match.start(), allow_fn_quals=True)
        stack = _attr_stack_before(attrs, item_start, masked)
        start = stack[0][0] if stack else item_start
        parents = [
            cfg_txt for sc_start, sc_end, cfg_txt in enclosing_cfgs if sc_start < start and end <= sc_end
        ]
        prefix = ("\n".join(parents) + "\n") if parents else ""
        items.setdefault(name, []).append((prefix + text[start:end], masked[start:end]))
    for match in _CONST_STATIC_DEF.finditer(masked):
        name = match.group(1)
        pos = match.end()
        brace = paren = bracket = 0
        end = None
        for ch, tok_pos in _scan_punct(masked, pos):
            if ch == "{":
                brace += 1
            elif ch == "}":
                brace -= 1
            elif ch == "(":
                paren += 1
            elif ch == ")":
                paren -= 1
            elif ch == "[":
                bracket += 1
            elif ch == "]":
                bracket -= 1
            elif ch == ";" and brace == 0 and paren == 0 and bracket == 0:
                end = tok_pos + 1
                break
        if end is None:
            continue
        item_start = _item_start_with_qualifiers(masked, match.start())
        stack = _attr_stack_before(attrs, item_start, masked)
        start = stack[0][0] if stack else item_start
        parents = [
            cfg_txt for sc_start, sc_end, cfg_txt in enclosing_cfgs if sc_start < start and end <= sc_end
        ]
        prefix = ("\n".join(parents) + "\n") if parents else ""
        items.setdefault(name, []).append((prefix + text[start:end], masked[start:end]))
    return items


def _extract_macro_def(text: str, masked: str, name: str) -> str:
    match = re.search(rf"(?<![A-Za-z0-9_])macro_rules!\s+{re.escape(name)}\s*\{{", masked)
    if not match:
        return ""
    end = _matching_delim(masked, match.end() - 1, "{", "}")
    return text[match.start() : end]


def _statement_end_after_attrs(masked: str, item_start: int) -> int:
    """End offset of the Rust statement/item/match-arm starting at `item_start`."""
    lead = masked[item_start:].lstrip()
    is_block_stmt = bool(
        re.match(
            r"(?:(?:pub(?:\([^)]*\))?\s+)?(?:const\s+|async\s+|unsafe\s+)*(?:fn|mod|impl|struct|enum|trait)\b|if\b|match\b|loop\b|while\b|for\b|unsafe\b|\{)",
            lead,
        )
    )
    brace = paren = bracket = 0
    saw_arrow = False
    for ch, tok_pos in _scan_punct(masked, item_start):
        if ch == "(":
            paren += 1
        elif ch == ")":
            paren -= 1
            if paren < 0:
                return tok_pos
        elif ch == "[":
            bracket += 1
        elif ch == "]":
            bracket -= 1
        elif ch == "{":
            if brace == 0 and paren == 0 and bracket == 0 and "=>" in masked[item_start:tok_pos]:
                saw_arrow = True
            brace += 1
        elif ch == "}":
            brace -= 1
            if brace < 0:
                return tok_pos
            if brace == 0 and paren == 0 and bracket == 0:
                tail = masked[tok_pos + 1 : tok_pos + 64].lstrip()
                if tail.startswith("else") and (len(tail) == 4 or not (tail[4].isalnum() or tail[4] == "_")):
                    continue
                if not is_block_stmt and not saw_arrow:
                    if tail.startswith("=>") or re.match(r"if\b", tail):
                        continue
                if re.match(r"(?:\||&&|\|\||\.[A-Za-z_])", tail):
                    continue
                return tok_pos + (2 if masked[tok_pos + 1 : tok_pos + 2] in (";", ",") else 1)
        elif ch in (";", ",") and brace == 0 and paren == 0 and bracket == 0:
            return tok_pos + 1
    return len(masked)


def _extract_cfg_mutants_sites(
    text: str,
    masked: str,
) -> list[tuple[int, int, str, str]]:
    """Every positive `#[cfg(... feature = "mutants" ...)]` site as
    `(start, end, full_site_with_attrs_cfgs_and_predicates, masked_body)`."""
    attrs = _extract_attributes(text, masked)
    if not any(_is_positive_mutants_cfg(a[2]) for a in attrs):
        return []
    enclosing_cfgs = _extract_enclosing_cfg_scopes(text, masked, attrs)
    brace_headers = _index_brace_headers(text, masked)
    sites: list[tuple[int, int, str, str]] = []
    seen_item_starts: set[int] = set()
    for a_start, a_end, a_text in attrs:
        if not _is_positive_mutants_cfg(a_text):
            continue
        cursor = a_end
        stack_end = a_end
        for other_start, other_end, _ in attrs:
            if other_start < cursor:
                continue
            if masked[cursor:other_start].strip() == "":
                cursor = other_end
                stack_end = other_end
            else:
                break
        if stack_end in seen_item_starts:
            continue
        seen_item_starts.add(stack_end)
        full_stack = _attr_stack_before(attrs, stack_end, masked)
        site_start = full_stack[0][0] if full_stack else a_start
        site_end = _statement_end_after_attrs(masked, stack_end)
        parents = [
            cfg_txt
            for sc_start, sc_end, cfg_txt in enclosing_cfgs
            if sc_start < site_start and site_end <= sc_end
        ]
        # Bind controlling predicates and enclosing function/match headers along the
        # ancestor brace chain so gating an existing mutation site (e.g. wrapping it
        # in `if packet.is_some() { ... }`) immediately changes its digest without
        # demoting on edits to unrelated sibling statements.
        ancestors = [
            hdr
            for b_open, b_end, hdr in sorted(brace_headers, key=lambda item: item[0])
            if b_open < site_start and site_end <= b_end and hdr
        ]
        raw_site = text[site_start:site_end]
        prefix_parts = []
        if parents:
            prefix_parts.append("CFGS:" + "\n".join(parents))
        if ancestors:
            prefix_parts.append("CTX:" + " > ".join(ancestors))
        header = ("\n".join(prefix_parts) + "\n") if prefix_parts else ""
        sites.append((site_start, site_end, header + raw_site, masked[site_start:site_end]))
    return sites


class FileSource:
    """Read repository files either from disk or from a git commit."""

    def __init__(self, root: Path, revision: str | None = None):
        self.root = root
        self.revision = revision
        self._git_files: list[str] | None = None
        self._git_blobs: dict[str, bytes | None] = {}

    def _list_git_tree(self, prefix: str) -> list[str]:
        if self._git_files is None:
            proc = subprocess.run(
                ["git", "ls-tree", "-r", "--name-only", self.revision, "--", "mqttiumd"],
                cwd=self.root,
                capture_output=True,
                text=True,
                check=False,
            )
            self._git_files = proc.stdout.splitlines() if proc.returncode == 0 else []
        return [p for p in self._git_files if p.startswith(prefix)]

    def read_bytes(self, relative: str) -> bytes | None:
        if self.revision is None:
            path = self.root / relative
            return path.read_bytes() if path.is_file() else None
        if relative not in self._git_blobs:
            proc = subprocess.run(
                ["git", "show", f"{self.revision}:{relative}"],
                cwd=self.root,
                capture_output=True,
                check=False,
            )
            self._git_blobs[relative] = proc.stdout if proc.returncode == 0 else None
        return self._git_blobs[relative]

    def read_text(self, relative: str) -> str | None:
        data = self.read_bytes(relative)
        return None if data is None else data.decode("utf-8")

    def list_rs_files(self, relative_dir: str) -> list[str]:
        if self.revision is None:
            base = self.root / relative_dir
            if not base.is_dir():
                return []
            return sorted(p.relative_to(self.root).as_posix() for p in base.rglob("*.rs"))
        prefix = relative_dir.rstrip("/") + "/"
        return sorted(p for p in self._list_git_tree(prefix) if p.endswith(".rs"))


def _canonical_witness_selector(claim: dict) -> str:
    witness = claim.get("witness", {})
    selector = {
        "version": claim.get("version"),
        "statement": claim.get("statement"),
        "assertion": claim.get("assertion"),
        "witness": {
            key: witness.get(key)
            for key in ("kind", "file", "scenario", "test", "package", "target", "path", "features")
            if key in witness
        },
    }
    return json.dumps(selector, sort_keys=True, separators=(",", ":"))


def _canonical_mutant_selector(claim: dict) -> str:
    selector = {
        "version": claim.get("version"),
        "statement": claim.get("statement"),
        "assertion": claim.get("assertion"),
        "mutant": claim.get("mutant"),
    }
    return json.dumps(selector, sort_keys=True, separators=(",", ":"))


def _extract_wire_evaluator_slices(wire_py_text: str) -> dict[str, str]:
    """Parse `wire_witness.py` via stdlib `ast` and map each assertion `check`
    name to its evaluator branch plus transitively called helpers in `wire_witness.py`."""
    tree = ast.parse(wire_py_text)
    funcs: dict[str, ast.FunctionDef] = {}
    check_fields_entries: dict[str, str] = {}
    rules_src = ""
    for node in tree.body:
        if isinstance(node, ast.FunctionDef):
            funcs[node.name] = node
        elif isinstance(node, ast.Assign):
            targets = [t.id for t in node.targets if isinstance(t, ast.Name)]
            if "RULES" in targets:
                rules_src = ast.get_source_segment(wire_py_text, node) or ""
            elif "CHECK_FIELDS" in targets and isinstance(node.value, ast.Dict):
                for k_node, v_node in zip(node.value.keys, node.value.values):
                    if isinstance(k_node, ast.Constant) and isinstance(k_node.value, str):
                        check_fields_entries[k_node.value] = (
                            ast.get_source_segment(wire_py_text, v_node) or ""
                        )
    evaluate_fn = funcs.get("evaluate")
    if evaluate_fn is None:
        return {}

    def _helper_closure(root_node: ast.AST, check_name: str) -> list[str]:
        called: set[str] = set()
        queue = [root_node]
        while queue:
            cur = queue.pop()
            for sub in ast.walk(cur):
                if isinstance(sub, ast.Call) and isinstance(sub.func, ast.Name):
                    fname = sub.func.id
                    if fname in funcs and fname != "evaluate" and fname not in called:
                        called.add(fname)
                        queue.append(funcs[fname])
        out: list[str] = []
        if check_name in check_fields_entries:
            out.append(f"CHECK_FIELDS[{check_name!r}]={check_fields_entries[check_name]}")
        if check_name == "outbound-aliases" and rules_src:
            out.append(rules_src)
        for fname in sorted(called):
            seg = ast.get_source_segment(wire_py_text, funcs[fname])
            if seg:
                out.append(seg)
        return out

    branches: dict[str, str] = {}
    fallback_stmts: list[ast.stmt] = []
    prelude_stmts: list[ast.stmt] = []
    seen_check_if = False
    for stmt in evaluate_fn.body:
        matched_check = None
        if (
            isinstance(stmt, ast.If)
            and isinstance(stmt.test, ast.Compare)
            and len(stmt.test.ops) == 1
            and isinstance(stmt.test.ops[0], ast.Eq)
            and len(stmt.test.comparators) == 1
            and isinstance(stmt.test.comparators[0], ast.Constant)
            and isinstance(stmt.test.comparators[0].value, str)
            and isinstance(stmt.test.left, ast.Attribute)
            and stmt.test.left.attr == "check"
        ):
            matched_check = stmt.test.comparators[0].value
        if matched_check is not None:
            seen_check_if = True
            seg = ast.get_source_segment(wire_py_text, stmt) or ""
            prelude = "\n".join(ast.get_source_segment(wire_py_text, s) or "" for s in prelude_stmts)
            helpers = "\n---\n".join(_helper_closure(stmt, matched_check))
            branches[matched_check] = "\n===\n".join([prelude, seg, helpers])
        elif not seen_check_if:
            prelude_stmts.append(stmt)
        else:
            fallback_stmts.append(stmt)
    if fallback_stmts:
        prelude = "\n".join(ast.get_source_segment(wire_py_text, s) or "" for s in prelude_stmts)
        fb_src = "\n".join(ast.get_source_segment(wire_py_text, s) or "" for s in fallback_stmts)
        fake_mod = ast.Module(body=fallback_stmts, type_ignores=[])
        helpers = "\n---\n".join(_helper_closure(fake_mod, "outbound-aliases"))
        branches["outbound-aliases"] = "\n===\n".join([prelude, fb_src, helpers])
    return branches


def _verify_cargo_target_binding(
    source: FileSource,
    relative: str,
    package: str | None,
    target: str | None,
) -> tuple[str | None, str | None]:
    """Verify `relative` against its Cargo package manifest (`Cargo.toml`).

    Returns `(module_prefix, manifest_binding_fingerprint)` or `(None, None)`
    when the target is redirected elsewhere or unsupported (fail closed).
    """
    parts = Path(relative).parts
    # Find enclosing crate directory containing Cargo.toml.
    crate_dir: Path | None = None
    for idx in range(len(parts) - 1, 0, -1):
        cand = Path(*parts[:idx])
        if source.read_bytes((cand / "Cargo.toml").as_posix()) is not None:
            crate_dir = cand
            break
    if crate_dir is None:
        # Synthetic minimal fixtures without Cargo.toml fall back cleanly only when
        # no package is asserted.
        if package is not None:
            return None, None
        return _file_cargo_module_prefix_fallback(relative, target), ""

    manifest_raw = source.read_text((crate_dir / "Cargo.toml").as_posix())
    if manifest_raw is None:
        return None, None
    try:
        manifest = tomllib.loads(manifest_raw)
    except tomllib.TOMLDecodeError:
        return None, None

    pkg_table = manifest.get("package")
    if not isinstance(pkg_table, dict) or not isinstance(pkg_table.get("name"), str):
        return None, None
    pkg_name = pkg_table["name"]
    if package is not None and pkg_name != package:
        return None, None

    rel_in_crate = Path(relative).relative_to(crate_dir).as_posix()
    rel_parts = Path(rel_in_crate).parts
    autotests = pkg_table.get("autotests", True)
    lib_table = manifest.get("lib") if isinstance(manifest.get("lib"), dict) else {}
    test_entries = manifest.get("test") if isinstance(manifest.get("test"), list) else []

    if target == "lib" or (target is None and rel_parts and rel_parts[0] == "src"):
        lib_path = lib_table.get("path", "src/lib.rs")
        if not isinstance(lib_path, str):
            return None, None
        lib_dir = Path(lib_path).parent.as_posix()
        if rel_in_crate == lib_path:
            prefix = ""
        elif rel_in_crate.startswith(lib_dir + "/") and rel_in_crate.endswith(".rs"):
            sub = Path(rel_in_crate).relative_to(lib_dir).parts
            mod_parts = list(sub[:-1]) + ([] if sub[-1] == "mod.rs" else [sub[-1][:-3]])
            prefix = "::".join(mod_parts)
        else:
            return None, None
        binding = json.dumps({"package": pkg_name, "target": "lib", "lib": lib_table}, sort_keys=True)
        return prefix, binding

    if target is not None:
        matching_tests = [t for t in test_entries if isinstance(t, dict) and t.get("name") == target]
        if len(matching_tests) > 1:
            return None, None
        if len(matching_tests) == 1:
            entry = matching_tests[0]
            declared_path = entry.get("path")
            if declared_path is None:
                # Default Cargo path for named [[test]] without explicit `path`.
                expected_paths = (f"tests/{target}.rs", f"tests/{target}/main.rs")
            elif isinstance(declared_path, str):
                expected_paths = (Path(declared_path).as_posix(),)
            else:
                return None, None
            if rel_in_crate not in expected_paths:
                return None, None
            binding = json.dumps({"package": pkg_name, "target": target, "test": entry}, sort_keys=True)
            return "", binding
        # No explicit [[test]] entry: Cargo discovers tests/<target>.rs or tests/<target>/main.rs iff autotests != false.
        if not autotests:
            return None, None
        if rel_in_crate in (f"tests/{target}.rs", f"tests/{target}/main.rs"):
            binding = json.dumps({"package": pkg_name, "target": target, "autotests": autotests}, sort_keys=True)
            return "", binding
        return None, None

    return _file_cargo_module_prefix_fallback(relative, target), json.dumps({"package": pkg_name}, sort_keys=True)


def _file_cargo_module_prefix_fallback(relative: str, target: str | None) -> str | None:
    parts = Path(relative).parts
    if "tests" in parts:
        idx = parts.index("tests")
        rest = parts[idx + 1 :]
        if len(rest) == 1 and rest[0].endswith(".rs"):
            stem = rest[0][:-3]
            return "" if (target is None or target == stem) else None
    if "src" in parts:
        idx = parts.index("src")
        rest = parts[idx + 1 :]
        if not rest or not rest[-1].endswith(".rs"):
            return None
        if rest in (("lib.rs",), ("main.rs",)):
            return ""
        mod_parts = list(rest[:-1]) + ([] if rest[-1] == "mod.rs" else [rest[-1][:-3]])
        return "::".join(mod_parts)
    return ""


def _is_crate_root_or_mod_rs(relative: str) -> bool:
    path = Path(relative)
    if path.name in ("lib.rs", "main.rs", "mod.rs"):
        return True
    parts = path.parts
    if "tests" in parts:
        idx = parts.index("tests")
        if len(parts) == idx + 2 and path.suffix == ".rs":
            return True
    return False


def _resolve_mod_file(
    source: FileSource,
    current_rel: str,
    inline_mods: list[str],
    mod_name: str,
    path_attr: str | None,
) -> str | None:
    """Resolve `mod <mod_name>;` according to Rust's crate-root / module rules."""
    current = Path(current_rel)
    base_dir = current.parent
    if not _is_crate_root_or_mod_rs(current_rel):
        base_dir = base_dir / current.stem
    for inline in inline_mods:
        base_dir = base_dir / inline

    if path_attr is not None:
        rel_dir = current.parent if not inline_mods else base_dir
        candidate = (rel_dir / path_attr).as_posix()
        return candidate if source.read_bytes(candidate) is not None else None

    for candidate in (
        (base_dir / f"{mod_name}.rs").as_posix(),
        (base_dir / mod_name / "mod.rs").as_posix(),
    ):
        if source.read_bytes(candidate) is not None:
            return candidate
    return None


def _decode_path_attribute(attr_text: str) -> tuple[bool, str | None]:
    """Return `(is_path_attr, decoded_path)`. If `is_path_attr` is True and
    `decoded_path` is None, the attribute is unsupported and caller must fail closed."""
    stripped = attr_text.strip()
    if not _ANY_PATH_ATTR_RE.match(stripped):
        return False, None
    match = _DECODE_PATH_ATTR_RE.match(stripped)
    if not match:
        return True, None
    return True, match.group(1) if match.group(1) is not None else match.group(3)


def _collect_external_deps(
    source: FileSource,
    current_rel: str,
    text: str,
    masked: str,
    visited_bytes: set[str],
    visited_rust: set[str],
    collected: list[tuple[str, bytes, bool]],
) -> bool:
    """Resolve `mod <name>;` and `include*!` in `masked`. Tracks content
    collection (`visited_bytes`) and Rust dependency traversal (`visited_rust`)
    separately so `include_str!("x.rs")` followed by `include!("x.rs")` still
    traverses `x.rs`. Each collected tuple is `(path, bytes, is_rust_code)`."""
    mod_matches = list(_MOD_DECL.finditer(masked)) if "mod" in masked else []
    if mod_matches:
        attrs = _extract_attributes(text, masked)
        mods = _extract_mod_blocks(text, masked, attrs)
        for match in mod_matches:
            mod_name = match.group(1)
            decl_pos = _item_start_with_qualifiers(masked, match.start())
            stack = _attr_stack_before(attrs, decl_pos, masked)
            path_attr = None
            for _, _, a_text in stack:
                is_path, decoded = _decode_path_attribute(a_text)
                if is_path:
                    if decoded is None:
                        return False
                    path_attr = decoded
            inline_mods = [
                m[0] for m in sorted(mods, key=lambda item: item[1]) if m[1] < decl_pos < m[2]
            ]
            target = _resolve_mod_file(source, current_rel, inline_mods, mod_name, path_attr)
            if target is None:
                return False
            raw = source.read_bytes(target)
            if raw is None:
                return False
            if target not in visited_bytes:
                visited_bytes.add(target)
                collected.append((target, raw, True))
            if target not in visited_rust:
                visited_rust.add(target)
                dep_text = raw.decode("utf-8")
                dep_masked = mask_rust(dep_text)
                if not _collect_external_deps(
                    source, target, dep_text, dep_masked, visited_bytes, visited_rust, collected
                ):
                    return False
    include_matches = list(_INCLUDE_MACRO.finditer(masked)) if "include" in masked else []
    for match in include_matches:
        macro_name = match.group(1)
        open_ch = match.group(2)
        close_ch = _DELIM_CLOSE[open_ch]
        open_pos = match.end() - 1
        try:
            close_pos = _matching_delim(masked, open_pos, open_ch, close_ch)
        except ValueError:
            return False
        arg = text[open_pos + 1 : close_pos - 1].strip()
        lit = re.fullmatch(r'(?:"([^"\\]*)"|r(#*)"([\s\S]*?)"\2)', arg)
        if not lit:
            return False
        rel_arg = lit.group(1) if lit.group(1) is not None else lit.group(3)
        target = (Path(current_rel).parent / rel_arg).as_posix()
        raw = source.read_bytes(target)
        if raw is None:
            return False
        is_rust_include = macro_name == "include"
        if target not in visited_bytes:
            visited_bytes.add(target)
            collected.append((target, raw, is_rust_include))
        elif is_rust_include:
            # Upgrade an earlier include_str!/include_bytes! entry to Rust code too.
            for idx, (p, b, r_flag) in enumerate(collected):
                if p == target and not r_flag:
                    collected[idx] = (p, b, True)
                    break
        if is_rust_include and target not in visited_rust:
            visited_rust.add(target)
            dep_text = raw.decode("utf-8")
            dep_masked = mask_rust(dep_text)
            if not _collect_external_deps(
                source, target, dep_text, dep_masked, visited_bytes, visited_rust, collected
            ):
                return False
    return True


def _extract_file_items_indexed(
    text: str,
    masked: str,
    attrs: list[tuple[int, int, str]],
) -> dict[str, list[tuple[str, set[str], int, int]]]:
    """Index all `fn`/`const`/`static` items in a Rust file once:
    `name -> [(raw_text, body_words, start, end)]`."""
    items: dict[str, list[tuple[str, set[str], int, int]]] = {}
    for match in _FN_DEF.finditer(masked):
        name = match.group(1)
        fn_pos = match.end() - 1
        paren = 0
        body_open = None
        for ch, pos in _scan_punct(masked, fn_pos):
            if ch == "(":
                paren += 1
            elif ch == ")":
                paren -= 1
            elif ch == "{" and paren == 0:
                body_open = pos
                break
            elif ch == ";" and paren == 0:
                break
        if body_open is None:
            continue
        end = _matching_delim(masked, body_open, "{", "}")
        item_start = _item_start_with_qualifiers(masked, match.start(), allow_fn_quals=True)
        stack = _attr_stack_before(attrs, item_start, masked)
        start = stack[0][0] if stack else item_start
        items.setdefault(name, []).append((text[start:end], set(_WORD_RE.findall(masked[start:end])), start, end))
    for match in _CONST_STATIC_DEF.finditer(masked):
        name = match.group(1)
        pos = match.end()
        brace = paren = bracket = 0
        end = None
        for ch, tok_pos in _scan_punct(masked, pos):
            if ch == "{":
                brace += 1
            elif ch == "}":
                brace -= 1
            elif ch == "(":
                paren += 1
            elif ch == ")":
                paren -= 1
            elif ch == "[":
                bracket += 1
            elif ch == "]":
                bracket -= 1
            elif ch == ";" and brace == 0 and paren == 0 and bracket == 0:
                end = tok_pos + 1
                break
        if end is None:
            continue
        item_start = _item_start_with_qualifiers(masked, match.start())
        stack = _attr_stack_before(attrs, item_start, masked)
        start = stack[0][0] if stack else item_start
        items.setdefault(name, []).append((text[start:end], set(_WORD_RE.findall(masked[start:end])), start, end))
    return items


def _extract_reachable_text(
    target_text: str,
    target_masked: str,
    file_items: dict[str, list[tuple[str, set[str], int, int]]],
    scope_start: int,
    scope_end: int,
    external: list[tuple[str, bytes, bool]],
) -> str:
    """Text of the selected test plus all helper items transitively referenced by
    it inside `[scope_start, scope_end]` and external Rust modules (excludes
    uncalled helpers in both main and external modules and non-Rust fixture data)."""
    combined: dict[str, list[tuple[str, set[str]]]] = {}
    for name, entries in file_items.items():
        scoped = [(raw, words) for raw, words, st, en in entries if st >= scope_start and en <= scope_end]
        if scoped:
            combined[name] = scoped
    for _, raw_dep, is_rust in external:
        if not is_rust:
            continue
        dep_text = raw_dep.decode("utf-8", errors="replace")
        dep_masked = mask_rust(dep_text)
        dep_attrs = _extract_attributes(dep_text, dep_masked)
        dep_items = _extract_file_items_indexed(dep_text, dep_masked, dep_attrs)
        for name, entries in dep_items.items():
            combined.setdefault(name, []).extend((raw, words) for raw, words, _, _ in entries)

    reached_names: set[str] = set()
    frontier_words = set(_WORD_RE.findall(target_masked))
    changed = True
    while changed:
        changed = False
        for name, entries in combined.items():
            if name in reached_names or name not in frontier_words:
                continue
            reached_names.add(name)
            for _, words in entries:
                frontier_words.update(words)
            changed = True

    parts = [target_text]
    for name in sorted(reached_names):
        for raw_body, _ in combined[name]:
            parts.append(raw_body)
    return "\n".join(parts)


class DigestIndex:
    """Cached witness and mutant content digests for one checkout or git commit."""

    def __init__(self, root: Path, revision: str | None = None):
        self.root = root
        self.revision = revision
        self.source = FileSource(root, revision)
        self._native_cache: dict[
            str,
            tuple[
                str,
                str,
                list[tuple[str, int, int, list[tuple[int, int, str]]]],
                list[tuple[str, str, int, int]],
                dict[str, list[tuple[str, set[str], int, int]]],
            ],
        ] = {}
        self._bound_cache: dict[
            tuple[str, str, str | None, str | None, str | None],
            tuple[
                str,
                str,
                str,
                dict[str, list[tuple[str, set[str], int, int]]],
                int,
                int,
                list[tuple[str, bytes, bool]],
                str,
            ]
            | None,
        ] = {}
        self._wire_eval_slices: dict[str, str] | None = None
        self._runtime_loaded = False
        self._core_valid = False
        self._core_infra_text = ""
        self._variant_decls: dict[str, tuple[str, str]] = {}
        self._mutant_items: dict[str, list[tuple[str, str]]] = {}
        self._item_words: dict[str, set[str]] = {}
        self._cfg_sites: list[tuple[str, str, set[str], set[str], set[str]]] = []
        self._cfg_helper_fns: dict[tuple[str, str], tuple[str, set[str], set[str]]] = {}
        self._runtime_digests: dict[str, str | None] = {}

    def _get_wire_evaluator_slices(self) -> dict[str, str]:
        if self._wire_eval_slices is None:
            py_text = self.source.read_text(WIRE_EVALUATOR)
            self._wire_eval_slices = _extract_wire_evaluator_slices(py_text) if py_text else {}
        return self._wire_eval_slices

    def _load_runtime_mutants(self) -> None:
        if self._runtime_loaded:
            return
        self._runtime_loaded = True
        text = self.source.read_text(MUTANT_SOURCE)
        if text is None:
            return
        masked = mask_rust(text)
        for match in _VARIANT_DEF.finditer(text):
            if masked[match.start() : match.start() + len(match.group(1))].strip() == "":
                continue
            variant, name = match.group(1), match.group(2)
            self._variant_decls[name] = (variant, match.group(0).strip())
        attrs = _extract_attributes(text, masked)
        enclosing_cfgs = _extract_enclosing_cfg_scopes(text, masked, attrs)
        self._mutant_items = _extract_items_with_attrs(text, masked, attrs, enclosing_cfgs)

        for item, entries in self._mutant_items.items():
            if item in _MUTANT_TEST_ITEMS:
                continue
            words: set[str] = set()
            for _, m_body in entries:
                words.update(_WORD_RE.findall(m_body))
            self._item_words[item] = words

        macro_text = _extract_macro_def(text, masked, "mutants")
        if not macro_text or not _MUTANT_MANDATORY_CORE.issubset(self._mutant_items):
            self._core_valid = False
            return

        # Expand core selection machinery transitively over its callees/statics (e.g. SELECTED).
        core_reached = set(_MUTANT_CORE_ITEMS & set(self._mutant_items))
        changed = True
        while changed:
            changed = False
            for item in list(core_reached):
                for dep in self._item_words.get(item, set()) & set(self._item_words):
                    if dep not in core_reached:
                        core_reached.add(dep)
                        changed = True
        core_parts = [macro_text]
        for core_name in sorted(core_reached):
            core_parts.append("\n".join(raw for raw, _ in self._mutant_items[core_name]))
        self._core_infra_text = "\n---\n".join(core_parts)

        known_variants = {v for v, _ in self._variant_decls.values()}
        known_mutant_syms = set(self._mutant_items)

        for rel in self.source.list_rs_files(RUNTIME_SRC):
            if rel == MUTANT_SOURCE:
                continue
            file_text = self.source.read_text(rel)
            if file_text is None or "mutants" not in file_text:
                continue
            file_masked = mask_rust(file_text)
            for _, _, full_site, site_masked in _extract_cfg_mutants_sites(file_text, file_masked):
                # Reject `use ... mutant ...` / aliased Mutant imports inside gated sites (fail closed).
                if _USE_MUTANT_RE.search(site_masked):
                    self._core_valid = False
                    return
                direct_variants = set(_DIRECT_VARIANT_RE.findall(site_masked))
                called_mutant_syms = set(_MUTANT_CALL_RE.findall(site_masked)) - {"Mutant"}
                site_words = set(_WORD_RE.findall(site_masked))
                # Any direct Mutant::X must name a known variant; any bare `Mutant` reference
                # without `Mutant::Known` or `mod mutant;` fails closed.
                if not direct_variants.issubset(known_variants):
                    self._core_valid = False
                    return
                if not called_mutant_syms.issubset(known_mutant_syms):
                    self._core_valid = False
                    return
                if "Mutant" in site_words and not direct_variants and not _MOD_MUTANT_PLUMBING_RE.search(site_masked):
                    self._core_valid = False
                    return
                self._cfg_sites.append((rel, full_site, direct_variants, called_mutant_syms, site_words))
                fn_match = _FN_DEF.search(site_masked)
                if fn_match:
                    self._cfg_helper_fns[(rel, fn_match.group(1))] = (
                        full_site,
                        called_mutant_syms,
                        site_words,
                    )

        self._core_valid = True

    def _bound_native_parts(
        self, claim: dict
    ) -> tuple[str, str, str, dict[str, list[tuple[str, set[str], int, int]]], int, int, list[tuple[str, bytes, bool]], str] | None:
        """Return `(bound_text, target_text, target_masked, file_items, scope_start, scope_end, external, cargo_binding)` or `None`."""
        witness = claim.get("witness")
        if not isinstance(witness, dict) or not isinstance(witness.get("file"), str):
            return None
        rel = witness["file"]
        test = witness.get("test")
        if not isinstance(test, str) or not test:
            return None
        cache_key = (
            rel,
            test,
            witness.get("path") if isinstance(witness.get("path"), str) else None,
            witness.get("package") if isinstance(witness.get("package"), str) else None,
            witness.get("target") if isinstance(witness.get("target"), str) else None,
        )
        if cache_key in self._bound_cache:
            return self._bound_cache[cache_key]
        result = self._compute_bound_native_parts(witness, rel, test)
        self._bound_cache[cache_key] = result
        return result

    def _compute_bound_native_parts(
        self, witness: dict, rel: str, test: str
    ) -> tuple[str, str, str, dict[str, list[tuple[str, set[str], int, int]]], int, int, list[tuple[str, bytes, bool]], str] | None:
        if not rel.endswith(".rs"):
            raw = self.source.read_bytes(rel)
            if raw is None:
                return None
            decoded = raw.decode("utf-8")
            return decoded, decoded, decoded, {}, 0, len(decoded), [], ""

        file_prefix, cargo_binding = _verify_cargo_target_binding(
            self.source,
            rel,
            witness.get("package") if isinstance(witness.get("package"), str) else None,
            witness.get("target") if isinstance(witness.get("target"), str) else None,
        )
        if file_prefix is None or cargo_binding is None:
            return None

        cached = self._native_cache.get(rel)
        if cached is None:
            text = self.source.read_text(rel)
            if text is None:
                return None
            masked = mask_rust(text)
            attrs = _extract_attributes(text, masked)
            mods = _extract_mod_blocks(text, masked, attrs)
            spans = _extract_test_spans(text, masked, attrs, mods)
            file_items = _extract_file_items_indexed(text, masked, attrs)
            cached = (text, masked, mods, spans, file_items)
            self._native_cache[rel] = cached
        text, masked, mods, spans, file_items = cached

        qualified_hint = witness.get("path") if isinstance(witness.get("path"), str) else None
        matching = [span for span in spans if span[0] == test]
        if qualified_hint is not None:
            exact_matches = []
            for span in matching:
                full_path = f"{file_prefix}::{span[1]}" if file_prefix else span[1]
                if full_path == qualified_hint:
                    exact_matches.append(span)
            matching = exact_matches
        if len(matching) != 1:
            return None
        target = matching[0]
        _, _, target_start, target_end = target

        scope_start, scope_end = 0, len(text)
        cfg_test_mods = [
            (m_start, m_end)
            for _, m_start, m_end, m_stack in mods
            if any(_is_cfg_test_attr(a[2]) for a in m_stack) and m_start <= target_start and target_end <= m_end
        ]
        if cfg_test_mods:
            scope_start, scope_end = min(cfg_test_mods, key=lambda item: item[0])

        in_scope = [
            span
            for span in sorted(spans, key=lambda item: item[2])
            if span[3] > scope_start and span[2] < scope_end
        ]
        kept_indices = {idx for idx, span in enumerate(in_scope) if span == target}
        non_test_masked_parts: list[str] = []
        cursor = scope_start
        for span in in_scope:
            if span[2] > cursor:
                non_test_masked_parts.append(masked[cursor : span[2]])
            cursor = max(cursor, span[3])
        if cursor < scope_end:
            non_test_masked_parts.append(masked[cursor:scope_end])

        referenced_words = set(_WORD_RE.findall("".join(non_test_masked_parts)))
        for idx in kept_indices:
            referenced_words.update(_WORD_RE.findall(masked[in_scope[idx][2] : in_scope[idx][3]]))
        changed = True
        while changed:
            changed = False
            for idx, span in enumerate(in_scope):
                if idx not in kept_indices and span[0] in referenced_words:
                    kept_indices.add(idx)
                    referenced_words.update(_WORD_RE.findall(masked[span[2] : span[3]]))
                    changed = True

        parts: list[str] = []
        masked_parts: list[str] = []
        cursor = scope_start
        for idx, span in enumerate(in_scope):
            if idx in kept_indices:
                continue
            if span[2] > cursor:
                parts.append(text[cursor : span[2]])
                masked_parts.append(masked[cursor : span[2]])
            cursor = max(cursor, span[3])
        if cursor < scope_end:
            parts.append(text[cursor:scope_end])
            masked_parts.append(masked[cursor:scope_end])

        bound_text = "".join(parts)
        bound_masked = "".join(masked_parts)
        external: list[tuple[str, bytes, bool]] = []
        if not _collect_external_deps(
            self.source, rel, bound_text, bound_masked, {rel}, {rel}, external
        ):
            return None
        external.sort(key=lambda item: item[0])
        return (
            bound_text,
            text[target_start:target_end],
            masked[target_start:target_end],
            file_items,
            scope_start,
            scope_end,
            external,
            cargo_binding,
        )

    def witness_reachable_text(self, claim: dict) -> str | None:
        """Text of the selected test plus helpers transitively referenced from it."""
        witness = claim.get("witness")
        if not isinstance(witness, dict) or witness.get("kind") != "native":
            return None
        bound = self._bound_native_parts(claim)
        if bound is None:
            return None
        _, target_text, target_masked, file_items, scope_start, scope_end, external, _ = bound
        return _extract_reachable_text(
            target_text, target_masked, file_items, scope_start, scope_end, external
        )

    def witness_digest(self, claim: dict) -> str | None:
        witness = claim.get("witness")
        if not isinstance(witness, dict) or not isinstance(witness.get("file"), str):
            return None
        selector = _canonical_witness_selector(claim)
        kind = witness.get("kind")
        if kind == "wire":
            raw = self.source.read_bytes(witness["file"])
            if raw is None:
                return None
            try:
                parsed = tomllib.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, tomllib.TOMLDecodeError):
                return None
            assertion_name = claim.get("assertion")
            check_name = None
            for entry in parsed.get("assertion", []):
                if isinstance(entry, dict) and entry.get("name") == assertion_name:
                    check_name = entry.get("check")
                    break
            if not isinstance(check_name, str):
                return None
            eval_slice = self._get_wire_evaluator_slices().get(check_name)
            if eval_slice is None:
                return None
            return sha256_bytes(
                b"wire-witness-v3\0"
                + selector.encode("utf-8")
                + b"\0"
                + raw
                + b"\0eval:"
                + eval_slice.encode("utf-8")
            )
        if kind != "native":
            return None
        bound = self._bound_native_parts(claim)
        if bound is None:
            return None
        bound_text, _, _, _, _, _, external, cargo_binding = bound
        hasher = hashlib.sha256()
        hasher.update(b"native-witness-v3\0")
        hasher.update(selector.encode("utf-8"))
        hasher.update(b"\0cargo:")
        hasher.update(cargo_binding.encode("utf-8"))
        hasher.update(b"\0")
        hasher.update(bound_text.encode("utf-8"))
        for dep_path, dep_bytes, _ in external:
            hasher.update(b"\0dep:")
            hasher.update(dep_path.encode("utf-8"))
            hasher.update(b"\0")
            hasher.update(dep_bytes)
        return hasher.hexdigest()

    def _runtime_code_digest(self, name: str) -> str | None:
        if name in self._runtime_digests:
            return self._runtime_digests[name]
        self._load_runtime_mutants()
        if not self._core_valid:
            self._runtime_digests[name] = None
            return None
        entry = self._variant_decls.get(name)
        if entry is None:
            self._runtime_digests[name] = None
            return None
        variant, decl = entry
        non_core_items = set(self._item_words) - _MUTANT_CORE_ITEMS

        reached: set[str] = {
            item for item in non_core_items if variant in self._item_words[item]
        }
        matched_site_indices: set[int] = set()
        matched_local_helpers: set[tuple[str, str]] = set()

        changed = True
        while changed:
            changed = False
            for item in non_core_items:
                words = self._item_words[item]
                if item not in reached and not reached.isdisjoint(words):
                    reached.add(item)
                    changed = True
            for item in list(reached):
                for callee in self._item_words[item] & non_core_items:
                    if callee not in reached:
                        reached.add(callee)
                        changed = True
            local_names_by_file: dict[str, set[str]] = {}
            for h_rel, h_name in matched_local_helpers:
                local_names_by_file.setdefault(h_rel, set()).add(h_name)
            for idx, (rel, _, direct_variants, called_syms, site_words) in enumerate(self._cfg_sites):
                if idx in matched_site_indices:
                    continue
                calls_matched_local = not site_words.isdisjoint(local_names_by_file.get(rel, set()))
                if variant in direct_variants or not reached.isdisjoint(called_syms) or calls_matched_local:
                    matched_site_indices.add(idx)
                    changed = True
                    for sym in called_syms & non_core_items:
                        if sym not in reached:
                            reached.add(sym)
                    for (h_rel, h_name), (_, h_mut_syms, _) in self._cfg_helper_fns.items():
                        if h_rel == rel and h_name in site_words and (h_rel, h_name) not in matched_local_helpers:
                            matched_local_helpers.add((h_rel, h_name))
                            for sym in h_mut_syms & non_core_items:
                                if sym not in reached:
                                    reached.add(sym)
            for h_rel, h_name in list(matched_local_helpers):
                _, _, h_words = self._cfg_helper_fns[(h_rel, h_name)]
                for (other_rel, other_name), (_, o_mut_syms, o_words) in self._cfg_helper_fns.items():
                    if other_rel != h_rel or (other_rel, other_name) in matched_local_helpers:
                        continue
                    if other_name in h_words or h_name in o_words:
                        matched_local_helpers.add((other_rel, other_name))
                        changed = True
                        for sym in o_mut_syms & non_core_items:
                            if sym not in reached:
                                reached.add(sym)

        if not matched_site_indices:
            self._runtime_digests[name] = None
            return None

        helpers = [
            f"{sym}\n" + "\n".join(raw for raw, _ in self._mutant_items[sym])
            for sym in sorted(reached)
        ]
        sites = [
            f"{self._cfg_sites[idx][0]}\n{self._cfg_sites[idx][1]}"
            for idx in sorted(matched_site_indices)
        ]
        local_helpers = [
            f"{h_rel}:{h_name}\n{self._cfg_helper_fns[(h_rel, h_name)][0]}"
            for h_rel, h_name in sorted(matched_local_helpers)
        ]
        payload = "\0".join([
            "runtime-code-v4",
            name,
            decl,
            self._core_infra_text,
            "\n---\n".join(helpers),
            "\n---\n".join(sites),
            "\n---\n".join(local_helpers),
        ]).encode("utf-8")
        digest = sha256_bytes(payload)
        self._runtime_digests[name] = digest
        return digest

    def mutant_digest(self, claim: dict) -> str | None:
        mutant = claim.get("mutant")
        if not isinstance(mutant, dict):
            return None
        selector = _canonical_mutant_selector(claim)
        if set(mutant) == {"diff"} and isinstance(mutant["diff"], str):
            raw = self.source.read_bytes(mutant["diff"])
            if raw is None:
                return None
            return sha256_bytes(b"diff-mutant-v2\0" + selector.encode("utf-8") + b"\0" + raw)
        if set(mutant) != {"runtime"} or not isinstance(mutant["runtime"], str):
            return None
        code_digest = self._runtime_code_digest(mutant["runtime"])
        if code_digest is None:
            return None
        return sha256_bytes(
            b"runtime-mutant-v2\0" + selector.encode("utf-8") + b"\0" + code_digest.encode("ascii")
        )

    def for_claim(self, claim: dict) -> tuple[str | None, str | None]:
        return self.witness_digest(claim), self.mutant_digest(claim)
