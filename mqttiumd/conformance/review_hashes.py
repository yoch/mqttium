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
raw strings or comments cannot forge or hide items.

Two witness schemes share that selection. v5 is the one reviews are recorded
under: it hashes the tokens of the selected Rust code, so that comments, prose
documentation and spacing that leaves the tokens unchanged do not count, the
raw bytes of the data a witness reads, and the typed values of a wire file. v4
hashes the selected text as it is written; it is frozen, and only the migration
ledger (`review-migration.json`) still computes it. The mutant digest is one
for both. The tokens come from the lab example `review_tokens`, which must be
built first; the rest is the standard library.
"""

from __future__ import annotations

import ast
import atexit
import bisect
import hashlib
import json
import os
import re
import subprocess
import tomllib
from pathlib import Path
from typing import NamedTuple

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
_ANY_PATH_ATTR_RE = re.compile(r"^#\s*\[\s*path\b")
_DECODE_PATH_ATTR_RE = re.compile(
    r'^#\s*\[\s*path\s*=\s*(?:"([^"\\]*)"|r(#*)"([\s\S]*?)"\2)\s*\]\Z'
)
_OUTER_ATTR_RE = re.compile(r"#\s*\[")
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


def mask_view(text: str) -> tuple[str, str]:
    """What the v4 selection scans: the source as it is, and its mask."""
    return text, mask_rust(text)


def _strip_rust_comments(text: str) -> str:
    """Strip Rust `//` and nested `/* ... */` comments while preserving string
    and character literals intact (for parsing attributes like `#[cfg(...)]`)."""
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
            out.append(" ")
            pos = end
        elif token.startswith("//"):
            out.append(" ")
            pos = match.end()
        elif match.group(1) is not None:
            hashes = match.group(1)
            closing = '"' + "#" * len(hashes)
            close_pos = text.find(closing, match.end())
            end = length if close_pos == -1 else close_pos + len(closing)
            out.append(text[match.start() : end])
            pos = end
        else:
            out.append(token)
            pos = match.end()
    return "".join(out)


_RUNTIME_MUTANT_NAMES_CACHE: dict[str, frozenset[str]] = {}


def runtime_mutant_names(root: Path) -> set[str]:
    """All runtime mutant names declared in `MUTANT_SOURCE` (shared with run.py)."""
    path = root / MUTANT_SOURCE
    try:
        raw = path.read_bytes()
    except OSError:
        return set()
    cache_key = sha256_bytes(raw)
    cached = _RUNTIME_MUTANT_NAMES_CACHE.get(cache_key)
    if cached is not None:
        return set(cached)
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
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
    """Every outer `#[...]` attribute (including `# /* comment */ [...]`) as
    `(start, end, original_text)`."""
    attrs: list[tuple[int, int, str]] = []
    pos = 0
    length = len(masked)
    while pos < length:
        match = _OUTER_ATTR_RE.search(masked, pos)
        if match is None:
            break
        idx = match.start()
        open_bracket = match.end() - 1
        try:
            end = _matching_delim(masked, open_bracket, "[", "]")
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


def _normalize_attr(attr_text: str) -> str:
    """Strip Rust comments and normalize raw identifiers (`r#path` -> `path`,
    without touching raw string literals `r#\"...\"#`)."""
    clean = _strip_rust_comments(attr_text)
    out: list[str] = []
    length = len(clean)
    pos = 0
    while pos < length:
        match = _RUST_LEX.search(clean, pos)
        if match is None:
            out.append(re.sub(r"(?<![A-Za-z0-9_])r#(?=[A-Za-z_])", "", clean[pos:]))
            break
        if match.start() > pos:
            out.append(re.sub(r"(?<![A-Za-z0-9_])r#(?=[A-Za-z_])", "", clean[pos : match.start()]))
        if match.group(1) is not None:
            hashes = match.group(1)
            closing = '"' + "#" * len(hashes)
            close_pos = clean.find(closing, match.end())
            end = length if close_pos == -1 else close_pos + len(closing)
            out.append(clean[match.start() : end])
            pos = end
        else:
            out.append(match.group(0))
            pos = match.end()
    return "".join(out)


def _is_cfg_attr(attr_text: str) -> bool:
    return bool(re.match(r"^#\s*\[\s*cfg\s*\(", _normalize_attr(attr_text)))


def _is_positive_mutants_cfg(attr_text: str) -> bool:
    clean = _normalize_attr(attr_text)
    if not re.match(r"^#\s*\[\s*cfg\s*\(", clean):
        return False
    compact = re.sub(r"\s+", "", clean)
    if 'feature="mutants"' not in compact:
        return False
    return compact != '#[cfg(not(feature="mutants"))]'


def _is_test_attr(attr_text: str) -> bool:
    compact = re.sub(r"\s+", "", _normalize_attr(attr_text))
    return compact in ("#[test]", "#[core::prelude::v1::test]", "#[std::prelude::v1::test]")


def _is_cfg_test_attr(attr_text: str) -> bool:
    compact = re.sub(r"\s+", "", _normalize_attr(attr_text))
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
    `if`/`else` chains with preceding conditions, `match`, match arm `pat =>`,
    `while`, `for`, `loop`, `mod`, `impl`)."""
    blocks: list[tuple[int, int, str]] = []
    stack: list[int] = []
    close_to_open: dict[int, int] = {}
    open_to_header: dict[int, str] = {}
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
                elif paren == 0 and bracket == 0 and c == "}":
                    # A `}` followed by `=`, `&&`, `||`, `.`, `?`, `as`, `in`, `where`,
                    # etc. closes a struct pattern/literal inside the header (e.g.
                    # `if let Packet::Publish { qos: 1, .. } = packet {`), not a prior
                    # statement block. Jump across that balanced `{ ... }` and continue.
                    after = masked[p + 1 : open_pos].lstrip()
                    if (
                        p in close_to_open
                        and re.match(r"^(?:=(?!>)|[<>!+\-*/%&|^.?]|(?:as|in|where)\b)", after)
                    ):
                        p = close_to_open[p] - 1
                        continue
                    header_start = p + 1
                    break
                elif paren == 0 and bracket == 0 and c in ";{":
                    header_start = p + 1
                    break
                p -= 1
            header = re.sub(r"\s+", " ", text[header_start:open_pos]).strip()
            # For `else` / `else if ...` arms (even after comments), bind the
            # preceding `if` / `else if` controlling condition(s) too.
            masked_header = masked[header_start:open_pos].lstrip()
            if re.match(r"^else\b", masked_header) and header_start > 0 and masked[header_start - 1] == "}":
                prev_open = close_to_open.get(header_start - 1)
                if prev_open is not None and prev_open in open_to_header:
                    header = f"{open_to_header[prev_open]} {{ ... }} {header}"
            close_to_open[pos] = open_pos
            open_to_header[open_pos] = header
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
    end = ws
    had_paren = False
    if end > 0 and masked[end - 1] == ")":
        p = end - 1
        depth = 0
        open_p = -1
        while p >= 0:
            ch = masked[p]
            if ch == ")":
                depth += 1
            elif ch == "(":
                depth -= 1
                if depth == 0:
                    open_p = p
                    break
            elif ch in ";{}":
                break
            p -= 1
        if open_p != -1:
            end = open_p
            while end > 0 and masked[end - 1].isspace():
                end -= 1
            had_paren = True
    if had_paren or ws < pos:
        p_start = end - 3
        if (
            p_start >= 0
            and masked[p_start:end] == "pub"
            and (p_start == 0 or not (masked[p_start - 1].isalnum() or masked[p_start - 1] == "_"))
        ):
            pos = p_start
    return pos


def _all_delim_spans(masked: str) -> list[tuple[int, int, str]]:
    """Every balanced `{...}`, `(...)`, `[...]` span as `(open_pos, close_end, open_ch)`."""
    spans: list[tuple[int, int, str]] = []
    stack: list[tuple[str, int]] = []
    close_to_open = {"}": "{", ")": "(", "]": "["}
    for ch, pos in _scan_punct(masked):
        if ch in "{([":
            stack.append((ch, pos))
        elif ch in "})]":
            expected = close_to_open[ch]
            if stack and stack[-1][0] == expected:
                o_ch, o_pos = stack.pop()
                spans.append((o_pos, pos + 1, o_ch))
    return spans


_MACRO_RULES_RE = re.compile(r"(?<![A-Za-z0-9_])macro_rules!\s+[A-Za-z_][A-Za-z0-9_]*\s*([{(\[])")


def _macro_rules_body_spans(masked: str) -> list[tuple[int, int]]:
    """Every `macro_rules! name { ... }` / `(...)` / `[...]` body span."""
    if "macro_rules!" not in masked:
        return []
    spans: list[tuple[int, int]] = []
    for match in _MACRO_RULES_RE.finditer(masked):
        open_ch = match.group(1)
        close_ch = _DELIM_CLOSE[open_ch]
        open_pos = match.end() - 1
        try:
            end = _matching_delim(masked, open_pos, open_ch, close_ch)
        except ValueError:
            continue
        spans.append((open_pos, end))
    return spans


def _active_mod_body_spans(
    masked: str,
    mods: list[tuple[str, int, int, list[tuple[int, int, str]]]],
    delim_spans: list[tuple[int, int, str]],
) -> tuple[list[tuple[str, int, int, list[tuple[int, int, str]]]], set[tuple[int, int]]]:
    """Filter inline `mod <name> { ... }` blocks to active module-level items
    (excluding anything nested inside `macro_rules!`, `fn`, `impl`, etc.)."""
    active_mods: list[tuple[str, int, int, list[tuple[int, int, str]]]] = []
    active_bodies: set[tuple[int, int]] = set()
    for mod_entry in sorted(mods, key=lambda item: item[1]):
        _, m_start, m_end, _ = mod_entry
        # Every enclosing delimiter span around `m_start` must be an active mod body.
        enclosing = [(d_o, d_e) for d_o, d_e, _ in delim_spans if d_o < m_start < d_e]
        if all(span in active_bodies for span in enclosing):
            # Locate this mod's own `{ ... }` span (ending at `m_end`).
            body_open = None
            for d_o, d_e, d_ch in delim_spans:
                if d_ch == "{" and d_e == m_end and d_o >= m_start:
                    body_open = d_o
                    break
            if body_open is not None:
                active_mods.append(mod_entry)
                active_bodies.add((body_open, m_end))
    return active_mods, active_bodies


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


_RUST_TEST_CACHE: dict[str, frozenset[str]] = {}


def has_rust_test(path: Path, name: str) -> bool:
    """Whether Rust file `path` defines a `#[test]` function named `name`
    (parsed with comment/literal masking, with no fixed attribute-window limit)."""
    try:
        raw = path.read_bytes()
    except OSError:
        return False
    cache_key = sha256_bytes(raw)
    names = _RUST_TEST_CACHE.get(cache_key)
    if names is None:
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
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

    def _branch_always_exits(body: list[ast.stmt]) -> bool:
        return bool(body) and isinstance(body[-1], (ast.Return, ast.Raise))

    branches: dict[str, str] = {}
    preceding_stmts: list[ast.stmt] = []
    fallback_stmts: list[ast.stmt] = []
    fallback_prelude: list[ast.stmt] = []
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
            # Duplicate check branch name would shadow/overwrite an earlier branch: fail closed.
            if matched_check in branches:
                return {}
            seen_check_if = True
            # Any non-check statements seen between an earlier check branch and this
            # one execute before this branch too, so bind them into `preceding_stmts`.
            if fallback_stmts:
                preceding_stmts.extend(fallback_stmts)
                fallback_stmts = []
            cur_prelude = list(preceding_stmts)
            seg = ast.get_source_segment(wire_py_text, stmt) or ""
            prelude = "\n".join(ast.get_source_segment(wire_py_text, s) or "" for s in cur_prelude)
            combined_ast = ast.Module(body=[*cur_prelude, stmt], type_ignores=[])
            helpers = "\n---\n".join(_helper_closure(combined_ast, matched_check))
            branches[matched_check] = "\n===\n".join([prelude, seg, helpers])
            if stmt.orelse or not _branch_always_exits(stmt.body):
                preceding_stmts.append(stmt)
            fallback_prelude = list(preceding_stmts)
        elif not seen_check_if:
            preceding_stmts.append(stmt)
            fallback_prelude = list(preceding_stmts)
        else:
            fallback_stmts.append(stmt)
    if fallback_stmts:
        if "outbound-aliases" in branches:
            return {}
        prelude = "\n".join(ast.get_source_segment(wire_py_text, s) or "" for s in fallback_prelude)
        fb_src = "\n".join(ast.get_source_segment(wire_py_text, s) or "" for s in fallback_stmts)
        fake_mod = ast.Module(body=[*fallback_prelude, *fallback_stmts], type_ignores=[])
        helpers = "\n---\n".join(_helper_closure(fake_mod, "outbound-aliases"))
        branches["outbound-aliases"] = "\n===\n".join([prelude, fb_src, helpers])
    return branches


def _scan_mod_structure(
    source: FileSource,
    rel: str,
    scan_cache: dict,
    view=mask_view,
) -> tuple[
    list[tuple[str, int, int, list[tuple[int, int, str]], tuple[str, ...]]],
    list[tuple[str, tuple[str, ...], list[tuple[int, int, str]]]],
    set[tuple[str, ...]],
] | None:
    """Cached `(active_inline_mods, active_external_mod_decls, include_scopes)` for
    `rel`, ignoring anything inside `macro_rules!`, `fn`, `impl`, or other non-mod
    braced/parenthesized bodies."""
    if rel in scan_cache:
        return scan_cache[rel]
    text = source.read_text(rel)
    if text is None:
        scan_cache[rel] = None
        return None
    text, masked = view(text)
    attrs = _extract_attributes(text, masked)
    raw_mods = _extract_mod_blocks(text, masked, attrs)
    delim_spans = _all_delim_spans(masked)
    active_mods, active_bodies = _active_mod_body_spans(masked, raw_mods, delim_spans)

    def _is_active_item(pos: int) -> bool:
        return all((d_o, d_e) in active_bodies for d_o, d_e, _ in delim_spans if d_o < pos < d_e)

    inline_entries: list[tuple[str, int, int, list[tuple[int, int, str]], tuple[str, ...]]] = []
    for name, m_start, m_end, m_stack in active_mods:
        parents = tuple(
            p[0] for p in active_mods if p[1] < m_start and m_end < p[2]
        )
        inline_entries.append((name, m_start, m_end, m_stack, parents))
    decl_entries: list[tuple[str, tuple[str, ...], list[tuple[int, int, str]]]] = []
    if "mod" in masked:
        for match in _MOD_DECL.finditer(masked):
            decl_pos = _item_start_with_qualifiers(masked, match.start())
            if not _is_active_item(decl_pos):
                continue
            mod_name = match.group(1)
            stack = _attr_stack_before(attrs, decl_pos, masked)
            parents = tuple(
                p[0] for p in active_mods if p[1] < decl_pos < p[2]
            )
            decl_entries.append((mod_name, parents, stack))
    include_scopes: set[tuple[str, ...]] = set()
    if "include" in masked:
        for match in _INCLUDE_MACRO.finditer(masked):
            if match.group(1) != "include":
                continue
            if not _is_active_item(match.start()):
                continue
            parents = tuple(
                p[0] for p in active_mods if p[1] < match.start() < p[2]
            )
            include_scopes.add(parents)
    result = (inline_entries, decl_entries, include_scopes)
    scan_cache[rel] = result
    return result


def _resolve_lib_module_chain(
    source: FileSource,
    lib_root: str,
    relative: str,
    qualified_hint: str | None,
    scan_cache: dict,
    view=mask_view,
) -> tuple[str | None, list[dict] | None, bool]:
    """Walk active `mod` declarations from Cargo's `[lib]` root (`lib_root`) to
    `relative`. Returns `(module_prefix, mod_chain, dir_owned_flat)` or
    `(None, None, False)` on any redirect, macro/include ambiguity, or
    unsupported/conditional `#[path]` (fail closed)."""
    if source.read_bytes(lib_root) is None:
        return None, None, False
    if relative == lib_root:
        return "", [], True

    if qualified_hint:
        segments = qualified_hint.split("::")[:-1]
    else:
        lib_dir = Path(lib_root).parent
        try:
            sub = Path(relative).relative_to(lib_dir).parts
        except ValueError:
            return None, None, False
        if not sub or not sub[-1].endswith(".rs"):
            return None, None, False
        segments = list(sub[:-1]) + ([] if sub[-1] == "mod.rs" else [sub[-1][:-3]])

    if not segments:
        return None, None, False

    cur_file = lib_root
    cur_dir_owned_flat = True
    cur_inline: list[str] = []
    walked_prefix: list[str] = []
    chain: list[dict] = []

    for seg in segments:
        if cur_file == relative:
            break
        scanned = _scan_mod_structure(source, cur_file, scan_cache, view)
        if scanned is None:
            return None, None, False
        inline_entries, decl_entries, include_scopes = scanned
        cur_tuple = tuple(cur_inline)
        # Fail closed if an active module-level `include!` could declare or shadow `seg`.
        if cur_tuple in include_scopes:
            return None, None, False
        matching_inline = [e for e in inline_entries if e[0] == seg and e[4] == cur_tuple]
        matching_decl = [e for e in decl_entries if e[0] == seg and e[1] == cur_tuple]
        if len(matching_inline) + len(matching_decl) != 1:
            return None, None, False
        if matching_inline:
            _, _, _, m_stack, _ = matching_inline[0]
            for _, _, a_text in m_stack:
                is_path, _ = _decode_path_attribute(a_text)
                if is_path:
                    # Inline `mod { ... }` with `#[path]` / `#[cfg_attr(..., path)]`: fail closed.
                    return None, None, False
            cur_inline.append(seg)
            walked_prefix.append(seg)
            chain.append({
                "file": cur_file,
                "mod": seg,
                "attrs": [a[2] for a in m_stack],
                "target": "<inline>",
            })
        else:
            _, _, d_stack = matching_decl[0]
            path_attr = None
            for _, _, a_text in d_stack:
                is_path, decoded = _decode_path_attribute(a_text)
                if is_path:
                    if decoded is None:
                        return None, None, False
                    path_attr = decoded
            next_file = _resolve_mod_file(
                source,
                cur_file,
                cur_inline,
                seg,
                path_attr,
                is_crate_root=cur_dir_owned_flat,
            )
            if next_file is None:
                return None, None, False
            chain.append({
                "file": cur_file,
                "mod": seg,
                "attrs": [a[2] for a in d_stack],
                "target": next_file,
            })
            cur_file = next_file
            # Per rustc_expand/src/module.rs: a file loaded via explicit `#[path]`
            # has `DirOwnership::Owned { relative: None }` (children resolve directly
            # under its parent directory, just like a crate root / `mod.rs`).
            cur_dir_owned_flat = (path_attr is not None) or (Path(next_file).name == "mod.rs")
            cur_inline = []
            walked_prefix.append(seg)

    if cur_file != relative:
        return None, None, False
    return "::".join(walked_prefix), chain, cur_dir_owned_flat


def _verify_cargo_target_binding(
    source: FileSource,
    relative: str,
    package: str | None,
    target: str | None,
    qualified_hint: str | None = None,
    scan_cache: dict | None = None,
    view=mask_view,
) -> tuple[str | None, str | None, bool | None]:
    """Verify `relative` against its Cargo package manifest (`Cargo.toml`) and,
    for library targets, walk `mod` declarations from `[lib].path`.

    Returns `(module_prefix, manifest_binding_fingerprint, is_crate_root)` or
    `(None, None, None)` when redirected or unsupported (fail closed).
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
            return None, None, None
        return _file_cargo_module_prefix_fallback(relative, target), "", None

    manifest_raw = source.read_text((crate_dir / "Cargo.toml").as_posix())
    if manifest_raw is None:
        return None, None, None
    try:
        manifest = tomllib.loads(manifest_raw)
    except tomllib.TOMLDecodeError:
        return None, None, None

    pkg_table = manifest.get("package")
    if not isinstance(pkg_table, dict) or not isinstance(pkg_table.get("name"), str):
        return None, None, None
    pkg_name = pkg_table["name"]
    if package is not None and pkg_name != package:
        return None, None, None

    rel_in_crate = Path(relative).relative_to(crate_dir).as_posix()
    autotests = pkg_table.get("autotests", True)
    lib_table = manifest.get("lib") if isinstance(manifest.get("lib"), dict) else {}
    test_entries = manifest.get("test") if isinstance(manifest.get("test"), list) else []

    # Match `run.py:native_argv`: an omitted `target` always runs `--lib`.
    effective_target = "lib" if target is None else target

    if effective_target == "lib":
        lib_path = lib_table.get("path", "src/lib.rs")
        if not isinstance(lib_path, str):
            return None, None, None
        lib_root = (crate_dir / Path(lib_path)).as_posix()
        cache = scan_cache if scan_cache is not None else {}
        prefix, chain, dir_owned_flat = _resolve_lib_module_chain(
            source, lib_root, relative, qualified_hint, cache, view
        )
        if prefix is None or chain is None:
            return None, None, None
        binding = json.dumps(
            {"package": pkg_name, "target": "lib", "lib": lib_table, "chain": chain},
            sort_keys=True,
        )
        return prefix, binding, dir_owned_flat

    matching_tests = [t for t in test_entries if isinstance(t, dict) and t.get("name") == effective_target]
    if len(matching_tests) > 1:
        return None, None, None
    if len(matching_tests) == 1:
        entry = matching_tests[0]
        declared_path = entry.get("path")
        if declared_path is None:
            # Default Cargo path for named [[test]] without explicit `path`.
            expected_paths = (f"tests/{effective_target}.rs", f"tests/{effective_target}/main.rs")
        elif isinstance(declared_path, str):
            expected_paths = (Path(declared_path).as_posix(),)
        else:
            return None, None, None
        if rel_in_crate not in expected_paths:
            return None, None, None
        binding = json.dumps({"package": pkg_name, "target": effective_target, "test": entry}, sort_keys=True)
        return "", binding, True
    # No explicit [[test]] entry: Cargo discovers tests/<target>.rs or tests/<target>/main.rs iff autotests != false.
    if not autotests:
        return None, None, None
    if rel_in_crate in (f"tests/{effective_target}.rs", f"tests/{effective_target}/main.rs"):
        binding = json.dumps({"package": pkg_name, "target": effective_target, "autotests": autotests}, sort_keys=True)
        return "", binding, True
    return None, None, None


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
    is_crate_root: bool | None = None,
) -> str | None:
    """Resolve `mod <mod_name>;` according to Rust's crate-root / module rules."""
    current = Path(current_rel)
    base_dir = current.parent
    treat_as_root = (
        (is_crate_root or current.name == "mod.rs")
        if is_crate_root is not None
        else _is_crate_root_or_mod_rs(current_rel)
    )
    if not treat_as_root:
        base_dir = base_dir / current.stem
    for inline in inline_mods:
        base_dir = base_dir / inline

    if path_attr is not None:
        rel_dir = current.parent if not inline_mods else base_dir
        candidate = (rel_dir / path_attr).as_posix()
        return candidate if source.read_bytes(candidate) is not None else None

    found = [
        candidate
        for candidate in (
            (base_dir / f"{mod_name}.rs").as_posix(),
            (base_dir / mod_name / "mod.rs").as_posix(),
        )
        if source.read_bytes(candidate) is not None
    ]
    return found[0] if len(found) == 1 else None


def _decode_path_attribute(attr_text: str) -> tuple[bool, str | None]:
    """Return `(is_path_attr, decoded_path)`. If `is_path_attr` is True and
    `decoded_path` is None, the attribute is unsupported (including conditional
    `#[cfg_attr(..., path = ...)]`) and caller must fail closed."""
    stripped = _normalize_attr(attr_text).strip()
    if re.match(r"^#\s*\[\s*cfg_attr\b", stripped) and re.search(r"\bpath\b", stripped):
        return True, None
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
    visited_rust: set[tuple[str, str]],
    collected: list[tuple[str, bytes, bool, str]],
    current_ns: str = "",
    is_crate_root: bool | None = None,
    view=mask_view,
    roles_out: set | None = None,
) -> bool:
    """Resolve active `mod <name>;` and `include*!` in `masked`. Rejects
    function-local `mod <name>;` declarations (fail closed) while ignoring
    `macro_rules!` templates. Carries `DirOwnership` through `#[path]`."""
    mod_matches = list(_MOD_DECL.finditer(masked)) if "mod" in masked else []
    include_matches = list(_INCLUDE_MACRO.finditer(masked)) if "include" in masked else []
    attrs: list[tuple[int, int, str]] = []
    mods: list[tuple[str, int, int, list[tuple[int, int, str]]]] = []
    delim_spans: list[tuple[int, int, str]] = []
    active_bodies: set[tuple[int, int]] = set()
    macro_bodies: list[tuple[int, int]] = []
    if mod_matches or include_matches:
        attrs = _extract_attributes(text, masked)
        raw_mods = _extract_mod_blocks(text, masked, attrs)
        delim_spans = _all_delim_spans(masked)
        mods, active_bodies = _active_mod_body_spans(masked, raw_mods, delim_spans)
        macro_bodies = _macro_rules_body_spans(masked)
    for match in mod_matches:
        decl_pos = _item_start_with_qualifiers(masked, match.start())
        if any(mb_o < decl_pos < mb_e for mb_o, mb_e in macro_bodies):
            continue
        if not all((d_o, d_e) in active_bodies for d_o, d_e, _ in delim_spans if d_o < decl_pos < d_e):
            # Function/block-local `mod <name>;` (e.g. `#[path = "..."] mod fixture;`
            # inside a `#[test]` fn): fail closed rather than silently skipping it.
            return False
        mod_name = match.group(1)
        stack = _attr_stack_before(attrs, decl_pos, masked)
        path_attr = None
        for _, _, a_text in stack:
            is_path, decoded = _decode_path_attribute(a_text)
            if is_path:
                if decoded is None:
                    return False
                path_attr = decoded
        enclosing_inline = [
            m for m in sorted(mods, key=lambda item: item[1]) if m[1] < decl_pos < m[2]
        ]
        for _, _, _, m_stack in enclosing_inline:
            for _, _, a_text in m_stack:
                is_path, _ = _decode_path_attribute(a_text)
                if is_path:
                    return False
        inline_mods = [m[0] for m in enclosing_inline]
        target = _resolve_mod_file(
            source, current_rel, inline_mods, mod_name, path_attr, is_crate_root=is_crate_root
        )
        if target is None:
            return False
        raw = source.read_bytes(target)
        if raw is None:
            return False
        if roles_out is not None:
            roles_out.add((target, "mod"))
        child_ns = "::".join([p for p in (current_ns, *inline_mods, mod_name) if p])
        if target not in visited_bytes:
            visited_bytes.add(target)
            collected.append((target, raw, True, child_ns))
        elif (target, child_ns) not in visited_rust:
            collected.append((target, raw, True, child_ns))
        if (target, child_ns) not in visited_rust:
            visited_rust.add((target, child_ns))
            dep_text, dep_masked = view(raw.decode("utf-8"))
            child_dir_flat = (path_attr is not None) or (Path(target).name == "mod.rs")
            if not _collect_external_deps(
                source,
                target,
                dep_text,
                dep_masked,
                visited_bytes,
                visited_rust,
                collected,
                child_ns,
                is_crate_root=child_dir_flat,
                view=view,
                roles_out=roles_out,
            ):
                return False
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
        if roles_out is not None:
            roles_out.add((target, "include" if is_rust_include else "data"))
        inline_mods = [
            m[0] for m in sorted(mods, key=lambda item: item[1]) if m[1] < match.start() < m[2]
        ]
        child_ns = "::".join([p for p in (current_ns, *inline_mods) if p])
        if target not in visited_bytes:
            visited_bytes.add(target)
            collected.append((target, raw, is_rust_include, child_ns))
        elif is_rust_include:
            # Upgrade an earlier include_str!/include_bytes! entry or attach new namespace.
            upgraded = False
            for idx, (p, b, r_flag, ns) in enumerate(collected):
                if p == target and not r_flag:
                    collected[idx] = (p, b, True, child_ns)
                    upgraded = True
                    break
            if not upgraded and (target, child_ns) not in visited_rust:
                collected.append((target, raw, True, child_ns))
        if is_rust_include and (target, child_ns) not in visited_rust:
            visited_rust.add((target, child_ns))
            dep_text, dep_masked = view(raw.decode("utf-8"))
            if not _collect_external_deps(
                source,
                target,
                dep_text,
                dep_masked,
                visited_bytes,
                visited_rust,
                collected,
                child_ns,
                is_crate_root=is_crate_root,
                view=view,
                roles_out=roles_out,
            ):
                return False
    return True


_USE_STMT_RE = re.compile(r"(?<![A-Za-z0-9_])use\s+([^;]+);")
_QUAL_PATH_RE = re.compile(r"\b([A-Za-z_][A-Za-z0-9_]*(?:\s*::\s*[A-Za-z_][A-Za-z0-9_]*)+)\b")
_BARE_IDENT_RE = re.compile(r"(?<![A-Za-z0-9_:])([A-Za-z_][A-Za-z0-9_]*)\b")


def _extract_file_items_indexed(
    text: str,
    masked: str,
    attrs: list[tuple[int, int, str]],
    mods: list[tuple[str, int, int, list[tuple[int, int, str]]]],
    base_ns: str = "",
) -> list[tuple[str, str, str, str, int, int]]:
    """Index all `fn`/`const`/`static` items in a Rust file with their exact
    module namespace: `(namespace, name, raw_text, masked_body, start, end)`."""
    sorted_mods = sorted(mods, key=lambda item: item[1])
    items: list[tuple[str, str, str, str, int, int]] = []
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
        enclosing = [m[0] for m in sorted_mods if m[1] <= start and end <= m[2]]
        ns = "::".join([p for p in (base_ns, *enclosing) if p])
        items.append((ns, name, text[start:end], masked[start:end], start, end))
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
        enclosing = [m[0] for m in sorted_mods if m[1] <= start and end <= m[2]]
        ns = "::".join([p for p in (base_ns, *enclosing) if p])
        items.append((ns, name, text[start:end], masked[start:end], start, end))
    return items


def _resolve_ns_prefix(
    cur_ns: str,
    prefix_parts: list[str],
    imported_mods: dict[str, str],
    known_namespaces: set[str] | None = None,
    cur_globs: set[str] | None = None,
) -> list[str]:
    """Resolve `prefix_parts` referenced inside `cur_ns` respecting Rust lexical
    shadowing (local child module > explicit `use` > glob `use` > crate root)."""
    if not prefix_parts:
        return [cur_ns]
    head = prefix_parts[0]
    rest = prefix_parts[1:]
    if head == "crate":
        return ["::".join(rest)]
    if head == "self":
        base = cur_ns.split("::") if cur_ns else []
        return ["::".join([*base, *rest])]
    if head == "super":
        base = cur_ns.split("::") if cur_ns else []
        idx = 0
        while idx < len(prefix_parts) and prefix_parts[idx] == "super":
            if base:
                base.pop()
            idx += 1
        return ["::".join([*base, *prefix_parts[idx:]])]
    if known_namespaces is not None:
        # 1. Local child module shadows any outer/imported module of the same name.
        child_head = f"{cur_ns}::{head}" if cur_ns else head
        if child_head in known_namespaces:
            return ["::".join([child_head, *rest])]
        # 2. Explicit `use` alias in `cur_ns`.
        if head in imported_mods:
            base_imp = imported_mods[head]
            return ["::".join([p for p in (base_imp, *rest) if p])]
        # 3. Glob imports into `cur_ns` (e.g. `use super::*;`).
        if cur_globs:
            glob_hits = []
            for g_ns in sorted(cur_globs):
                g_head = f"{g_ns}::{head}" if g_ns else head
                if g_head in known_namespaces:
                    glob_hits.append("::".join([g_head, *rest]))
            if glob_hits:
                return glob_hits
        return ["::".join(prefix_parts)] if cur_ns == "" else []

    # Fallback during initial `use` extraction (before all external namespaces are known):
    cands: list[str] = []
    if head in imported_mods:
        base_imp = imported_mods[head]
        cands.append("::".join([p for p in (base_imp, *rest) if p]))
    if cur_ns:
        cands.append("::".join([cur_ns, *prefix_parts]))
    top = "::".join(prefix_parts)
    if top not in cands:
        cands.append(top)
    return cands


def _expand_use_tree(tree: str) -> list[tuple[list[str], str | None]]:
    """Expand a Rust `use` tree into `(path_parts, alias_or_None)` pairs."""
    tree = tree.strip()
    if not tree:
        return []
    brace = tree.find("{")
    if brace == -1:
        parts_as = re.split(r"\s+as\s+", tree, maxsplit=1)
        path_str = parts_as[0].strip()
        alias = parts_as[1].strip() if len(parts_as) == 2 else None
        segs = [s.strip() for s in path_str.split("::") if s.strip()]
        return [(segs, alias)] if segs else []
    prefix_str = tree[:brace].strip().rstrip(":").strip()
    prefix = [s.strip() for s in prefix_str.split("::") if s.strip()] if prefix_str else []
    close = tree.rfind("}")
    if close <= brace:
        return []
    inner = tree[brace + 1 : close]
    # Split inner by top-level commas.
    items: list[str] = []
    depth = 0
    start = 0
    for idx, ch in enumerate(inner):
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
        elif ch == "," and depth == 0:
            items.append(inner[start:idx])
            start = idx + 1
    items.append(inner[start:])
    out: list[tuple[list[str], str | None]] = []
    for sub in items:
        for sub_segs, alias in _expand_use_tree(sub):
            if sub_segs == ["self"]:
                out.append((prefix, alias))
            else:
                out.append(([*prefix, *sub_segs], alias))
    return out


def _extract_use_imports(
    masked: str,
    mods: list[tuple[str, int, int, list[tuple[int, int, str]]]],
    base_ns: str = "",
    known_namespaces: set[str] | None = None,
    module_level_only: bool = True,
) -> tuple[dict[str, dict[str, list[tuple[str, str]]]], dict[str, set[str]], dict[str, dict[str, str]]]:
    """Return `(item_imports, glob_imports, mod_aliases)` keyed by namespace.
    When `module_level_only` is True, ignores `use` statements inside function
    bodies so function-local imports never leak to sibling functions."""
    delim_spans = _all_delim_spans(masked) if module_level_only else []
    active_mods, active_bodies = (
        _active_mod_body_spans(masked, mods, delim_spans) if module_level_only else (mods, set())
    )
    sorted_mods = sorted(active_mods, key=lambda item: item[1])
    item_imports: dict[str, dict[str, list[tuple[str, str]]]] = {}
    glob_imports: dict[str, set[str]] = {}
    mod_aliases: dict[str, dict[str, str]] = {}
    for match in _USE_STMT_RE.finditer(masked):
        pos = match.start()
        if module_level_only and not all(
            (d_o, d_e) in active_bodies for d_o, d_e, _ in delim_spans if d_o < pos < d_e
        ):
            continue
        enclosing = [m[0] for m in sorted_mods if m[1] < pos < m[2]]
        ns = "::".join([p for p in (base_ns, *enclosing) if p])
        for segs, alias in _expand_use_tree(match.group(1)):
            if not segs:
                continue
            if segs[-1] == "*":
                for target_ns in _resolve_ns_prefix(
                    ns, segs[:-1], mod_aliases.get(ns, {}), known_namespaces, glob_imports.get(ns)
                ):
                    glob_imports.setdefault(ns, set()).add(target_ns)
            else:
                leaf = segs[-1]
                local_name = alias or leaf
                for target_ns in _resolve_ns_prefix(
                    ns, segs[:-1], mod_aliases.get(ns, {}), known_namespaces, glob_imports.get(ns)
                ):
                    item_imports.setdefault(ns, {}).setdefault(local_name, []).append((target_ns, leaf))
                    full_mod = "::".join([p for p in (target_ns, leaf) if p])
                    mod_aliases.setdefault(ns, {})[local_name] = full_mod
    return item_imports, glob_imports, mod_aliases


def _extract_reachable_text(
    target_text: str,
    target_masked: str,
    target_ns: str,
    file_items: list[tuple[str, str, str, str, int, int]],
    main_masked: str,
    main_mods: list[tuple[str, int, int, list[tuple[int, int, str]]]],
    included_ranges: list[tuple[int, int]],
    external: list[tuple[str, bytes, bool, str]],
    view=mask_view,
) -> str:
    """Text of the selected test plus helpers transitively referenced by it,
    respecting Rust lexical module namespaces and function-local `use` scope."""
    by_ns_name: dict[tuple[str, str], list[tuple[str, str]]] = {}
    known_namespaces: set[str] = {""}
    sorted_main_mods = sorted(main_mods, key=lambda item: item[1])
    for name, m_start, m_end, _ in sorted_main_mods:
        enclosing = [p[0] for p in sorted_main_mods if p[1] < m_start and m_end < p[2]]
        known_namespaces.add("::".join([*enclosing, name]))
    for ns, name, raw, m_body, st, en in file_items:
        if any(st >= r_start and en <= r_end for r_start, r_end in included_ranges):
            by_ns_name.setdefault((ns, name), []).append((raw, m_body))
            known_namespaces.add(ns)

    parsed_externals: list[tuple[str, str, list[tuple[str, int, int, list[tuple[int, int, str]]]]]] = []
    for _, raw_dep, is_rust, dep_ns in external:
        if not is_rust:
            continue
        known_namespaces.add(dep_ns)
        dep_text, dep_masked = view(raw_dep.decode("utf-8", errors="replace"))
        dep_attrs = _extract_attributes(dep_text, dep_masked)
        dep_mods = _extract_mod_blocks(dep_text, dep_masked, dep_attrs)
        sorted_dep_mods = sorted(dep_mods, key=lambda item: item[1])
        for name, m_start, m_end, _ in sorted_dep_mods:
            enclosing = [p[0] for p in sorted_dep_mods if p[1] < m_start and m_end < p[2]]
            known_namespaces.add("::".join([p for p in (dep_ns, *enclosing, name) if p]))
        dep_items = _extract_file_items_indexed(dep_text, dep_masked, dep_attrs, dep_mods, dep_ns)
        for ns, name, raw, m_body, _, _ in dep_items:
            by_ns_name.setdefault((ns, name), []).append((raw, m_body))
            known_namespaces.add(ns)
        parsed_externals.append((dep_ns, dep_masked, dep_mods))

    # Extract module-level `use` imports AFTER all `known_namespaces` are collected,
    # so `use a::check;` inside `nested` resolves with full lexical shadowing.
    item_imports, glob_imports, mod_aliases = _extract_use_imports(
        main_masked, main_mods, "", known_namespaces=known_namespaces, module_level_only=True
    )
    for dep_ns, dep_masked, dep_mods in parsed_externals:
        d_imp, d_glob, d_mod = _extract_use_imports(
            dep_masked, dep_mods, dep_ns, known_namespaces=known_namespaces, module_level_only=True
        )
        for k, v in d_imp.items():
            for ln, targets in v.items():
                item_imports.setdefault(k, {}).setdefault(ln, []).extend(targets)
        for k, v in d_glob.items():
            glob_imports.setdefault(k, set()).update(v)
        for k, v in d_mod.items():
            mod_aliases.setdefault(k, {}).update(v)

    reached: set[tuple[str, str]] = set()
    queue: list[tuple[str, str]] = [(target_ns, target_masked)]
    while queue:
        cur_ns, m_body = queue.pop()
        cur_mod_aliases = dict(mod_aliases.get(cur_ns, {}))
        cur_item_imports = {k: list(v) for k, v in item_imports.get(cur_ns, {}).items()}
        cur_globs = set(glob_imports.get(cur_ns, set()))

        # Parse function-local `use` statements scoped strictly to this body.
        if "use" in m_body:
            for match in _USE_STMT_RE.finditer(m_body):
                for segs, alias in _expand_use_tree(match.group(1)):
                    if not segs:
                        continue
                    if segs[-1] == "*":
                        for target_ns_imp in _resolve_ns_prefix(
                            cur_ns, segs[:-1], cur_mod_aliases, known_namespaces, cur_globs
                        ):
                            cur_globs.add(target_ns_imp)
                    else:
                        leaf = segs[-1]
                        local_name = alias or leaf
                        for target_ns_imp in _resolve_ns_prefix(
                            cur_ns, segs[:-1], cur_mod_aliases, known_namespaces, cur_globs
                        ):
                            cur_item_imports[local_name] = [(target_ns_imp, leaf)]
                            full_mod = "::".join([p for p in (target_ns_imp, leaf) if p])
                            cur_mod_aliases[local_name] = full_mod

        # 1. Qualified paths (`a::check`, `super::h`, `self::sub::f`, etc.)
        for qual in _QUAL_PATH_RE.findall(m_body):
            segs = [s.strip() for s in qual.split("::") if s.strip()]
            if len(segs) < 2:
                continue
            leaf = segs[-1]
            for resolved_ns in _resolve_ns_prefix(
                cur_ns, segs[:-1], cur_mod_aliases, known_namespaces, cur_globs
            ):
                key = (resolved_ns, leaf)
                if key in by_ns_name and key not in reached:
                    reached.add(key)
                    for _, body_m in by_ns_name[key]:
                        queue.append((resolved_ns, body_m))

        # 2. Bare identifiers (not preceded by `::`): local item / explicit `use` shadows globs.
        for ident in set(_BARE_IDENT_RE.findall(m_body)):
            local_key = (cur_ns, ident)
            if local_key in by_ns_name:
                candidates: list[tuple[str, str]] = [local_key]
            elif ident in cur_item_imports:
                candidates = list(cur_item_imports[ident])
            else:
                candidates = [(g_ns, ident) for g_ns in sorted(cur_globs)]
            for key in candidates:
                if key in by_ns_name and key not in reached:
                    reached.add(key)
                    for _, body_m in by_ns_name[key]:
                        queue.append((key[0], body_m))

    parts = [target_text]
    for key in sorted(reached):
        for raw_body, _ in by_ns_name[key]:
            parts.append(raw_body)
    return "\n".join(parts)


# -- Digest scheme v5: the review follows the tokens of the witness code -------
#
# v5 keeps the selection of v4 (what a witness covers) and changes how the
# Rust source inside it is canonicalised: as tokens, so that comments, prose
# documentation and spacing that leaves the tokens unchanged do not count.
# The tokens come from one tool, `review_tokens` (an example of the lab
# crate, built with `cargo build --locked -p mqttiumd-lab --example
# review_tokens`); no other lexer is used and nothing falls back to bytes.

SCHEMES = ("v4", "v5")
TOKENS_SOURCE = "mqttiumd/crates/mqttiumd-lab/examples/review_tokens.rs"
TOKENS_LOCK = "mqttiumd/Cargo.lock"
TOKENS_BUILD = "cargo build --locked -p mqttiumd-lab --example review_tokens"
_STRING_LITERAL_PREFIXES = ('"', "'", 'b"', "b'", 'r"', "r#", 'br"', "br#", 'c"', 'cr"', "cr#")


class ReviewTokensUnavailable(RuntimeError):
    """The tokeniser is missing, or was built from another source: no v5 digest
    can be computed at all (as opposed to one witness that fails closed)."""


class _Unresolved(Exception):
    """One source could not be tokenised or a selection cuts through a token."""


def review_tokens_binary() -> Path:
    """Where the tokeniser is: `MQTTIUMD_REVIEW_TOKENS`, else the example in
    Cargo's target directory (`CARGO_TARGET_DIR`, else `mqttiumd/target`)."""
    explicit = os.environ.get("MQTTIUMD_REVIEW_TOKENS")
    if explicit:
        return Path(explicit)
    target = os.environ.get("CARGO_TARGET_DIR")
    base = Path(target) if target else Path(__file__).resolve().parents[1] / "target"
    return base / "debug" / "examples" / "review_tokens"


class _Tokeniser:
    """One `review_tokens` process for the whole run, answers cached by blob and mode."""

    def __init__(self):
        self._process: subprocess.Popen | None = None
        self._cache: dict[tuple[str, str], dict] = {}

    def _start(self) -> subprocess.Popen:
        if self._process is not None and self._process.poll() is None:
            return self._process
        binary = review_tokens_binary()
        if not binary.is_file():
            raise ReviewTokensUnavailable(
                f"the review tokeniser {binary} is not built; run `{TOKENS_BUILD}` in mqttiumd/"
            )
        process = subprocess.Popen(
            [str(binary)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
            encoding="utf-8",
        )
        self._process = process
        root = Path(__file__).resolve().parents[2]
        try:
            expected = {
                "source": sha256_bytes((root / TOKENS_SOURCE).read_bytes()),
                "lock": sha256_bytes((root / TOKENS_LOCK).read_bytes()),
            }
        except OSError:
            expected = None
        answer = self._ask({"mode": "identity"})
        if expected is None or {name: answer.get(name) for name in expected} != expected:
            self.close()
            raise ReviewTokensUnavailable(
                f"the review tokeniser {binary} was not built from {TOKENS_SOURCE} and {TOKENS_LOCK} "
                f"of this checkout; run `{TOKENS_BUILD}` in mqttiumd/"
            )
        return process

    def _ask(self, request: dict) -> dict:
        process = self._process
        assert process is not None and process.stdin is not None and process.stdout is not None
        try:
            process.stdin.write(json.dumps(request) + "\n")
            process.stdin.flush()
            line = process.stdout.readline()
        except (OSError, ValueError) as error:
            raise ReviewTokensUnavailable(f"the review tokeniser stopped: {error}") from error
        if not line:
            raise ReviewTokensUnavailable("the review tokeniser stopped without an answer")
        answer = json.loads(line)
        if not isinstance(answer, dict) or not isinstance(answer.get("ok"), bool):
            raise ReviewTokensUnavailable("the review tokeniser gave a malformed answer")
        return answer

    def close(self) -> None:
        if self._process is not None:
            try:
                if self._process.stdin is not None:
                    self._process.stdin.close()
                self._process.wait(timeout=10)
            except (OSError, subprocess.TimeoutExpired):
                self._process.kill()
                self._process.wait()
            if self._process.stdout is not None:
                self._process.stdout.close()
            self._process = None

    def tokens(self, text: str, mode: str) -> dict:
        """`{"parsed", "tokens", "omit"}` in character offsets of `text`; `_Unresolved` on any error."""
        blob = sha256_bytes(text.encode("utf-8"))
        key = (blob, mode)
        cached = self._cache.get(key)
        if cached is None:
            self._start()
            answer = self._ask({"mode": mode, "text": text})
            if not answer["ok"]:
                cached = {"error": str(answer.get("error"))}
            else:
                to_char = _byte_to_char(text)
                cached = {
                    "parsed": answer.get("parsed"),
                    "tokens": _tree_to_chars(answer["tokens"], to_char),
                    "omit": _Intervals((to_char(s), to_char(e)) for s, e in answer["omit"]),
                }
            self._cache[key] = cached
        if "error" in cached:
            raise _Unresolved(cached["error"])
        return cached


_TOKENISER = _Tokeniser()
atexit.register(_TOKENISER.close)


def _byte_to_char(text: str):
    if text.isascii():
        return lambda offset: offset
    table: dict[int, int] = {}
    position = 0
    for index, char in enumerate(text):
        table[position] = index
        position += len(char.encode("utf-8"))
    table[position] = len(text)

    def convert(offset: int) -> int:
        if offset not in table:
            raise _Unresolved(f"byte offset {offset} is not on a character boundary")
        return table[offset]

    return convert


def _tree_to_chars(tokens: list, to_char) -> list:
    out = []
    for token in tokens:
        kind = token[0]
        if kind == "g":
            out.append(["g", token[1], to_char(token[2]), to_char(token[3]), to_char(token[4]),
                        to_char(token[5]), _tree_to_chars(token[6], to_char)])
        elif kind == "p":
            out.append(["p", token[1], token[2], to_char(token[3]), to_char(token[4])])
        elif kind in ("i", "l"):
            out.append([kind, token[1], to_char(token[2]), to_char(token[3])])
        else:
            raise _Unresolved(f"unknown token kind {kind!r}")
    return out


def _is_doc_text(source: str) -> bool:
    return source.startswith(("//", "/*"))


_VIEW_CACHE: dict[str, tuple[str, str]] = {}


def token_view(text: str) -> tuple[str, str]:
    """`text` with everything but its tokens blanked, and the same with its
    string and character literals blanked too; offsets and newlines are kept.
    Documentation that does not count is blanked, however it is written, and
    so is every doc comment."""
    blob = sha256_bytes(text.encode("utf-8"))
    cached = _VIEW_CACHE.get(blob)
    if cached is not None:
        return cached
    lexed = _TOKENISER.tokens(text, "source")
    omitted = lexed["omit"].contains
    code = ["\n" if char == "\n" else " " for char in text]
    masked = list(code)

    def walk(tokens: list) -> None:
        for token in tokens:
            if token[0] == "g":
                delimiter, o_s, o_e, c_s, c_e, children = token[1:]
                if omitted(o_s, c_e):
                    continue
                if delimiter and text[o_s:o_e] == delimiter and text[c_s:c_e] == _DELIM_CLOSE[delimiter]:
                    code[o_s] = masked[o_s] = delimiter
                    code[c_s] = masked[c_s] = _DELIM_CLOSE[delimiter]
                elif not _is_doc_text(text[o_s:c_e]):
                    raise _Unresolved(f"a group at {o_s} does not match its source")
                walk(children)
                continue
            lexeme, start, end = token[1], token[-2], token[-1]
            if omitted(start, end):
                continue
            source = text[start:end]
            if source == lexeme:
                code[start:end] = source
                if token[0] != "l" or not lexeme.startswith(_STRING_LITERAL_PREFIXES):
                    masked[start:end] = source
            elif not _is_doc_text(source):
                raise _Unresolved(f"a token at {start} does not match its source")

    walk(lexed["tokens"])
    views = ("".join(code), "".join(masked))
    assert len(views[0]) == len(views[1]) == len(text)
    _VIEW_CACHE[blob] = views
    return views


class _Intervals:
    """Sorted, disjoint `[low, high)` character intervals with logarithmic lookup."""

    def __init__(self, intervals):
        self.items = sorted(intervals)
        self.lows = [low for low, _ in self.items]

    def contains(self, start: int, end: int) -> bool:
        index = bisect.bisect_right(self.lows, start) - 1
        return index >= 0 and end <= self.items[index][1]

    def covers(self, start: int, end: int) -> bool:
        """Whether `[start, end)` lies inside one interval; `_Unresolved` when
        an interval cuts it."""
        index = bisect.bisect_right(self.lows, start) - 1
        if index >= 0:
            low, high = self.items[index]
            if end <= high:
                return True
            if start < high:
                raise _Unresolved(f"the selection cuts the token at {start}")
        following = index + 1
        if following < len(self.items) and self.items[following][0] < end:
            raise _Unresolved(f"the selection cuts the token at {start}")
        return False

    def meets(self, start: int, end: int) -> bool:
        """Whether `[start, end)` shares a character with an interval."""
        index = bisect.bisect_right(self.lows, start) - 1
        if index >= 0 and start < self.items[index][1]:
            return True
        following = index + 1
        return following < len(self.items) and self.items[following][0] < end


def _canonical_tokens(tokens: list, intervals: "_Intervals | None", omit: "_Intervals") -> list:
    """Positions and trivia dropped; omitted documentation removed; when
    `intervals` is given, only the tokens inside them. A punctuation stays
    joint only when the token it was joined to is kept beside it."""
    kept: list[tuple[int | None, list]] = []
    omitted = omit.contains
    for index, token in enumerate(tokens):
        kind = token[0]
        if kind == "g":
            delimiter, o_s, o_e, c_s, c_e, children = token[1:]
            if omitted(o_s, c_e):
                continue
            if intervals is not None and not intervals.meets(o_s, c_e):
                continue
            if intervals is None:
                kept.append((index, ["g", delimiter, _canonical_tokens(children, None, omit)]))
                continue
            opened, closed = intervals.covers(o_s, o_e), intervals.covers(c_s, c_e)
            if opened and closed:
                kept.append((index, ["g", delimiter, _canonical_tokens(children, intervals, omit)]))
            elif not opened and not closed:
                kept.extend((None, inner) for inner in _canonical_tokens(children, intervals, omit))
            else:
                raise _Unresolved(f"the selection keeps one delimiter of the group at {o_s}")
            continue
        start, end = token[-2], token[-1]
        if omitted(start, end):
            continue
        if intervals is not None and not intervals.covers(start, end):
            continue
        if kind == "p":
            kept.append((index, ["p", token[1], token[2]]))
        else:
            kept.append((index, [kind, token[1]]))
    out = []
    for position, (index, token) in enumerate(kept):
        if token[0] == "p" and token[2] == "J":
            following = kept[position + 1][0] if position + 1 < len(kept) else None
            if index is None or following != index + 1:
                token = ["p", token[1], "A"]
        out.append(token)
    return out


_NATIVE_V5_CACHE: dict[tuple, str] = {}
_RUST_TOKENS_CACHE: dict[tuple[str, str], list] = {}


def rust_tokens(text: str, mode: str) -> list:
    """The canonical tokens of a whole Rust source (`source` or `tokens`)."""
    key = (sha256_bytes(text.encode("utf-8")), mode)
    cached = _RUST_TOKENS_CACHE.get(key)
    if cached is None:
        lexed = _TOKENISER.tokens(text, mode)
        cached = _canonical_tokens(lexed["tokens"], None, lexed["omit"])
        _RUST_TOKENS_CACHE[key] = cached
    return cached


def _require_file(text: str) -> dict:
    """The answer for a text that must be a file of items, not one expression."""
    lexed = _TOKENISER.tokens(text, "source")
    if lexed["parsed"] != "file":
        raise _Unresolved("not a file of Rust items")
    return lexed


def _check_no_floats(value) -> None:
    if isinstance(value, float):
        raise _Unresolved("a float in canonical input")
    if isinstance(value, dict):
        for item in value.values():
            _check_no_floats(item)
    elif isinstance(value, list):
        for item in value:
            _check_no_floats(item)


def canonical_digest(domain: str, selector, binding, body, dependencies) -> str:
    """SHA-256 of the compact sorted-key UTF-8 JSON of `[domain, selector,
    binding, body, dependencies]`; arrays keep their order. Tokens and typed
    TOML hold no float by construction; the selector and binding are checked."""
    _check_no_floats(selector)
    _check_no_floats(binding)
    payload = [domain, selector, binding, body, dependencies]
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    return sha256_bytes(encoded.encode("utf-8"))


def typed_toml(value):
    """Ordered typed TOML values: tables as key/value pairs in document order,
    arrays in order, strings, booleans and integers tagged; nothing else."""
    if isinstance(value, dict):
        return ["table", [[key, typed_toml(item)] for key, item in value.items()]]
    if isinstance(value, list):
        return ["array", [typed_toml(item) for item in value]]
    if isinstance(value, bool):
        return ["bool", value]
    if isinstance(value, int):
        return ["int", value]
    if isinstance(value, str):
        return ["str", value]
    raise _Unresolved(f"a TOML value of type {type(value).__name__}")


class BoundNative(NamedTuple):
    """What a native witness binds, and what the search for its assertion reads."""

    target_text: str
    target_masked: str
    target_ns: str
    file_items: list[tuple[str, str, str, str, int, int]]
    masked: str
    mods: list[tuple[str, int, int, list[tuple[int, int, str]]]]
    included_ranges: list[tuple[int, int]]
    external: list[tuple[str, bytes, bool, str]]
    cargo_binding: str
    bound_text: str
    """The selection as text, what v4 digests."""
    raw_text: str
    """The whole witness file, which `slices` index: one list per included range."""
    slices: list[list[tuple[int, int]]]
    roles: set[tuple[str, str]]
    """Each other file read, with how: `mod`, `include` or `data`."""


class DigestIndex:
    """Cached witness and mutant content digests for one checkout or git commit."""

    def __init__(self, root: Path, revision: str | None = None, scheme: str = "v5"):
        if scheme not in SCHEMES:
            raise ValueError(f"unknown digest scheme {scheme!r}")
        self.root = root
        self.revision = revision
        self.scheme = scheme
        # v4 scans each source beside a regex-masked copy. v5 scans the
        # source without its comments beside a copy without its literals
        # either, both painted from the tokens it hashes, so that what it
        # selects and what it hashes come from one lexer.
        self._view = mask_view if scheme == "v4" else token_view
        self.source = FileSource(root, revision)
        self._native_cache: dict[
            str,
            tuple[
                str,
                str,
                str,
                list[tuple[str, int, int, list[tuple[int, int, str]]]],
                list[tuple[str, str, int, int]],
                list[tuple[str, str, str, str, int, int]],
            ],
        ] = {}
        self._mod_scan_cache: dict = {}
        self._bound_cache: dict[
            tuple[str, str, str | None, str | None, str | None],
            tuple[
                str,
                str,
                str,
                str,
                list[tuple[str, str, str, str, int, int]],
                str,
                list[tuple[str, int, int, list[tuple[int, int, str]]]],
                list[tuple[int, int]],
                list[tuple[str, bytes, bool, str]],
                str,
                str,
                list[list[tuple[int, int]]],
                set[tuple[str, str]],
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
    ) -> BoundNative | None:
        """Return bound native witness components or `None` (fail closed)."""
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
        try:
            result = self._compute_bound_native_parts(witness, rel, test)
        except (_Unresolved, UnicodeDecodeError):
            # A source that is not UTF-8 has no v4 digest either.
            result = None
        self._bound_cache[cache_key] = result
        return result

    def _compute_bound_native_parts(
        self, witness: dict, rel: str, test: str
    ) -> BoundNative | None:
        # Reject non-Rust native witnesses (fail closed).
        if not rel.endswith(".rs"):
            return None

        qualified_hint = witness.get("path") if isinstance(witness.get("path"), str) else None
        file_prefix, cargo_binding, is_root_file = _verify_cargo_target_binding(
            self.source,
            rel,
            witness.get("package") if isinstance(witness.get("package"), str) else None,
            witness.get("target") if isinstance(witness.get("target"), str) else None,
            qualified_hint=qualified_hint,
            scan_cache=self._mod_scan_cache,
            view=self._view,
        )
        if file_prefix is None or cargo_binding is None:
            return None

        cached = self._native_cache.get(rel)
        if cached is None:
            text = self.source.read_text(rel)
            if text is None:
                return None
            raw_text = text
            text, masked = self._view(text)
            attrs = _extract_attributes(text, masked)
            raw_mods = _extract_mod_blocks(text, masked, attrs)
            delim_spans = _all_delim_spans(masked)
            # Only active module-level `mod` blocks and `#[test]` functions (never inside `macro_rules!`, `fn`, etc.).
            mods, active_bodies = _active_mod_body_spans(masked, raw_mods, delim_spans)
            raw_spans = _extract_test_spans(text, masked, attrs, mods)
            spans = [
                sp
                for sp in raw_spans
                if all((d_o, d_e) in active_bodies for d_o, d_e, _ in delim_spans if d_o < sp[2] < d_e)
            ]
            file_items = _extract_file_items_indexed(text, masked, attrs, mods)
            cached = (raw_text, text, masked, mods, spans, file_items)
            self._native_cache[rel] = cached
        raw_text, text, masked, mods, spans, file_items = cached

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
        _, target_in_file_qual, target_start, target_end = target
        target_ns = "::".join(target_in_file_qual.split("::")[:-1])

        # Determine initial included range(s): either the whole file or the outermost
        # `#[cfg(test)] mod` containing `target`, expanded below to any sibling
        # `#[cfg(test)] mod` in the same file referenced via `super::` / `use`.
        cfg_test_mods = [
            (m_name, m_start, m_end)
            for m_name, m_start, m_end, m_stack in mods
            if any(_is_cfg_test_attr(a[2]) for a in m_stack)
        ]
        enclosing_cfg_test = [
            (m_start, m_end)
            for _, m_start, m_end in cfg_test_mods
            if m_start <= target_start and target_end <= m_end
        ]
        if enclosing_cfg_test:
            primary_start, primary_end = min(enclosing_cfg_test, key=lambda item: item[0])
            included_ranges: list[tuple[int, int]] = [(primary_start, primary_end)]
            # Also track sibling out-of-line `#[cfg(test)] mod <name>;` declarations
            # at module scope so `super::fixtures::valid()` binds external test helpers too.
            cfg_test_decls: list[tuple[str, int, int]] = []
            delim_local: list[tuple[int, int, str]] | None = None
            active_local: set[tuple[int, int]] | None = None
            if "mod" in masked or "include" in masked:
                delim_local = _all_delim_spans(masked)
                _, active_local = _active_mod_body_spans(masked, mods, delim_local)
            if "mod" in masked and delim_local is not None and active_local is not None:
                attrs_local = _extract_attributes(text, masked)
                for m_decl in _MOD_DECL.finditer(masked):
                    decl_pos = _item_start_with_qualifiers(masked, m_decl.start())
                    if not all(
                        (d_o, d_e) in active_local
                        for d_o, d_e, _ in delim_local
                        if d_o < decl_pos < d_e
                    ):
                        continue
                    d_stack = _attr_stack_before(attrs_local, decl_pos, masked)
                    if any(_is_cfg_test_attr(a[2]) for a in d_stack):
                        d_start = d_stack[0][0] if d_stack else decl_pos
                        cfg_test_decls.append((m_decl.group(1), d_start, m_decl.end()))
            # Expand to any sibling `#[cfg(test)] mod <name>` (inline or out-of-line)
            # in the same file referenced from the included ranges (e.g. `super::fixtures::valid()`).
            added_mod = True
            while added_mod:
                added_mod = False
                seen_words: set[str] = set()
                for r_start, r_end in included_ranges:
                    seen_words.update(_WORD_RE.findall(masked[r_start:r_end]))
                for m_name, m_start, m_end in (*cfg_test_mods, *cfg_test_decls):
                    if any(r_s <= m_start and m_end <= r_e for r_s, r_e in included_ranges):
                        continue
                    if m_name in seen_words:
                        included_ranges.append((m_start, m_end))
                        added_mod = True
            included_ranges.sort()
            # Fail closed if an active top-level `include!` sits outside the
            # `#[cfg(test)]` scope and could shadow or supply `target_ns`.
            if "include" in masked and delim_local is not None and active_local is not None:
                for inc_m in _INCLUDE_MACRO.finditer(masked):
                    if inc_m.group(1) != "include":
                        continue
                    pos = inc_m.start()
                    if any(r_s <= pos < r_e for r_s, r_e in included_ranges):
                        continue
                    if all(
                        (d_o, d_e) in active_local
                        for d_o, d_e, _ in delim_local
                        if d_o < pos < d_e
                    ):
                        return None
        else:
            included_ranges = [(0, len(text))]

        in_scope = [
            span
            for span in sorted(spans, key=lambda item: item[2])
            if any(span[3] > r_s and span[2] < r_e for r_s, r_e in included_ranges)
        ]
        kept_indices = {idx for idx, span in enumerate(in_scope) if span == target}
        non_test_masked_parts: list[str] = []
        for r_s, r_e in included_ranges:
            cursor = r_s
            for span in in_scope:
                if span[3] <= r_s or span[2] >= r_e:
                    continue
                if span[2] > cursor:
                    non_test_masked_parts.append(masked[cursor : span[2]])
                cursor = max(cursor, min(span[3], r_e))
            if cursor < r_e:
                non_test_masked_parts.append(masked[cursor:r_e])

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

        # Fixed-point closure over sibling `#[test]` functions AND external Rust
        # dependencies so `proof -> support::relay -> crate::sibling` includes
        # `sibling` in both the hashed text and reachable marker lookup.
        while True:
            parts: list[str] = []
            masked_parts: list[str] = []
            # The same selection as offsets of `text`, one list per included range.
            slices: list[list[tuple[int, int]]] = []
            for r_s, r_e in included_ranges:
                if parts:
                    parts.append("\n")
                    masked_parts.append("\n")
                range_slices: list[tuple[int, int]] = []
                slices.append(range_slices)
                cursor = r_s
                for idx, span in enumerate(in_scope):
                    if span[3] <= r_s or span[2] >= r_e:
                        continue
                    if idx in kept_indices:
                        continue
                    if span[2] > cursor:
                        parts.append(text[cursor : span[2]])
                        masked_parts.append(masked[cursor : span[2]])
                        range_slices.append((cursor, span[2]))
                    cursor = max(cursor, min(span[3], r_e))
                if cursor < r_e:
                    parts.append(text[cursor:r_e])
                    masked_parts.append(masked[cursor:r_e])
                    range_slices.append((cursor, r_e))

            bound_text = "".join(parts)
            bound_masked = "".join(masked_parts)
            external: list[tuple[str, bytes, bool, str]] = []
            roles: set[tuple[str, str]] = set()
            if not _collect_external_deps(
                self.source,
                rel,
                bound_text,
                bound_masked,
                {rel},
                {(rel, "")},
                external,
                "",
                is_crate_root=is_root_file,
                view=self._view,
                roles_out=roles,
            ):
                return None
            added_sibling = False
            if external:
                for _, raw_dep, is_rust, _ in external:
                    if is_rust:
                        _, dep_m = self._view(raw_dep.decode("utf-8", errors="replace"))
                        referenced_words.update(_WORD_RE.findall(dep_m))
                inner_changed = True
                while inner_changed:
                    inner_changed = False
                    for idx, span in enumerate(in_scope):
                        if idx not in kept_indices and span[0] in referenced_words:
                            kept_indices.add(idx)
                            referenced_words.update(_WORD_RE.findall(masked[span[2] : span[3]]))
                            inner_changed = True
                            added_sibling = True
            if not added_sibling:
                break
        external.sort(key=lambda item: (item[0], item[3]))
        return BoundNative(
            target_text=text[target_start:target_end],
            target_masked=masked[target_start:target_end],
            target_ns=target_ns,
            file_items=file_items,
            masked=masked,
            mods=mods,
            included_ranges=included_ranges,
            external=external,
            cargo_binding=cargo_binding,
            bound_text=bound_text,
            raw_text=raw_text,
            slices=slices,
            roles=roles,
        )

    def witness_reachable_text(self, claim: dict) -> str | None:
        """Text of the selected test plus helpers transitively referenced from it."""
        witness = claim.get("witness")
        if not isinstance(witness, dict) or witness.get("kind") != "native":
            return None
        bound = self._bound_native_parts(claim)
        if bound is None:
            return None
        try:
            return _extract_reachable_text(
                bound.target_text,
                bound.target_masked,
                bound.target_ns,
                bound.file_items,
                bound.masked,
                bound.mods,
                bound.included_ranges,
                bound.external,
                view=self._view,
            )
        except _Unresolved:
            return None

    def witness_digest(self, claim: dict) -> str | None:
        """The witness digest of `claim` under this index's scheme, `None` when
        its witness cannot be bound (fail closed)."""
        if self.scheme == "v4":
            return self._witness_digest_v4(claim)
        try:
            return self._witness_digest_v5(claim)
        except _Unresolved:
            return None

    def _witness_digest_v5(self, claim: dict) -> str | None:
        witness = claim.get("witness")
        if not isinstance(witness, dict) or not isinstance(witness.get("file"), str):
            return None
        selector = json.loads(_canonical_witness_selector(claim))
        kind = witness.get("kind")
        if kind == "wire":
            raw = self.source.read_bytes(witness["file"])
            if raw is None:
                return None
            try:
                parsed = tomllib.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, tomllib.TOMLDecodeError):
                return None
            check_name = None
            for entry in parsed.get("assertion", []):
                if isinstance(entry, dict) and entry.get("name") == claim.get("assertion"):
                    check_name = entry.get("check")
                    break
            if not isinstance(check_name, str):
                return None
            eval_slice = self._get_wire_evaluator_slices().get(check_name)
            if eval_slice is None:
                return None
            dependencies = [{"path": WIRE_EVALUATOR, "role": "evaluator", "content": eval_slice}]
            return canonical_digest("wire-witness-v5", selector, None, typed_toml(parsed), dependencies)
        if kind != "native":
            return None
        bound = self._bound_native_parts(claim)
        if bound is None:
            return None
        text, slices = bound.raw_text, bound.slices
        binding = json.loads(bound.cargo_binding) if bound.cargo_binding else None
        if isinstance(binding, dict) and isinstance(binding.get("chain"), list):
            for link in binding["chain"]:
                link["attrs"] = [rust_tokens(attr, "tokens") for attr in link["attrs"]]
        contents = {path: raw for path, raw, _, _ in bound.external}
        # The digest is a function of these inputs: one that another revision
        # already gave is not computed again.
        inputs = (
            json.dumps([selector, binding, slices], sort_keys=True),
            sha256_bytes(text.encode("utf-8")),
            tuple((path, role, sha256_bytes(contents.get(path, b""))) for path, role in sorted(bound.roles)),
        )
        known = _NATIVE_V5_CACHE.get(inputs)
        if known is not None:
            return known
        lexed = _require_file(text)
        body = [_canonical_tokens(lexed["tokens"], _Intervals(intervals), lexed["omit"]) for intervals in slices]
        dependencies = []
        for path in sorted({path for path, _ in bound.roles}):
            raw = contents.get(path)
            if raw is None:
                raise _Unresolved(f"dependency {path} was not read")
            path_roles = {role for p, role in bound.roles if p == path}
            if "data" in path_roles:
                dependencies.append({"path": path, "role": "data", "content": sha256_bytes(raw)})
            if path_roles & {"mod", "include"}:
                try:
                    dep_text = raw.decode("utf-8")
                except UnicodeDecodeError as error:
                    raise _Unresolved(f"{path} is not UTF-8") from error
                if "mod" in path_roles:
                    _require_file(dep_text)
                dependencies.append({"path": path, "role": "rust", "content": rust_tokens(dep_text, "source")})
        digest = canonical_digest("native-witness-v5", selector, binding, body, dependencies)
        _NATIVE_V5_CACHE[inputs] = digest
        return digest

    def _witness_digest_v4(self, claim: dict) -> str | None:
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
                b"wire-witness-v4\0"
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
        bound_text, external, cargo_binding = bound.bound_text, bound.external, bound.cargo_binding
        hasher = hashlib.sha256()
        hasher.update(b"native-witness-v4\0")
        hasher.update(selector.encode("utf-8"))
        hasher.update(b"\0cargo:")
        hasher.update(cargo_binding.encode("utf-8"))
        hasher.update(b"\0")
        hasher.update(bound_text.encode("utf-8"))
        seen_dep_paths: set[str] = set()
        for dep_path, dep_bytes, _, _ in external:
            if dep_path in seen_dep_paths:
                continue
            seen_dep_paths.add(dep_path)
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
            "runtime-code-v5",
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
