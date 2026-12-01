"""Content digests binding a claim's `reviewed` record to its witness and mutant.

Editing a claim's witness (the test itself, any shared helper in its test
file/module, or its wire `.toml` file) or its mutant (a `.mutant` patch, or
the runtime mutant's definition/helpers in `mutant.rs` and its
`#[cfg(feature = "mutants")]` sites) changes these SHA-256 digests so
`check.py` automatically demotes the stale review.

Editing unrelated production code outside `#[cfg(feature = "mutants")]` or an
unrelated `#[test]` function in the same witness file does not change them.
Standard library only.
"""

from __future__ import annotations

import hashlib
import re
from pathlib import Path

MUTANT_SOURCE = "mqttiumd/crates/mqttiumd/src/mutant.rs"
RUNTIME_SRC = "mqttiumd/crates/mqttiumd/src"
ATTRIBUTE_WINDOW = 4

_VARIANT_DEF = re.compile(r'^[ \t]*([A-Z][A-Za-z0-9]*)\s*=>\s*"([a-z0-9-]+)",\s*\n(?:[ \t]*"[^\n]*";[ \t]*\n)?', re.M)
_FN_DEF = re.compile(r"^[ \t]*(?:pub(?:\([^)]*\))?\s+)?(?:const\s+|async\s+)?fn\s+([A-Za-z_][A-Za-z0-9_]*)\s*[(<]", re.M)
_CONST_DEF = re.compile(r"^[ \t]*(?:pub(?:\([^)]*\))?\s+)?const\s+([A-Z0-9_]+)\s*:", re.M)
_CFG_MUTANTS = re.compile(r'^[ \t]*#\[cfg\((?!not\()[^\]\n]*feature\s*=\s*"mutants"[^\]\n]*\)\][ \t]*\n', re.M)
_CFG_TEST_MOD = re.compile(
    r"^[ \t]*#\[cfg\(test\)\][ \t]*\n(?:[ \t]*#\[[^\n]*\][ \t]*\n)*[ \t]*(?:pub(?:\([^)]*\))?\s+)?mod\s+[A-Za-z_][A-Za-z0-9_]*\s*\{",
    re.M,
)
_CONTINUATION = re.compile(r"(?:else\b|if\b|=>|\||&&|\|\||\.[A-Za-z_])")
_MUTANT_INFRA_ITEMS = frozenset({
    "ALL",
    "VARIABLE",
    "active",
    "any_of",
    "does",
    "every_mutant_has_a_distinct_name_that_finds_it",
    "every_property_a_mutant_inserts_is_well_formed",
    "name",
    "named",
    "selected",
})


_RUST_TOKEN = re.compile(
    r"//[^\n]*"
    r"|/\*"
    r'|(?<![A-Za-z0-9_])b?r(#*)"'
    r'|"(?:\\.|[^"\\])*"'
    r"|'(?:\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F_]+\}|.)|[^'\\])'"
    r"|([{}()\[\];,])"
)


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _scan_rust_tokens(text: str, start: int = 0):
    """Yield `(char, absolute_offset)` for structural punctuation outside comments/literals."""
    length = len(text)
    pos = start
    while pos < length:
        match = _RUST_TOKEN.search(text, pos)
        if match is None:
            return
        punct = match.group(2)
        if punct is not None:
            yield punct, match.start()
            pos = match.end()
            continue
        token = match.group(0)
        if token == "/*":
            depth = 1
            pos = match.end()
            while pos < length and depth > 0:
                if text[pos : pos + 2] == "/*":
                    depth += 1
                    pos += 2
                elif text[pos : pos + 2] == "*/":
                    depth -= 1
                    pos += 2
                else:
                    pos += 1
            continue
        hashes = match.group(1)
        if hashes is not None:
            closing = '"' + "#" * len(hashes)
            end = text.find(closing, match.end())
            pos = length if end == -1 else end + len(closing)
            continue
        pos = match.end()


def _matching_brace(text: str, open_pos: int) -> int:
    depth = 0
    for ch, pos in _scan_rust_tokens(text, open_pos):
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return pos + 1
    raise ValueError("unclosed brace in Rust source")


def _extract_test_spans(text: str) -> list[tuple[str, int, int]]:
    """All `#[test]`-attributed Rust functions as `(name, start, end)` byte/char spans."""
    lines = text.splitlines(keepends=True)
    offsets: list[int] = []
    pos = 0
    for line in lines:
        offsets.append(pos)
        pos += len(line)
    spans: list[tuple[str, int, int]] = []
    for idx, line in enumerate(lines):
        match = _FN_DEF.match(line)
        if not match:
            continue
        attr_start = None
        for back in range(idx - 1, max(-1, idx - ATTRIBUTE_WINDOW - 1), -1):
            stripped = lines[back].strip()
            if stripped == "#[test]":
                attr_start = back
                break
            if stripped and not stripped.startswith(("#[", "//")):
                break
        if attr_start is None:
            continue
        while attr_start > 0 and lines[attr_start - 1].strip().startswith(("#[", "///")):
            attr_start -= 1
        fn_pos = offsets[idx] + match.end() - 1
        paren = 0
        body_open = None
        for ch, pos in _scan_rust_tokens(text, fn_pos):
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
        end = _matching_brace(text, body_open)
        spans.append((match.group(1), offsets[attr_start], end))
    return spans


def _extract_cfg_test_mods(text: str) -> list[tuple[int, int]]:
    mods: list[tuple[int, int]] = []
    for match in _CFG_TEST_MOD.finditer(text):
        end = _matching_brace(text, match.end() - 1)
        mods.append((match.start(), end))
    return mods


def _extract_mutant_items(text: str) -> dict[str, list[str]]:
    items: dict[str, list[str]] = {}
    for match in _FN_DEF.finditer(text):
        name = match.group(1)
        fn_pos = match.end() - 1
        paren = 0
        body_open = None
        for ch, pos in _scan_rust_tokens(text, fn_pos):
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
        end = _matching_brace(text, body_open)
        items.setdefault(name, []).append(text[match.start() : end])
    for match in _CONST_DEF.finditer(text):
        name = match.group(1)
        pos = match.end()
        brace = paren = bracket = 0
        for ch, tok_pos in _scan_rust_tokens(text, pos):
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
                items.setdefault(name, []).append(text[match.start() : tok_pos + 1])
                break
    return items


def _extract_cfg_mutants_blocks(text: str) -> list[str]:
    blocks: list[str] = []
    for match in _CFG_MUTANTS.finditer(text):
        start = match.start()
        pos = match.end()
        while True:
            extra = re.match(r"[ \t]*#\[[^\n]*\][ \t]*\n", text[pos:])
            if not extra:
                break
            pos += extra.end()
        brace = paren = bracket = 0
        end = None
        for ch, tok_pos in _scan_rust_tokens(text, pos):
            if ch == "(":
                paren += 1
            elif ch == ")":
                paren -= 1
                if paren < 0:
                    end = tok_pos
                    break
            elif ch == "[":
                bracket += 1
            elif ch == "]":
                bracket -= 1
            elif ch == "{":
                brace += 1
            elif ch == "}":
                brace -= 1
                if brace == 0 and paren == 0 and bracket == 0:
                    tail = text[tok_pos + 1 : tok_pos + 64].lstrip()
                    if _CONTINUATION.match(tail):
                        continue
                    end = tok_pos + (2 if text[tok_pos + 1 : tok_pos + 2] in (";", ",") else 1)
                    break
                if brace < 0:
                    end = tok_pos
                    break
            elif ch in (";", ",") and brace == 0 and paren == 0 and bracket == 0:
                end = tok_pos + 1
                break
        if end is None:
            end = len(text)
        blocks.append(text[start:end])
    return blocks


class DigestIndex:
    """Cached witness and mutant content digests for one checkout."""

    def __init__(self, root: Path):
        self.root = root
        self._native_cache: dict[Path, tuple[str, list[tuple[str, int, int]], list[tuple[int, int]]]] = {}
        self._runtime_loaded = False
        self._variant_decls: dict[str, tuple[str, str]] = {}
        self._mutant_items: dict[str, list[str]] = {}
        self._item_words: dict[str, set[str]] = {}
        self._cfg_sites: list[tuple[str, str, set[str], set[str]]] = []
        self._runtime_digests: dict[str, str | None] = {}

    def _load_runtime_mutants(self) -> None:
        if self._runtime_loaded:
            return
        self._runtime_loaded = True
        mutant_path = self.root / MUTANT_SOURCE
        if not mutant_path.is_file():
            return
        text = mutant_path.read_text(encoding="utf-8")
        for match in _VARIANT_DEF.finditer(text):
            variant, name = match.group(1), match.group(2)
            self._variant_decls[name] = (variant, match.group(0).strip())
        self._mutant_items = _extract_mutant_items(text)
        word_re = re.compile(r"\b[A-Za-z_][A-Za-z0-9_]*\b")
        for item, bodies in self._mutant_items.items():
            if item not in _MUTANT_INFRA_ITEMS:
                words: set[str] = set()
                for body in bodies:
                    words.update(word_re.findall(body))
                self._item_words[item] = words
        direct_re = re.compile(r"\bMutant::([A-Z][A-Za-z0-9]*)\b")
        helper_re = re.compile(r"\bmutant::([A-Za-z_][A-Za-z0-9_]*)\b")
        src_dir = self.root / RUNTIME_SRC
        if src_dir.is_dir():
            for path in sorted(src_dir.rglob("*.rs")):
                if path == mutant_path:
                    continue
                rel = path.relative_to(self.root).as_posix()
                for block in _extract_cfg_mutants_blocks(path.read_text(encoding="utf-8")):
                    self._cfg_sites.append((
                        rel,
                        block,
                        set(direct_re.findall(block)),
                        set(helper_re.findall(block)),
                    ))

    def witness_digest(self, claim: dict) -> str | None:
        witness = claim.get("witness")
        if not isinstance(witness, dict) or not isinstance(witness.get("file"), str):
            return None
        path = self.root / witness["file"]
        if not path.is_file():
            return None
        kind = witness.get("kind")
        if kind == "wire":
            return sha256_bytes(path.read_bytes())
        if kind != "native":
            return None
        test = witness.get("test")
        if not isinstance(test, str) or not test:
            return None
        if path.suffix != ".rs":
            return sha256_bytes(path.read_bytes())
        cached = self._native_cache.get(path)
        if cached is None:
            text = path.read_text(encoding="utf-8")
            cached = (text, _extract_test_spans(text), _extract_cfg_test_mods(text))
            self._native_cache[path] = cached
        text, spans, mods = cached
        matching = [span for span in spans if span[0] == test]
        if len(matching) != 1:
            return None
        _, target_start, target_end = matching[0]
        scope_start, scope_end = 0, len(text)
        for mod_start, mod_end in mods:
            if mod_start <= target_start and target_end <= mod_end:
                scope_start, scope_end = mod_start, mod_end
                break
        # Keep every non-test helper in the enclosing file/module plus this test alone.
        parts: list[str] = []
        cursor = scope_start
        for name, span_start, span_end in sorted(spans, key=lambda item: item[1]):
            if span_end <= scope_start or span_start >= scope_end:
                continue
            if name == test:
                continue
            if span_start > cursor:
                parts.append(text[cursor:span_start])
            cursor = max(cursor, span_end)
        if cursor < scope_end:
            parts.append(text[cursor:scope_end])
        payload = f"native-witness-v1\0{test}\0{''.join(parts)}".encode("utf-8")
        return sha256_bytes(payload)

    def mutant_digest(self, claim: dict) -> str | None:
        mutant = claim.get("mutant")
        if not isinstance(mutant, dict):
            return None
        if set(mutant) == {"diff"} and isinstance(mutant["diff"], str):
            path = self.root / mutant["diff"]
            return sha256_bytes(path.read_bytes()) if path.is_file() else None
        if set(mutant) != {"runtime"} or not isinstance(mutant["runtime"], str):
            return None
        name = mutant["runtime"]
        if name in self._runtime_digests:
            return self._runtime_digests[name]
        self._load_runtime_mutants()
        entry = self._variant_decls.get(name)
        if entry is None:
            self._runtime_digests[name] = None
            return None
        variant, decl = entry
        reached: set[str] = {
            item for item, words in self._item_words.items() if variant in words
        }
        changed = True
        while changed:
            changed = False
            for item, words in self._item_words.items():
                if item not in reached and not reached.isdisjoint(words):
                    reached.add(item)
                    changed = True
        sites = [
            f"{rel}\n{block}"
            for rel, block, direct_variants, called_helpers in self._cfg_sites
            if variant in direct_variants or not reached.isdisjoint(called_helpers)
        ]
        helpers = [
            f"{sym}\n" + "\n".join(self._mutant_items[sym])
            for sym in sorted(reached)
        ]
        payload = "\0".join([
            "runtime-mutant-v1",
            name,
            decl,
            "\n---\n".join(helpers),
            "\n---\n".join(sites),
        ]).encode("utf-8")
        digest = sha256_bytes(payload)
        self._runtime_digests[name] = digest
        return digest

    def for_claim(self, claim: dict) -> tuple[str | None, str | None]:
        return self.witness_digest(claim), self.mutant_digest(claim)
