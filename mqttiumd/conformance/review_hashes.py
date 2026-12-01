"""Content digests binding a claim's `reviewed` record to its witness and mutant.

Each reviewed claim carries two SHA-256 digests (`witness` and `mutant`) bound
to the claim selector (`version`, `statement`, `assertion`, witness/mutant
selectors) and the exact code reviewed:

- Wire witness: the `.toml` witness file.
- Native witness: the selected `#[test]` function (resolved by qualified path
  when present), all non-test helpers in the enclosing test file or
  `#[cfg(test)]` module, any called sibling `#[test]` functions, and any
  referenced external `mod <name>;` / `include*!` files. Unresolvable
  dependencies fail closed (`None`).
- Diff mutant: the `.mutant` patch file.
- Runtime mutant: the core selection machinery of `mutant.rs`, the mutant's
  declaration, the transitive caller/callee closure of its items in `mutant.rs`
  (including helpers invoked from matched call sites such as `with_alias`), and
  every `#[cfg(... feature = "mutants" ...)]` site with its full attribute
  stack and enclosing `#[cfg(...)]` attributes.

All Rust scanning runs on a comment- and literal-masked copy of the source with
identical byte/character offsets so raw strings or comments cannot forge or
hide items. Standard library only.
"""

from __future__ import annotations

import hashlib
import json
import re
import subprocess
from pathlib import Path

MUTANT_SOURCE = "mqttiumd/crates/mqttiumd/src/mutant.rs"
RUNTIME_SRC = "mqttiumd/crates/mqttiumd/src"
ATTRIBUTE_WINDOW = 4

_VARIANT_DEF = re.compile(
    r'^[ \t]*([A-Z][A-Za-z0-9]*)\s*=>\s*"([a-z0-9-]+)",\s*\n(?:[ \t]*"[^\n]*";[ \t]*\n)?',
    re.M,
)
_FN_DEF = re.compile(
    r"(?:(?<![A-Za-z0-9_])pub(?:\([^)]*\))?\s+)?(?:(?<![A-Za-z0-9_])(?:const|async|unsafe)\s+)*(?<![A-Za-z0-9_])fn\s+([A-Za-z_][A-Za-z0-9_]*)\s*[(<]"
)
_CONST_STATIC_DEF = re.compile(
    r"^[ \t]*(?:pub(?:\([^)]*\))?\s+)?(?:const|static)\s+(?:mut\s+)?([A-Z0-9_]+)\s*:",
    re.M,
)
_MOD_BLOCK_DEF = re.compile(
    r"(?:(?<![A-Za-z0-9_])pub(?:\([^)]*\))?\s+)?(?<![A-Za-z0-9_])mod\s+([A-Za-z_][A-Za-z0-9_]*)\s*\{"
)
_MOD_DECL = re.compile(
    r"^[ \t]*(?:pub(?:\([^)]*\))?\s+)?mod\s+([A-Za-z_][A-Za-z0-9_]*)\s*;",
    re.M,
)
_INCLUDE_MACRO = re.compile(r"\b(include|include_str|include_bytes)\s*!\s*\(")
_WORD_RE = re.compile(r"\b[A-Za-z_][A-Za-z0-9_]*\b")
_DIRECT_VARIANT_RE = re.compile(r"\bMutant::([A-Z][A-Za-z0-9]*)\b")
_MUTANT_CALL_RE = re.compile(r"\bmutant::([A-Za-z_][A-Za-z0-9_]*)\b")
_PATH_ATTR_RE = re.compile(r'^#\[\s*path\s*=\s*"([^"]+)"\s*\]\Z', re.S)

_RUST_LEX = re.compile(
    r"//[^\n]*"
    r"|/\*"
    r'|(?<![A-Za-z0-9_])(?:b|c)?r(#*)"'
    r'|(?<![A-Za-z0-9_])(?:b|c)?"(?:\\.|[^"\\])*"'
    r"|(?<![A-Za-z0-9_])b?'(?:\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F_]+\}|.)|[^'\\])'"
)
_PUNCT_RE = re.compile(r"[{}()\[\];,]")

# Core selection machinery of `mutant.rs` hashed into every runtime mutant
# digest, never excluded from mutant integrity checks.
_MUTANT_CORE_ITEMS = frozenset({
    "ALL",
    "VARIABLE",
    "active",
    "any_of",
    "does",
    "name",
    "named",
    "selected",
})
_MUTANT_TEST_ITEMS = frozenset({
    "every_mutant_has_a_distinct_name_that_finds_it",
    "every_property_a_mutant_inserts_is_well_formed",
})


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _blank_preserving_newlines(segment: str) -> str:
    return re.sub(r"[^\n]", " ", segment)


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
            # Keep outer quotes as spaces so raw string text cannot match anything.
            out.append(_blank_preserving_newlines(text[match.start() : end]))
            pos = end
        else:
            out.append(_blank_preserving_newlines(token))
            pos = match.end()
    masked = "".join(out)
    assert len(masked) == len(text)
    return masked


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
    if 'feature = "mutants"' not in re.sub(r"\s+", " ", attr_text):
        return False
    compact = re.sub(r"\s+", "", attr_text)
    return compact != '#[cfg(not(feature="mutants"))]'


def _is_test_attr(attr_text: str) -> bool:
    compact = re.sub(r"\s+", "", attr_text)
    return compact in ("#[test]", "#[core::prelude::v1::test]", "#[std::prelude::v1::test]")


def _is_cfg_test_attr(attr_text: str) -> bool:
    compact = re.sub(r"\s+", "", attr_text)
    return compact == "#[cfg(test)]"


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
        stack = _attr_stack_before(attrs, match.start(), masked)
        start = stack[0][0] if stack else match.start()
        mods.append((name, start, end, stack))
    return mods


def _extract_test_spans(
    text: str,
    masked: str,
    attrs: list[tuple[int, int, str]],
    mods: list[tuple[str, int, int, list[tuple[int, int, str]]]],
) -> list[tuple[str, str, int, int]]:
    """All `#[test]` functions as `(short_name, qualified_path, start, end)`."""
    spans: list[tuple[str, str, int, int]] = []
    for match in _FN_DEF.finditer(masked):
        name = match.group(1)
        stack = _attr_stack_before(attrs, match.start(), masked)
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
        start = stack[0][0] if stack else match.start()
        enclosing = [m[0] for m in sorted(mods, key=lambda item: item[1]) if m[1] <= start and end <= m[2]]
        qualified = "::".join([*enclosing, name])
        spans.append((name, qualified, start, end))
    return spans


def _extract_mutant_items(text: str, masked: str) -> dict[str, list[str]]:
    items: dict[str, list[str]] = {}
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
        items.setdefault(name, []).append(text[match.start() : end])
    for match in _CONST_STATIC_DEF.finditer(masked):
        name = match.group(1)
        pos = match.end()
        brace = paren = bracket = 0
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
                items.setdefault(name, []).append(text[match.start() : tok_pos + 1])
                break
    return items


def _extract_macro_def(text: str, masked: str, name: str) -> str:
    match = re.search(rf"^[ \t]*macro_rules!\s+{re.escape(name)}\s*\{{", masked, re.M)
    if not match:
        return ""
    end = _matching_delim(masked, match.end() - 1, "{", "}")
    return text[match.start() : end]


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
        # Walk past stacked attributes to the attributed item's first `{` before `;` or `,`.
        pos = a_end
        paren = bracket = 0
        body_open = None
        for ch, tok_pos in _scan_punct(masked, pos):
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


def _statement_end_after_attrs(masked: str, item_start: int) -> int:
    """End offset of the Rust statement/item/match-arm starting at `item_start`."""
    lead = masked[item_start:].lstrip()
    is_block_stmt = bool(
        re.match(r"(?:(?:pub(?:\([^)]*\))?\s+)?(?:const\s+|async\s+|unsafe\s+)*(?:fn|mod|impl|struct|enum|trait)\b|if\b|match\b|loop\b|while\b|for\b|unsafe\b|\{)", lead)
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
                    # Struct pattern in a match arm: `Variant { field } if guard => { ... }`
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
    `(start, end, full_site_text_with_attrs_and_enclosing_cfgs, masked_body)`."""
    attrs = _extract_attributes(text, masked)
    enclosing_cfgs = _extract_enclosing_cfg_scopes(text, masked, attrs)
    sites: list[tuple[int, int, str, str]] = []
    seen_item_starts: set[int] = set()
    for a_start, a_end, a_text in attrs:
        if not _is_positive_mutants_cfg(a_text):
            continue
        # Expand forward across any remaining stacked attributes to find the item start.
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
        # Full contiguous attribute stack immediately preceding `stack_end`
        # (includes any `#[cfg(target_arch = ...)]` placed ABOVE `#[cfg(feature = "mutants")]`).
        full_stack = _attr_stack_before(attrs, stack_end, masked)
        site_start = full_stack[0][0] if full_stack else a_start
        site_end = _statement_end_after_attrs(masked, stack_end)
        parents = [
            cfg_txt
            for sc_start, sc_end, cfg_txt in enclosing_cfgs
            if sc_start < site_start and site_end <= sc_end
        ]
        raw_site = text[site_start:site_end]
        header = ("\n".join(parents) + "\n") if parents else ""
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


def _resolve_mod_file(
    source: FileSource,
    current_rel: str,
    mod_name: str,
    path_attr: str | None,
) -> str | None:
    current = Path(current_rel)
    parent = current.parent
    if path_attr is not None:
        candidate = (parent / path_attr).as_posix()
        return candidate if source.read_bytes(candidate) is not None else None
    stem = current.stem
    candidates = [
        (parent / f"{mod_name}.rs").as_posix(),
        (parent / mod_name / "mod.rs").as_posix(),
    ]
    if stem not in ("lib", "main", "mod"):
        candidates.insert(0, (parent / stem / f"{mod_name}.rs").as_posix())
        candidates.insert(1, (parent / stem / mod_name / "mod.rs").as_posix())
    for candidate in candidates:
        if source.read_bytes(candidate) is not None:
            return candidate
    return None


def _collect_external_deps(
    source: FileSource,
    current_rel: str,
    text: str,
    masked: str,
    visited: set[str],
    collected: list[tuple[str, bytes]],
) -> bool:
    """Resolve `mod <name>;` and `include*!(...)` in `masked`. Returns False if
    any dependency cannot be resolved (caller fails closed)."""
    attrs = _extract_attributes(text, masked)
    for match in _MOD_DECL.finditer(masked):
        mod_name = match.group(1)
        stack = _attr_stack_before(attrs, match.start(), masked)
        path_attr = None
        for _, _, a_text in stack:
            pm = _PATH_ATTR_RE.match(a_text.strip())
            if pm:
                path_attr = pm.group(1)
        target = _resolve_mod_file(source, current_rel, mod_name, path_attr)
        if target is None:
            return False
        if target not in visited:
            visited.add(target)
            raw = source.read_bytes(target)
            if raw is None:
                return False
            collected.append((target, raw))
            dep_text = raw.decode("utf-8")
            dep_masked = mask_rust(dep_text)
            if not _collect_external_deps(source, target, dep_text, dep_masked, visited, collected):
                return False
    for match in _INCLUDE_MACRO.finditer(masked):
        open_pos = match.end() - 1
        try:
            close_pos = _matching_delim(masked, open_pos, "(", ")")
        except ValueError:
            return False
        arg = text[open_pos + 1 : close_pos - 1].strip()
        lit = re.fullmatch(r'"([^"]+)"', arg)
        if not lit:
            return False
        target = (Path(current_rel).parent / lit.group(1)).as_posix()
        raw = source.read_bytes(target)
        if raw is None:
            return False
        if target not in visited:
            visited.add(target)
            collected.append((target, raw))
            if match.group(1) == "include":
                dep_text = raw.decode("utf-8")
                dep_masked = mask_rust(dep_text)
                if not _collect_external_deps(source, target, dep_text, dep_masked, visited, collected):
                    return False
    return True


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
            ],
        ] = {}
        self._runtime_loaded = False
        self._core_infra_text = ""
        self._variant_decls: dict[str, tuple[str, str]] = {}
        self._mutant_items: dict[str, list[str]] = {}
        self._item_words: dict[str, set[str]] = {}
        self._cfg_sites: list[tuple[str, str, set[str], set[str], set[str]]] = []
        self._cfg_helper_fns: dict[tuple[str, str], tuple[str, set[str], set[str]]] = {}
        self._runtime_digests: dict[str, str | None] = {}

    def _load_runtime_mutants(self) -> None:
        if self._runtime_loaded:
            return
        self._runtime_loaded = True
        text = self.source.read_text(MUTANT_SOURCE)
        if text is None:
            return
        masked = mask_rust(text)
        for match in _VARIANT_DEF.finditer(text):
            # Ignore matches inside comments/strings (where masked is blank).
            if masked[match.start() : match.start() + 30].strip() == "":
                continue
            variant, name = match.group(1), match.group(2)
            self._variant_decls[name] = (variant, match.group(0).strip())
        self._mutant_items = _extract_mutant_items(text, masked)
        macro_text = _extract_macro_def(text, masked, "mutants")
        core_parts = [macro_text]
        for core_name in sorted(_MUTANT_CORE_ITEMS):
            if core_name in self._mutant_items:
                core_parts.append("\n".join(self._mutant_items[core_name]))
        self._core_infra_text = "\n---\n".join(p for p in core_parts if p)

        for item, bodies in self._mutant_items.items():
            if item in _MUTANT_TEST_ITEMS:
                continue
            words: set[str] = set()
            for body in bodies:
                words.update(_WORD_RE.findall(mask_rust(body)))
            self._item_words[item] = words

        for rel in self.source.list_rs_files(RUNTIME_SRC):
            if rel == MUTANT_SOURCE:
                continue
            file_text = self.source.read_text(rel)
            if file_text is None or "mutants" not in file_text:
                continue
            file_masked = mask_rust(file_text)
            for _, _, full_site, site_masked in _extract_cfg_mutants_sites(file_text, file_masked):
                direct_variants = set(_DIRECT_VARIANT_RE.findall(site_masked))
                called_mutant_syms = set(_MUTANT_CALL_RE.findall(site_masked))
                site_words = set(_WORD_RE.findall(site_masked))
                self._cfg_sites.append((rel, full_site, direct_variants, called_mutant_syms, site_words))
                # Track file-local `#[cfg(feature = "mutants")] fn helper(...)` definitions
                # so sites delegating to them pull them in transitively.
                fn_match = _FN_DEF.search(site_masked)
                if fn_match:
                    self._cfg_helper_fns[(rel, fn_match.group(1))] = (
                        full_site,
                        called_mutant_syms,
                        site_words,
                    )

    def _bound_native_parts(self, claim: dict) -> tuple[str, list[tuple[str, bytes]]] | None:
        witness = claim.get("witness")
        if not isinstance(witness, dict) or not isinstance(witness.get("file"), str):
            return None
        rel = witness["file"]
        test = witness.get("test")
        if not isinstance(test, str) or not test:
            return None
        if not rel.endswith(".rs"):
            raw = self.source.read_bytes(rel)
            return None if raw is None else (raw.decode("utf-8"), [])
        cached = self._native_cache.get(rel)
        if cached is None:
            text = self.source.read_text(rel)
            if text is None:
                return None
            masked = mask_rust(text)
            attrs = _extract_attributes(text, masked)
            mods = _extract_mod_blocks(text, masked, attrs)
            spans = _extract_test_spans(text, masked, attrs, mods)
            cached = (text, masked, mods, spans)
            self._native_cache[rel] = cached
        text, masked, mods, spans = cached
        qualified_hint = witness.get("path") if isinstance(witness.get("path"), str) else None
        matching = [span for span in spans if span[0] == test]
        if len(matching) > 1:
            if qualified_hint:
                exact = [span for span in matching if span[1] == qualified_hint]
                if len(exact) == 1:
                    matching = exact
                else:
                    matching = [
                        span
                        for span in matching
                        if span[1] == qualified_hint or span[1].endswith("::" + qualified_hint)
                    ]
        if len(matching) != 1:
            return None
        target = matching[0]
        _, _, target_start, target_end = target
        # Narrow to the innermost enclosing `#[cfg(test)] mod ...` block when present (e.g. codec.rs).
        scope_start, scope_end = 0, len(text)
        cfg_test_mods = [
            (m_start, m_end)
            for _, m_start, m_end, m_stack in mods
            if any(_is_cfg_test_attr(a[2]) for a in m_stack) and m_start <= target_start and target_end <= m_end
        ]
        if cfg_test_mods:
            scope_start, scope_end = max(cfg_test_mods, key=lambda item: item[0])

        in_scope = [
            span
            for span in sorted(spans, key=lambda item: item[2])
            if span[3] > scope_start and span[2] < scope_end
        ]
        # Keep non-test code + target test + any sibling #[test] transitively referenced.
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
        external: list[tuple[str, bytes]] = []
        if not _collect_external_deps(self.source, rel, bound_text, bound_masked, {rel}, external):
            return None
        external.sort(key=lambda item: item[0])
        return bound_text, external

    def witness_bound_text(self, claim: dict) -> str | None:
        """Combined text of a native witness and its resolved external helpers."""
        witness = claim.get("witness")
        if not isinstance(witness, dict) or witness.get("kind") != "native":
            return None
        bound = self._bound_native_parts(claim)
        if bound is None:
            return None
        bound_text, external = bound
        extra = "\n".join(raw.decode("utf-8", errors="replace") for _, raw in external)
        return bound_text + ("\n" + extra if extra else "")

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
            return sha256_bytes(b"wire-witness-v2\0" + selector.encode("utf-8") + b"\0" + raw)
        if kind != "native":
            return None
        bound = self._bound_native_parts(claim)
        if bound is None:
            return None
        bound_text, external = bound
        hasher = hashlib.sha256()
        hasher.update(b"native-witness-v2\0")
        hasher.update(selector.encode("utf-8"))
        hasher.update(b"\0")
        hasher.update(bound_text.encode("utf-8"))
        for dep_path, dep_bytes in external:
            hasher.update(b"\0dep:")
            hasher.update(dep_path.encode("utf-8"))
            hasher.update(b"\0")
            hasher.update(dep_bytes)
        return hasher.hexdigest()

    def _runtime_code_digest(self, name: str) -> str | None:
        if name in self._runtime_digests:
            return self._runtime_digests[name]
        self._load_runtime_mutants()
        entry = self._variant_decls.get(name)
        if entry is None:
            self._runtime_digests[name] = None
            return None
        variant, decl = entry
        non_core_items = set(self._item_words) - _MUTANT_CORE_ITEMS

        # Seed with items in mutant.rs mentioning `variant`, then expand callers AND callees.
        reached: set[str] = {
            item for item in non_core_items if variant in self._item_words[item]
        }
        # Track sites and transitively pull in any `mutant::*` callee or local cfg(mutants) helper.
        matched_site_indices: set[int] = set()
        matched_local_helpers: set[tuple[str, str]] = set()

        changed = True
        while changed:
            changed = False
            # Callers & callees inside mutant.rs (excluding core infra, always hashed separately).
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
            # Match #[cfg(... mutants ...)] sites calling this variant or any reached mutant.rs item.
            for idx, (rel, _, direct_variants, called_syms, site_words) in enumerate(self._cfg_sites):
                if idx in matched_site_indices:
                    continue
                if variant in direct_variants or not reached.isdisjoint(called_syms):
                    matched_site_indices.add(idx)
                    changed = True
                    # Pull every `mutant::sym` called anywhere in the matched site (e.g. `with_alias`).
                    for sym in called_syms & non_core_items:
                        if sym not in reached:
                            reached.add(sym)
                    # Pull any file-local `#[cfg(feature = "mutants")] fn` called by this site.
                    for (h_rel, h_name), (_, h_mut_syms, h_words) in self._cfg_helper_fns.items():
                        if h_rel == rel and h_name in site_words and (h_rel, h_name) not in matched_local_helpers:
                            matched_local_helpers.add((h_rel, h_name))
                            for sym in h_mut_syms & non_core_items:
                                if sym not in reached:
                                    reached.add(sym)
            # Transitive local helpers calling other local helpers in the same file.
            for h_rel, h_name in list(matched_local_helpers):
                _, _, h_words = self._cfg_helper_fns[(h_rel, h_name)]
                for (other_rel, other_name), (_, o_mut_syms, _) in self._cfg_helper_fns.items():
                    if other_rel == h_rel and other_name in h_words and (other_rel, other_name) not in matched_local_helpers:
                        matched_local_helpers.add((other_rel, other_name))
                        changed = True
                        for sym in o_mut_syms & non_core_items:
                            if sym not in reached:
                                reached.add(sym)

        if not matched_site_indices:
            self._runtime_digests[name] = None
            return None

        helpers = [
            f"{sym}\n" + "\n".join(self._mutant_items[sym])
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
            "runtime-code-v2",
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
