"""Text heuristics on a TLA+ module, for ``check_models.py``.

They read the module as text, with its comments blanked out; they do not
parse TLA+. Each finding is a pair ``(subject, message)``; a sidecar may
suppress one only by a ``lint_exceptions`` entry naming its rule, its
subject and a reason.

``case-guards`` (:func:`case_findings`)
    Recognises: every ``CASE`` keyword; its arms are separated by ``[]`` at
    bracket depth 0 and its guard is the text before the arm's first ``->``
    at depth 0. The CASE goes on while the next line starts with ``[]`` or
    is indented deeper than the line the CASE starts on, and stops at a
    blank line, at a line no deeper than that line, at a bracket that
    closes an enclosing expression, or at a nested ``CASE``. A CASE of two
    arms or more (``OTHER`` not counted) is accepted only when every guard
    is ``d = literal`` with the same discriminant ``d`` (a name, possibly
    indexed: ``x``, ``x[p]``, ``st.w``) and distinct literals (a string, an
    integer, ``TRUE``, ``FALSE``); ``OTHER`` is allowed. The subject is the
    operator that holds the CASE.
    Cannot: see that guards of another shape are exclusive (``x < 1`` and
    ``x >= 1``: rewrite with IF, or suppress with a reason); read the arms
    of an outer CASE past a nested one; follow a CASE laid out against the
    rule above.

``mutant-only-state`` (:func:`mutant_only_findings`)
    A mutant region is the THEN part of ``IF <c> THEN ... ELSE`` (the ELSE
    part when ``<c>`` uses ``#``), and the arm of a CASE, whose condition
    only tests the constant ``Mutation`` (``=``, ``#``, ``\\in``, joined by
    ``\\/``); and the conjunction list holding a conjunct
    ``/\\ Mutation = "..."`` or ``/\\ Mutation \\in {...}``. The operators
    reachable from ``Init`` and ``Next`` are the specification; those
    reachable only from the checked invariants are what the invariants read.
    Findings: a variable whose every primed write (``v' =``, ``v' \\in``)
    lies in a mutant region; a string literal whose every occurrence in the
    specification lies in a mutant region (mutation names excluded); each
    one read by an invariant. An invariant that reads ``Mutation`` itself is
    a finding. Occurrences in a type membership (``v \\in ...``, and the
    literals of a set enumeration after ``\\in``) do not count as reads. The
    subject is the variable, the literal with its quotes, or ``Mutation``.
    Cannot: follow a value built by an operator called from a mutant region
    and assigned elsewhere; see a region whose condition mixes ``Mutation``
    with other tests (it is not a region); decide whether an invariant's
    read is the reason it is violated.
"""

from __future__ import annotations

import re
from collections.abc import Iterable

_DEFINITION = re.compile(r"^([A-Za-z_]\w*)\s*(?:\([^)]*\))?\s*==", re.MULTILINE)
_WORD = re.compile(r"[A-Za-z_]\w*")
_STRING = re.compile(r'"[^"\n]*"')
_LITERAL = r'(?:"[^"\n]*"|-?\d+|TRUE|FALSE)'
_EQUALITY = re.compile(rf"^([A-Za-z_][\w.]*(?:\[[^\]]*\])*)\s*=\s*({_LITERAL})$")
_MUTATION_TEST = re.compile(
    rf"^\(?\s*Mutation\s*(?:=|#|\\in)\s*(?:{_LITERAL}|\{{[^}}]*\}}|[A-Za-z_]\w*)\s*\)?$"
)


def blank_comments(text: str) -> str:
    """The text with comments replaced by spaces; offsets and lines kept."""
    out = list(text)
    i, depth, n = 0, 0, len(text)
    while i < n:
        if text.startswith("(*", i):
            depth += 1
            out[i] = out[i + 1] = " "
            i += 2
            continue
        if depth and text.startswith("*)", i):
            depth -= 1
            out[i] = out[i + 1] = " "
            i += 2
            continue
        if depth:
            if text[i] != "\n":
                out[i] = " "
            i += 1
            continue
        if text[i] == '"':
            end = text.find('"', i + 1)
            i = n if end < 0 else end + 1
            continue
        if text.startswith("\\*", i):
            end = text.find("\n", i)
            end = n if end < 0 else end
            for k in range(i, end):
                out[k] = " "
            i = end
            continue
        i += 1
    return "".join(out)


def _line_start(text: str, pos: int) -> int:
    return text.rfind("\n", 0, pos) + 1


def _indent(text: str, line_start: int) -> int:
    k = line_start
    while k < len(text) and text[k] == " ":
        k += 1
    return k - line_start


def _first_token(text: str, line_start: int) -> str:
    end = text.find("\n", line_start)
    return text[line_start : len(text) if end < 0 else end].strip()


def definitions(text: str) -> dict[str, tuple[int, int]]:
    """Each operator defined at column 0, with the span of its body."""
    found = list(_DEFINITION.finditer(text))
    spans: dict[str, tuple[int, int]] = {}
    for index, match in enumerate(found):
        end = found[index + 1].start() if index + 1 < len(found) else len(text)
        closing = text.find("\n====", match.end(), end)
        spans.setdefault(match.group(1), (match.end(), end if closing < 0 else closing))
    return spans


def _holder(spans: dict[str, tuple[int, int]], pos: int) -> str:
    for name, (start, end) in spans.items():
        if start <= pos < end:
            return name
    return "?"


def _extent(text: str, start: int) -> int:
    """Where the expression that goes on at ``start`` ends, by layout and brackets."""
    base = _indent(text, _line_start(text, start))
    depth, i, n = 0, start, len(text)
    while i < n:
        ch = text[i]
        if text.startswith("[]", i):
            i += 2
            continue
        if ch in "([{":
            depth += 1
        elif ch in ")]}":
            depth -= 1
            if depth < 0:
                return i
        elif ch == "\n":
            nxt = i + 1
            line = _first_token(text, nxt)
            if not line or _indent(text, nxt) <= base:
                return i
        i += 1
    return n


def _arms(text: str, start: int) -> tuple[list[tuple[str, int, int]], int]:
    """The arms of the CASE whose keyword ends at ``start``: (guard, body start, body end)."""
    base = _indent(text, _line_start(text, start))
    arms: list[tuple[str, int, int]] = []
    depth, i, n = 0, start, len(text)
    arm_start, arrow = start, -1
    while i < n:
        if text.startswith("[]", i) and depth == 0:
            if arrow >= 0:
                arms.append((text[arm_start:arrow], arrow + 2, i))
            arm_start, arrow = i + 2, -1
            i += 2
            continue
        if text.startswith("->", i) and depth == 0 and arrow < 0:
            arrow = i
            i += 2
            continue
        if (
            re.match(r"\bCASE\b", text[i : i + 5])
            and i > start
            and _WORD.match(text, i - 1) is None
        ):
            break
        ch = text[i]
        if ch in "([{":
            depth += 1
        elif ch in ")]}":
            depth -= 1
            if depth < 0:
                break
        elif ch == "\n":
            nxt = i + 1
            line = _first_token(text, nxt)
            if not line or (not line.startswith("[]") and _indent(text, nxt) <= base):
                break
        i += 1
    if arrow >= 0:
        arms.append((text[arm_start:arrow], arrow + 2, i))
    return arms, i


def _cases(text: str) -> Iterable[tuple[int, list[tuple[str, int, int]]]]:
    for match in re.finditer(r"\bCASE\b", text):
        arms, _ = _arms(text, match.end())
        yield match.start(), arms


def _normal(guard: str) -> str:
    return " ".join(guard.split())


def case_findings(module_text: str) -> list[tuple[str, str]]:
    text = blank_comments(module_text)
    spans = definitions(text)
    findings = []
    for position, arms in _cases(text):
        guards = [_normal(guard) for guard, _, _ in arms if _normal(guard) != "OTHER"]
        if len(guards) < 2:
            continue
        parsed = [_EQUALITY.match(guard) for guard in guards]
        discriminants = {m.group(1).replace(" ", "") for m in parsed if m}
        literals = [m.group(2) for m in parsed if m]
        if all(parsed) and len(discriminants) == 1 and len(set(literals)) == len(literals):
            continue
        holder = _holder(spans, position)
        line = text.count("\n", 0, position) + 1
        findings.append(
            (
                holder,
                f"CASE in {holder} (line {line}) has guards that are not equality tests "
                "of one discriminant against distinct literals; use nested IF",
            )
        )
    return findings


def _is_mutation_condition(condition: str) -> bool:
    parts = re.split(r"\\/", _normal(condition))
    return all(_MUTATION_TEST.match(part.strip()) for part in parts if part.strip())


def _if_regions(text: str) -> Iterable[tuple[int, int]]:
    """The branch of ``IF <mutation test> THEN ... ELSE ...`` only a mutation takes."""
    for match in re.finditer(r"\bIF\b", text):
        then = re.compile(r"\bTHEN\b").search(text, match.end())
        if then is None:
            continue
        condition = text[match.end() : then.start()]
        if "Mutation" not in condition or not _is_mutation_condition(condition):
            continue
        end = _extent(text, match.start())
        nested, else_at, scan = 0, -1, then.end()
        for word in re.finditer(r"\b(IF|ELSE)\b", text[scan:end]):
            if word.group(1) == "IF":
                nested += 1
            elif nested:
                nested -= 1
            else:
                else_at = scan + word.start()
                break
        if "#" not in condition:
            yield then.end(), else_at if else_at >= 0 else end
        elif else_at >= 0:
            yield else_at, end


def _conjunct_regions(text: str) -> Iterable[tuple[int, int]]:
    """The conjunction list that holds ``/\\ Mutation = ...`` or ``\\in``."""
    for match in re.finditer(r"/\\\s*Mutation\s*(?:=|\\in)", text):
        line_start = _line_start(text, match.start())
        first = text[line_start : match.start()].strip()
        column = (
            _indent(text, line_start)
            if first.startswith("/\\") or not first
            else match.start() - line_start
        )
        rest = text[match.start() + 2 : text.find("\n", match.start())]
        if not _is_mutation_condition(re.split(r"/\\", rest)[0]):
            continue
        start = probe = line_start
        start += column
        while probe > 0:
            previous = _line_start(text, probe - 1)
            if _first_token(text, previous) and _indent(text, previous) >= column:
                start = probe = previous
                continue
            if text[previous + column : previous + column + 2] == "/\\":
                start = previous + column
            break
        end = text.find("\n", match.start())
        while end >= 0:
            nxt = end + 1
            if not _first_token(text, nxt) or _indent(text, nxt) < column:
                break
            end = text.find("\n", nxt)
        yield start, len(text) if end < 0 else end


def mutant_regions(text: str) -> list[tuple[int, int]]:
    """Spans of the comment-blanked module that only a mutation reaches."""
    regions = list(_if_regions(text))
    for _, arms in _cases(text):
        for guard, body_start, body_end in arms:
            if "Mutation" in guard and _is_mutation_condition(guard) and "#" not in guard:
                regions.append((body_start, body_end))
    regions.extend(_conjunct_regions(text))
    return regions


def _inside(regions: list[tuple[int, int]], pos: int) -> bool:
    return any(start <= pos < end for start, end in regions)


def _calls(text: str, spans: dict[str, tuple[int, int]], name: str) -> set[str]:
    start, end = spans[name]
    return {word for word in _WORD.findall(text[start:end]) if word in spans}


def _reach(text: str, spans: dict[str, tuple[int, int]], roots: Iterable[str]) -> set[str]:
    seen: set[str] = set()
    stack = [root for root in roots if root in spans]
    while stack:
        name = stack.pop()
        if name in seen:
            continue
        seen.add(name)
        stack.extend(_calls(text, spans, name) - seen)
    return seen


def variables(text: str) -> list[str]:
    names: list[str] = []
    for match in re.finditer(r"^VARIABLES?\b(.*?)(?=^\S)", text, re.MULTILINE | re.DOTALL):
        names.extend(_WORD.findall(match.group(1)))
    return names


def _membership_spans(body: str) -> list[tuple[int, int]]:
    """Set enumerations right of an ``\\in`` in the same conjunct: what a
    type invariant lists (``v \\in {...}``, ``v \\in [S -> {...}]``)."""
    spans = []
    for member in re.finditer(r"\\in\b", body):
        stop = re.compile(r"\n\s*(?:/\\|\\/)").search(body, member.end())
        end = stop.start() if stop else len(body)
        spans.extend(
            (member.end() + m.start(), member.end() + m.end())
            for m in re.finditer(r"\{[^{}]*\}", body[member.end() : end])
        )
    return spans


class _Module:
    """The module split into what the specification does and what the
    invariants read."""

    def __init__(self, module_text: str, invariants: Iterable[str]) -> None:
        self.text = blank_comments(module_text)
        self.spans = definitions(self.text)
        self.regions = mutant_regions(self.text)
        spec_side = _reach(self.text, self.spans, ("Init", "Next"))
        self.read_side = sorted(_reach(self.text, self.spans, invariants) - spec_side)
        self.spec_spans = [self.spans[name] for name in spec_side]

    def in_spec(self, pos: int) -> bool:
        return any(start <= pos < end for start, end in self.spec_spans)

    def only_mutant(self, positions: list[int]) -> bool:
        return bool(positions) and all(_inside(self.regions, pos) for pos in positions)

    def reader(self, pattern: re.Pattern[str], skip_membership: bool) -> str | None:
        """The first invariant-side operator that reads ``pattern``."""
        for name in self.read_side:
            start, end = self.spans[name]
            body = self.text[start:end]
            sets = _membership_spans(body)
            for match in pattern.finditer(body):
                if any(a <= match.start() < b for a, b in sets):
                    continue
                if skip_membership and _TYPE_TEST.match(body, match.end()):
                    continue
                return name
        return None


_TYPE_TEST = re.compile(r"(?:\[[^\]]*\])?\s*\\in\b")


def mutant_only_findings(module_text: str, invariants: Iterable[str]) -> list[tuple[str, str]]:
    module = _Module(module_text, invariants)
    text = module.text
    findings: list[tuple[str, str]] = []
    reader = module.reader(re.compile(r"\bMutation\b"), skip_membership=False)
    if reader is not None:
        findings.append(("Mutation", f"the invariant side {reader} reads Mutation"))
    for variable in variables(text):
        writes = re.finditer(rf"\b{re.escape(variable)}'\s*(?:=|\\in)", text)
        if not module.only_mutant([m.start() for m in writes if module.in_spec(m.start())]):
            continue
        reader = module.reader(re.compile(rf"\b{re.escape(variable)}\b"), skip_membership=True)
        if reader is not None:
            findings.append(
                (
                    variable,
                    f"variable {variable} is written only inside a Mutation branch "
                    f"and read by {reader}",
                )
            )
    mutation_names = set(re.findall(r'Mutation\s*(?:=|#)\s*("[^"\n]*")', text))
    for block in re.findall(r"Mutation\s*\\in\s*\{([^}]*)\}", text):
        mutation_names.update(_STRING.findall(block))
    literals: dict[str, list[int]] = {}
    for match in _STRING.finditer(text):
        if module.in_spec(match.start()):
            literals.setdefault(match.group(0), []).append(match.start())
    for literal, positions in sorted(literals.items()):
        if literal in mutation_names or not module.only_mutant(positions):
            continue
        reader = module.reader(re.compile(re.escape(literal)), skip_membership=False)
        if reader is not None:
            findings.append(
                (
                    literal,
                    f"state value {literal} is written only inside a Mutation branch "
                    f"and read by {reader}",
                )
            )
    return findings
