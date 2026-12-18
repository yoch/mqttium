//! The registry of the instants the coordinator owes
//! (`wait_bound::DeadlineSource`): every reading of the sources of a
//! wait's bound, the bound itself, its oracles and the wake census, comes
//! from one enumeration, so that no source is counted in one and left out
//! of another.
use super::scalar_waits::*;
use super::wait_bound::{DeadlineSource, InstantRole, NON_DEADLINE_INSTANTS};
use super::*;

/// A count of copies the queue bound dropped, due at `now` and not yet
/// written (the drain that writes it ran before `now`), is the only
/// instant owed: the coordinator waits zero, and the oracle of the scalar
/// instants accepts that wait, because something is due.
#[test]
fn a_due_dropped_copies_record_alone_makes_a_zero_wait_that_the_oracle_accepts() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        rest(runtime, &clock);
        let now = clock.now();
        let journal = &mut runtime.queue_dropped;
        let held = journal.pending.get_or_insert_default(SessionId::new(7));
        *held = (Some(now - QUEUE_DROPPED_INTERVAL), 1);
        journal.due.set(journal.due_recomputed());
        assert_eq!(journal.due.get(), Some(now));
        runtime.scalars_moved();
        assert_eq!(wait_after(runtime, now), Some(Some(now)));
    });
}

/// The wake census names a connection's deadline when it bounds the
/// wait (`Runtime::wait_source`).
#[test]
fn a_connection_deadline_bounding_the_wait_is_named_by_the_census() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        rest(runtime, &clock);
        let now = clock.now();
        let (generation, _socket) = peer(runtime);
        let peer = runtime.peers.get_mut(&generation).unwrap();
        runtime
            .peer_deadlines
            .arm(generation, peer, runtime.started, runtime.credit_progress);
        let until = runtime
            .peer_deadlines
            .earliest()
            .expect("no deadline armed");
        assert_eq!(runtime.wait_until(now), Some(until));
        assert_eq!(runtime.wait_source(now, until), "peers");
    });
}

/// Every source of the registry has a witness that the oracle of the
/// bound catches a stale reading of it (`wait_bound_oracle::stale_witness`,
/// an exhaustive match): the wait reads each source through its own field,
/// and the oracle counts each.
#[test]
fn every_deadline_source_read_stale_is_caught() {
    for source in DeadlineSource::ALL {
        super::wait_bound_oracle::stale_witness(source)();
    }
}

/// Every source of the registry left out of the wait is caught by the
/// oracle of the bound: the act that brings its instant forward leaves
/// the wait with no instant for it (`wait_bound::Planted::Missing`), and
/// the wait is refused as late. A source added to the registry needs a
/// witness to compile (`wait_bound_oracle::stale_witness`).
#[test]
fn every_deadline_source_left_out_of_the_wait_is_caught() {
    for source in DeadlineSource::ALL {
        super::wait_bound_oracle::omission_witness(source);
    }
}

/// The dropped-copies record left out of the wait is caught.
#[test]
fn a_dropped_copies_record_left_out_of_the_wait_is_caught() {
    super::wait_bound_oracle::omission_witness(DeadlineSource::QueueDropped);
}

/// A policy reload's deferred page left out of the wait is caught.
#[test]
fn a_deferred_reload_page_left_out_of_the_wait_is_caught() {
    super::wait_bound_oracle::omission_witness(DeadlineSource::PolicyReload);
}

/// Every field of the coordinator's types that holds an `Instant` is an
/// `OwedInstant` bound to its source, or is classified in
/// `NON_DEADLINE_INSTANTS`; every row of that table names such a field.
#[test]
fn every_runtime_instant_field_is_registered_or_classified() {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = vec![("runtime.rs".to_owned(), src.join("runtime.rs"))];
    let mut dirs = vec![src.join("runtime")];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else if path.extension().is_some_and(|e| e == "rs")
                && path.file_name().is_some_and(|name| name != "tests.rs")
            {
                let name = path
                    .strip_prefix(src.join("runtime"))
                    .unwrap()
                    .to_string_lossy()
                    .into_owned();
                files.push((name, path));
            }
        }
    }
    let mut errors = Vec::new();
    let mut seen = Vec::new();
    for (name, path) in &files {
        let text = std::fs::read_to_string(path).unwrap();
        for field in instant_fields(&text) {
            seen.push((name.clone(), field.owner.clone(), field.name.clone()));
            if let Err(error) = registered(name, &field, NON_DEADLINE_INSTANTS) {
                errors.push(error);
            }
        }
    }
    for (file, owner, field, role) in NON_DEADLINE_INSTANTS {
        if !seen
            .iter()
            .any(|(f, o, n)| f == file && o == owner && n == field)
        {
            errors.push(format!(
                "NON_DEADLINE_INSTANTS classifies {file}: {owner}::{field} as {role:?}, and no such field holds an Instant"
            ));
        }
    }
    assert!(errors.is_empty(), "{}", errors.join("\n"));
}

/// The audit refuses an instant field outside the registry, skips what
/// only a test build compiles, and accepts an `OwedInstant`.
#[test]
fn the_audit_refuses_an_unregistered_instant_field() {
    let text = "
        pub(super) struct FakeEvent {
            /// A page sent again from here.
            pub(super) retry_at: Option<Instant>,
            owed: OwedInstant<{ DeadlineSource::PolicyReload as u8 }>,
            #[cfg(test)]
            probe: Instant,
            pairs: FlatMap<SessionId, (Option<Instant>, u64)>,
        }
        #[cfg(test)]
        struct Probe { at: Instant }
        enum Step { Wait { until: Instant }, Idle }
        struct Tuple(u8, std::time::Instant);
        fn f() -> Instant { let s = \"struct Q { at: Instant }\"; s; '{'; }
    ";
    let fields = instant_fields(text);
    let named: Vec<_> = fields
        .iter()
        .map(|field| format!("{}::{}", field.owner, field.name))
        .collect();
    assert_eq!(
        named,
        [
            "FakeEvent::retry_at",
            "FakeEvent::owed",
            "FakeEvent::pairs",
            "Step::Wait::until",
            "Tuple::1"
        ]
    );
    let refused: Vec<_> = fields
        .iter()
        .filter_map(|field| registered("fake.rs", field, &[]).err())
        .collect();
    assert_eq!(refused.len(), 4, "{refused:?}");
    assert!(
        refused[0].starts_with("fake.rs:4: FakeEvent::retry_at holds an Instant"),
        "{refused:?}"
    );
}

/// A field whose type names `Instant`.
struct InstantField {
    line: usize,
    owner: String,
    name: String,
    ty: String,
}

/// Whether `field` of `file` is in the registry: an `OwedInstant`, or a
/// row of `table`.
fn registered(
    file: &str,
    field: &InstantField,
    table: &[(&str, &str, &str, InstantRole)],
) -> Result<(), String> {
    if field.ty.starts_with("OwedInstant<") || field.ty.contains("::OwedInstant<") {
        return Ok(());
    }
    if table
        .iter()
        .any(|(f, o, n, _)| *f == file && *o == field.owner && *n == field.name)
    {
        return Ok(());
    }
    Err(format!(
        "{file}:{}: {}::{} holds an Instant ({}) outside the registry: make it an OwedInstant of its DeadlineSource, or classify it in NON_DEADLINE_INSTANTS",
        field.line, field.owner, field.name, field.ty
    ))
}

/// A token of the source: an identifier or a punctuation character, with
/// its line.
#[derive(Clone, Debug)]
struct Token {
    text: String,
    line: usize,
}

/// The tokens of `text` without its comments and literals.
fn tokens(text: &str) -> Vec<Token> {
    let chars: Vec<char> = text.chars().collect();
    let mut out = Vec::new();
    let (mut i, mut line) = (0, 1);
    while i < chars.len() {
        let c = chars[i];
        let next = chars.get(i + 1).copied();
        if c == '\n' {
            line += 1;
            i += 1;
        } else if c.is_whitespace() {
            i += 1;
        } else if c == '/' && next == Some('/') {
            while i < chars.len() && chars[i] != '\n' {
                i += 1;
            }
        } else if c == '/' && next == Some('*') {
            let mut depth = 0;
            while i < chars.len() {
                if chars[i] == '/' && chars.get(i + 1) == Some(&'*') {
                    depth += 1;
                    i += 2;
                } else if chars[i] == '*' && chars.get(i + 1) == Some(&'/') {
                    depth -= 1;
                    i += 2;
                    if depth == 0 {
                        break;
                    }
                } else {
                    line += usize::from(chars[i] == '\n');
                    i += 1;
                }
            }
        } else if c == '"' {
            i = string_end(&chars, i + 1, 0, false, &mut line);
        } else if c == '\'' {
            // A character literal, or a lifetime (an identifier follows).
            if next == Some('\\') {
                i += 3;
                while chars[i] != '\'' {
                    i += 1;
                }
                i += 1;
            } else if chars.get(i + 2) == Some(&'\'') {
                i += 3;
            } else {
                i += 1;
            }
        } else if c.is_alphanumeric() || c == '_' {
            let end = i + chars[i..]
                .iter()
                .take_while(|c| c.is_alphanumeric() || **c == '_')
                .count();
            let prefix: String = chars[i..end].iter().collect();
            let hashes = chars[end..].iter().take_while(|c| **c == '#').count();
            if matches!(prefix.as_str(), "b" | "r" | "br" | "c" | "cr")
                && chars.get(end + hashes) == Some(&'"')
                && (hashes == 0 || prefix.contains('r'))
            {
                // A byte, raw or C string.
                let raw = prefix.contains('r');
                i = string_end(&chars, end + hashes + 1, hashes, raw, &mut line);
                continue;
            }
            out.push(Token {
                text: chars[i..end].iter().collect(),
                line,
            });
            i = end;
        } else if c == '-' && next == Some('>') {
            out.push(Token {
                text: "->".to_owned(),
                line,
            });
            i += 2;
        } else {
            out.push(Token {
                text: c.to_string(),
                line,
            });
            i += 1;
        }
    }
    out
}

/// The index past the end of a string whose text starts at `i`, closed
/// by a quote and `hashes` hashes; `raw`: without escapes.
fn string_end(chars: &[char], mut i: usize, hashes: usize, raw: bool, line: &mut usize) -> usize {
    while i < chars.len() {
        if chars[i] == '\\' && !raw {
            *line += usize::from(chars.get(i + 1) == Some(&'\n'));
            i += 2;
            continue;
        }
        if chars[i] == '"' && chars[i + 1..].iter().take(hashes).all(|c| *c == '#') {
            return i + 1 + hashes;
        }
        *line += usize::from(chars[i] == '\n');
        i += 1;
    }
    i
}

/// The index past the group opened at `open` (`(`, `[`, `{` or `<`).
fn group_end(tokens: &[Token], open: usize) -> usize {
    let mut depth = 0usize;
    for (i, token) in tokens.iter().enumerate().skip(open) {
        match token.text.as_str() {
            "(" | "[" | "{" | "<" => depth += 1,
            ")" | "]" | "}" | ">" => {
                depth -= 1;
                if depth == 0 {
                    return i + 1;
                }
            }
            _ => {}
        }
    }
    tokens.len()
}

/// The parts of `tokens` separated by commas outside any group.
fn split_commas(tokens: &[Token]) -> Vec<&[Token]> {
    let (mut parts, mut start, mut depth) = (Vec::new(), 0, 0usize);
    for (i, token) in tokens.iter().enumerate() {
        match token.text.as_str() {
            "(" | "[" | "{" | "<" => depth += 1,
            ")" | "]" | "}" | ">" => depth = depth.saturating_sub(1),
            "," if depth == 0 => {
                parts.push(&tokens[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    parts.push(&tokens[start..]);
    parts.retain(|part| !part.is_empty());
    parts
}

/// Whether the attribute `#[…]` whose tokens are `attribute` compiles its
/// item only in a test build.
fn test_only(attribute: &[Token]) -> bool {
    let text: String = attribute.iter().map(|t| t.text.as_str()).collect();
    text == "cfg(test)"
        || (text.starts_with("cfg(all(")
            && attribute.iter().any(|t| t.text == "test")
            && !text.contains("not(test"))
}

/// `part` without its leading attributes, or `None` when one of them
/// compiles it only in a test build.
fn without_attributes(mut part: &[Token]) -> Option<&[Token]> {
    while part.first().is_some_and(|t| t.text == "#") {
        let end = group_end(part, 1);
        if test_only(&part[2..end - 1]) {
            return None;
        }
        part = &part[end..];
    }
    Some(part)
}

/// The fields named `name: type` or unnamed of a body (`{ … }` or
/// `( … )`, without the brackets) owned by `owner` whose type names
/// `Instant`.
fn body_fields(owner: &str, body: &[Token], named: bool, out: &mut Vec<InstantField>) {
    for (index, part) in split_commas(body).into_iter().enumerate() {
        let Some(mut part) = without_attributes(part) else {
            continue;
        };
        if part.first().is_some_and(|t| t.text == "pub") {
            part = &part[1..];
            if part.first().is_some_and(|t| t.text == "(") {
                part = &part[group_end(part, 0)..];
            }
        }
        let (name, ty) = if named {
            (part[0].text.clone(), &part[2..])
        } else {
            (index.to_string(), part)
        };
        if ty.iter().any(|t| t.text == "Instant") || ty.iter().any(|t| t.text == "OwedInstant") {
            out.push(InstantField {
                line: part[0].line,
                owner: owner.to_owned(),
                name,
                ty: ty.iter().map(|t| t.text.as_str()).collect(),
            });
        }
    }
}

/// Every field of a struct, of an enum's variant or a type alias of
/// `text` whose type names `Instant` (or is an `OwedInstant`), outside
/// what only a test build compiles.
fn instant_fields(text: &str) -> Vec<InstantField> {
    let tokens = tokens(text);
    let mut out = Vec::new();
    let mut i = 0;
    while i < tokens.len() {
        match tokens[i].text.as_str() {
            "#" if tokens.get(i + 1).is_some_and(|t| t.text == "[") => {
                let end = group_end(&tokens, i + 1);
                if test_only(&tokens[i + 2..end - 1]) {
                    // The item (or statement) the attribute applies to.
                    let mut j = end;
                    while j < tokens.len() {
                        match tokens[j].text.as_str() {
                            ";" | "," => break,
                            "{" => {
                                j = group_end(&tokens, j) - 1;
                                break;
                            }
                            "(" | "[" => j = group_end(&tokens, j) - 1,
                            _ => {}
                        }
                        j += 1;
                    }
                    i = j + 1;
                } else {
                    i = end;
                }
            }
            "struct" | "enum" | "union" if i + 1 < tokens.len() => {
                let owner = tokens[i + 1].text.clone();
                let enumeration = tokens[i].text == "enum";
                let mut j = i + 2;
                if tokens.get(j).is_some_and(|t| t.text == "<") {
                    j = group_end(&tokens, j);
                }
                while j < tokens.len() && !matches!(tokens[j].text.as_str(), "{" | "(" | ";") {
                    j += 1;
                }
                if j == tokens.len() || tokens[j].text == ";" {
                    i = j + 1;
                    continue;
                }
                let end = group_end(&tokens, j);
                let body = &tokens[j + 1..end - 1];
                if !enumeration {
                    body_fields(&owner, body, tokens[j].text == "{", &mut out);
                } else {
                    for variant in split_commas(body) {
                        let Some(variant) = without_attributes(variant) else {
                            continue;
                        };
                        if variant.len() > 1 && matches!(variant[1].text.as_str(), "{" | "(") {
                            let inner = &variant[2..group_end(variant, 1) - 1];
                            let owner = format!("{owner}::{}", variant[0].text);
                            body_fields(&owner, inner, variant[1].text == "{", &mut out);
                        }
                    }
                }
                i = end;
            }
            "type"
                if tokens
                    .get(i + 2)
                    .is_some_and(|t| t.text == "=" || t.text == "<") =>
            {
                let owner = tokens[i + 1].text.clone();
                let mut j = i + 2;
                while j < tokens.len() && tokens[j].text != ";" {
                    j += 1;
                }
                let ty = &tokens[i + 2..j];
                if ty.iter().any(|t| t.text == "Instant") {
                    out.push(InstantField {
                        line: tokens[i].line,
                        owner: "type".to_owned(),
                        name: owner,
                        ty: ty.iter().map(|t| t.text.as_str()).collect(),
                    });
                }
                i = j + 1;
            }
            _ => i += 1,
        }
    }
    out
}
