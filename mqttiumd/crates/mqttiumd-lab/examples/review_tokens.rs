//! Rust tokens of a conformance witness, for the review digest of the
//! register (`conformance/review_hashes.py`).
//!
//! Reads one JSON request per line on standard input and writes one JSON
//! answer per line on standard output, in order:
//!
//! - `{"mode": "identity"}` answers `{"ok": true, "source": "<sha256>",
//!   "lock": "<sha256>"}`, the digests of this file and of the `Cargo.lock`
//!   that fixes its lexer and parser, as they were compiled, so that the
//!   caller refuses a binary built from another revision of either;
//! - `{"mode": "source" | "tokens", "text": "..."}` answers
//!   `{"ok": true, "parsed": "file" | "expression" | "tokens", "tokens": [...],
//!   "omit": [[start, end], ...]}` or
//!   `{"ok": false, "error": "..."}`.
//!
//! `source` parses a complete source file as `syn::parse_file` does: a byte
//! order mark and an initial shebang line are not tokens, inner attributes
//! are. A text that is not a file is parsed as one expression, the other
//! form `include!` accepts. `tokens` lexes only.
//!
//! A token is `["i", ident, start, end]`, `["l", literal, start, end]`,
//! `["p", char, "J" | "A", start, end]` (joint or alone) or
//! `["g", delimiter, open_start, open_end, close_start, close_end, children]`.
//! Offsets are UTF-8 byte offsets in the request's text. Comments are not
//! tokens; a doc comment is the attribute `#[doc = "..."]` it stands for,
//! every token of it spanning the comment.
//!
//! `omit` lists the attributes whose removal leaves the compiled program
//! unchanged: a plain `doc = "literal"` attribute, written as a doc comment
//! or not, on an item, an associated or foreign item, a field, a variant or
//! the file, when neither that owner nor anything around it carries an
//! attribute that may be a macro (anything but the built-in inert
//! attributes below, `derive` and `cfg_attr` included) and the owner is not
//! a macro invocation. Documentation a macro can see stays: inside macro
//! input, under an attribute macro or a derive, `doc(hidden)`, a computed
//! `doc = ...` and anything under `cfg_attr`. An attribute that may be a
//! macro on a statement or an expression outside such a scope is refused:
//! its reach is not followed. So are a `mod name;` and an `include!` under an
//! item attribute that may be a macro, which could read the file they name,
//! and a text that uses one of the inert attributes below and binds its name
//! to something else (an import, a module, a crate or a `macro_rules!`).
//!
//! Any lexer or parser error is an error answer, never a partial result.

use std::collections::HashSet;
use std::io::{self, BufRead, Write};

use proc_macro2::{Delimiter, Spacing, TokenStream, TokenTree};
use serde_json::Value;
use sha2::{Digest, Sha256};
use syn::ext::IdentExt;
use syn::visit::{self, Visit};
use syn::{Attribute, Expr, Lit, Meta};

const SOURCE: &[u8] = include_bytes!("review_tokens.rs");
const LOCK: &[u8] = include_bytes!("../../../Cargo.lock");

/// Attributes the compiler interprets itself and that hand no item to a
/// macro. A two-segment path is inert under the tool namespaces only.
const INERT: &[&str] = &[
    "allow",
    "automatically_derived",
    "cfg",
    "cold",
    "crate_name",
    "crate_type",
    "deny",
    "deprecated",
    "doc",
    "expect",
    "export_name",
    "feature",
    "forbid",
    "ignore",
    "inline",
    "link",
    "link_name",
    "link_section",
    "macro_export",
    "macro_use",
    "must_use",
    "no_implicit_prelude",
    "no_mangle",
    "no_std",
    "non_exhaustive",
    "path",
    "recursion_limit",
    "repr",
    "should_panic",
    "target_feature",
    "test",
    "track_caller",
    "type_length_limit",
    "used",
    "warn",
    "windows_subsystem",
];
const INERT_TOOLS: &[&str] = &["clippy", "diagnostic", "rustfmt"];

fn inert(attr: &Attribute) -> bool {
    let path = attr.path();
    if path.leading_colon.is_some() {
        return false;
    }
    let segments: Vec<String> = path
        .segments
        .iter()
        .map(|s| s.ident.unraw().to_string())
        .collect();
    match segments.as_slice() {
        [one] => INERT.contains(&one.as_str()),
        [tool, _] => INERT_TOOLS.contains(&tool.as_str()),
        _ => false,
    }
}

fn plain_doc(attr: &Attribute) -> bool {
    match &attr.meta {
        Meta::NameValue(nv) => {
            nv.path.is_ident("doc")
                && matches!(&nv.value, Expr::Lit(lit) if lit.attrs.is_empty() && matches!(lit.lit, Lit::Str(_)))
        }
        _ => false,
    }
}

fn attr_range(attr: &Attribute) -> (usize, usize) {
    (
        attr.pound_token.span.byte_range().start,
        attr.bracket_token.span.close().byte_range().end,
    )
}

#[derive(Default)]
struct Docs {
    omit: Vec<(usize, usize)>,
    exposed: usize,
    /// `exposed` at the items of the file. An inner attribute of a file is no
    /// macro on the stable toolchain: it keeps the file's documentation and
    /// refuses nothing.
    exposed_file: usize,
    bound: HashSet<String>,
    used: HashSet<String>,
    handled: HashSet<*const Attribute>,
    error: Option<String>,
}

impl Docs {
    fn owner(&mut self, attrs: &[Attribute], macro_owner: bool, inner: impl FnOnce(&mut Self)) {
        let exposing = macro_owner || attrs.iter().any(|a| !inert(a));
        if exposing {
            self.exposed += 1;
        }
        for attr in attrs {
            self.handled.insert(attr as *const Attribute);
            if self.exposed == 0 && plain_doc(attr) {
                self.omit.push(attr_range(attr));
            }
        }
        inner(self);
        if exposing {
            self.exposed -= 1;
        }
    }

    fn named_file(&mut self) {
        if self.exposed > self.exposed_file {
            self.unsupported("a file named under an attribute that may be a macro");
        }
    }

    fn unsupported(&mut self, what: &str) {
        if self.error.is_none() {
            self.error = Some(format!("unsupported syntax: {what}"));
        }
    }
}

impl<'ast> Visit<'ast> for Docs {
    fn visit_attribute(&mut self, attr: &'ast Attribute) {
        if self.exposed == 0 && !self.handled.contains(&(attr as *const Attribute)) && !inert(attr)
        {
            self.unsupported("an attribute that may be a macro on a statement or an expression");
        }
        if let (true, Some(first)) = (inert(attr), attr.path().segments.first()) {
            self.used.insert(first.ident.unraw().to_string());
        }
        visit::visit_attribute(self, attr);
    }

    fn visit_file(&mut self, file: &'ast syn::File) {
        self.owner(&file.attrs, false, |v| {
            v.exposed_file = v.exposed;
            visit::visit_file(v, file);
        });
        if !self.bound.is_disjoint(&self.used) {
            self.unsupported("the name of a built-in attribute bound to something else");
        }
    }

    fn visit_use_name(&mut self, name: &'ast syn::UseName) {
        self.bound.insert(name.ident.unraw().to_string());
    }

    fn visit_use_rename(&mut self, rename: &'ast syn::UseRename) {
        self.bound.insert(rename.rename.unraw().to_string());
    }

    fn visit_item_extern_crate(&mut self, item: &'ast syn::ItemExternCrate) {
        let name = item.rename.as_ref().map_or(&item.ident, |(_, name)| name);
        self.bound.insert(name.unraw().to_string());
        visit::visit_item_extern_crate(self, item);
    }

    fn visit_item_mod(&mut self, item: &'ast syn::ItemMod) {
        self.bound.insert(item.ident.unraw().to_string());
        if item.content.is_none() {
            self.named_file();
        }
        visit::visit_item_mod(self, item);
    }

    fn visit_item_macro(&mut self, item: &'ast syn::ItemMacro) {
        self.bound
            .extend(item.ident.iter().map(|name| name.unraw().to_string()));
        visit::visit_item_macro(self, item);
    }

    fn visit_macro(&mut self, mac: &'ast syn::Macro) {
        if mac.path.is_ident("include") {
            self.named_file();
        }
        visit::visit_macro(self, mac);
    }

    fn visit_item(&mut self, item: &'ast syn::Item) {
        use syn::Item as I;
        let (attrs, is_macro): (&[Attribute], bool) = match item {
            I::Const(i) => (&i.attrs, false),
            I::Enum(i) => (&i.attrs, false),
            I::ExternCrate(i) => (&i.attrs, false),
            I::Fn(i) => (&i.attrs, false),
            I::ForeignMod(i) => (&i.attrs, false),
            I::Impl(i) => (&i.attrs, false),
            // `macro_rules!` names what it defines; an invocation has no name.
            // `include!` reads the file it names, not what is around it.
            I::Macro(i) => (
                &i.attrs,
                i.ident.is_none() && !i.mac.path.is_ident("include"),
            ),
            I::Mod(i) => (&i.attrs, false),
            I::Static(i) => (&i.attrs, false),
            I::Struct(i) => (&i.attrs, false),
            I::Trait(i) => (&i.attrs, false),
            I::TraitAlias(i) => (&i.attrs, false),
            I::Type(i) => (&i.attrs, false),
            I::Union(i) => (&i.attrs, false),
            I::Use(i) => (&i.attrs, false),
            I::Verbatim(_) => (&[], true),
            _ => {
                self.unsupported("an item kind this tool does not know");
                return;
            }
        };
        self.owner(attrs, is_macro, |v| visit::visit_item(v, item));
    }

    fn visit_impl_item(&mut self, item: &'ast syn::ImplItem) {
        use syn::ImplItem as I;
        let (attrs, is_macro): (&[Attribute], bool) = match item {
            I::Const(i) => (&i.attrs, false),
            I::Fn(i) => (&i.attrs, false),
            I::Type(i) => (&i.attrs, false),
            I::Macro(i) => (&i.attrs, true),
            I::Verbatim(_) => (&[], true),
            _ => {
                self.unsupported("an associated item kind this tool does not know");
                return;
            }
        };
        self.owner(attrs, is_macro, |v| visit::visit_impl_item(v, item));
    }

    fn visit_trait_item(&mut self, item: &'ast syn::TraitItem) {
        use syn::TraitItem as I;
        let (attrs, is_macro): (&[Attribute], bool) = match item {
            I::Const(i) => (&i.attrs, false),
            I::Fn(i) => (&i.attrs, false),
            I::Type(i) => (&i.attrs, false),
            I::Macro(i) => (&i.attrs, true),
            I::Verbatim(_) => (&[], true),
            _ => {
                self.unsupported("a trait item kind this tool does not know");
                return;
            }
        };
        self.owner(attrs, is_macro, |v| visit::visit_trait_item(v, item));
    }

    fn visit_foreign_item(&mut self, item: &'ast syn::ForeignItem) {
        use syn::ForeignItem as I;
        let (attrs, is_macro): (&[Attribute], bool) = match item {
            I::Fn(i) => (&i.attrs, false),
            I::Static(i) => (&i.attrs, false),
            I::Type(i) => (&i.attrs, false),
            I::Macro(i) => (&i.attrs, true),
            I::Verbatim(_) => (&[], true),
            _ => {
                self.unsupported("a foreign item kind this tool does not know");
                return;
            }
        };
        self.owner(attrs, is_macro, |v| visit::visit_foreign_item(v, item));
    }

    fn visit_field(&mut self, field: &'ast syn::Field) {
        self.owner(&field.attrs, false, |v| visit::visit_field(v, field));
    }

    fn visit_variant(&mut self, variant: &'ast syn::Variant) {
        self.owner(&variant.attrs, false, |v| visit::visit_variant(v, variant));
    }
}

/// Appends `text` to `out` as a JSON string.
fn push_str(out: &mut String, text: &str) {
    out.push('"');
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}

fn push_range(out: &mut String, start: usize, end: usize, offset: usize) {
    out.push_str(&format!(",{},{}", start + offset, end + offset));
}

/// Appends the tokens of `stream` to `out` as JSON array elements, offsets
/// shifted by `offset`.
fn push_tokens(out: &mut String, stream: TokenStream, offset: usize) {
    let mut first = true;
    for tree in stream {
        if !first {
            out.push(',');
        }
        first = false;
        match tree {
            TokenTree::Ident(ident) => {
                let r = ident.span().byte_range();
                out.push_str("[\"i\",");
                push_str(out, &ident.to_string());
                push_range(out, r.start, r.end, offset);
            }
            TokenTree::Literal(lit) => {
                let r = lit.span().byte_range();
                out.push_str("[\"l\",");
                push_str(out, &lit.to_string());
                push_range(out, r.start, r.end, offset);
            }
            TokenTree::Punct(punct) => {
                let r = punct.span().byte_range();
                out.push_str("[\"p\",");
                push_str(out, punct.as_char().encode_utf8(&mut [0; 4]));
                out.push_str(if punct.spacing() == Spacing::Joint {
                    ",\"J\""
                } else {
                    ",\"A\""
                });
                push_range(out, r.start, r.end, offset);
            }
            TokenTree::Group(group) => {
                let delimiter = match group.delimiter() {
                    Delimiter::Parenthesis => "(",
                    Delimiter::Bracket => "[",
                    Delimiter::Brace => "{",
                    Delimiter::None => "",
                };
                let open = group.span_open().byte_range();
                let close = group.span_close().byte_range();
                out.push_str("[\"g\",");
                push_str(out, delimiter);
                push_range(out, open.start, open.end, offset);
                push_range(out, close.start, close.end, offset);
                out.push_str(",[");
                push_tokens(out, group.stream(), offset);
                out.push(']');
            }
        }
        out.push(']');
    }
}

/// Offset of the first byte `syn::parse_file` lexes: after a byte order
/// mark and an initial shebang line, which are not tokens.
fn file_offset(text: &str) -> Result<usize, String> {
    let bom = if text.starts_with('\u{feff}') {
        '\u{feff}'.len_utf8()
    } else {
        0
    };
    if !text[bom..].starts_with("#!") {
        return Ok(bom);
    }
    // `#!` may open a shebang or an inner attribute: syn tells them apart.
    let file = syn::parse_file(text).map_err(|e| format!("not a Rust file: {e}"))?;
    Ok(bom + file.shebang.map_or(0, |line| line.len()))
}

fn lex(text: &str) -> Result<TokenStream, String> {
    text.parse().map_err(|e| format!("lexer error: {e:?}"))
}

fn answer(mode: &str, text: &str) -> Result<String, String> {
    let offset = match mode {
        "tokens" => return Ok(reply("tokens", lex(text)?, 0, &[])),
        // A text that opens with `#!` and is not a file may be an expression.
        "source" => file_offset(text).unwrap_or(0),
        other => return Err(format!("unknown mode {other:?}")),
    };
    let stream = lex(&text[offset..])?;
    let mut docs = Docs::default();
    let parsed = match syn::parse2::<syn::File>(stream.clone()) {
        Ok(file) => {
            docs.visit_file(&file);
            "file"
        }
        // `include!` in expression position: the text is one expression.
        Err(_) => {
            let expr: Expr = syn::parse2(stream.clone())
                .map_err(|e| format!("neither a Rust file nor an expression: {e}"))?;
            docs.visit_expr(&expr);
            "expression"
        }
    };
    match docs.error {
        Some(error) => Err(error),
        None => Ok(reply(parsed, stream, offset, &docs.omit)),
    }
}

fn reply(parsed: &str, stream: TokenStream, offset: usize, omit: &[(usize, usize)]) -> String {
    let mut out = String::from("{\"ok\":true,\"parsed\":");
    push_str(&mut out, parsed);
    out.push_str(",\"omit\":[");
    for (index, (start, end)) in omit.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        out.push_str(&format!("[{},{}]", start + offset, end + offset));
    }
    out.push_str("],\"tokens\":[");
    push_tokens(&mut out, stream, offset);
    out.push_str("]}");
    out
}

fn error(message: &str) -> String {
    let mut out = String::from("{\"ok\":false,\"error\":");
    push_str(&mut out, message);
    out.push('}');
    out
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn main() -> io::Result<()> {
    let stdin = io::stdin();
    let mut stdout = io::stdout().lock();
    for line in stdin.lock().lines() {
        let line = line?;
        let reply = match serde_json::from_str::<Value>(&line) {
            Err(e) => error(&format!("bad request: {e}")),
            Ok(request) => match request.get("mode").and_then(Value::as_str) {
                Some("identity") => format!(
                    "{{\"ok\":true,\"source\":\"{}\",\"lock\":\"{}\"}}",
                    hex(&Sha256::digest(SOURCE)),
                    hex(&Sha256::digest(LOCK))
                ),
                Some(mode) => match request.get("text").and_then(Value::as_str) {
                    None => error("a request carries its text"),
                    Some(text) => answer(mode, text).unwrap_or_else(|e| error(&e)),
                },
                None => error("a request names its mode"),
            },
        };
        // The spans of this request are no longer needed: free the source map.
        proc_macro2::extra::invalidate_current_thread_spans();
        stdout.write_all(reply.as_bytes())?;
        stdout.write_all(b"\n")?;
        stdout.flush()?;
    }
    Ok(())
}
