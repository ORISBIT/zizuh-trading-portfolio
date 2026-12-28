//! The PII redaction guard (DOLA-30).
//!
//! DOLA-18 made the *verdict* types PII-free by construction: nothing in
//! [`crate::screening`] / [`crate::gate`] / [`crate::status`] carries a name, a
//! document number, or a raw dossier, so those values are safe to log, attach to
//! a span, persist, and put in a webhook body. This module complements that
//! design at the *one place raw PII still exists* — the boundary where a vendor
//! adapter (DOLA-23) or an inbound provider webhook (DOLA-26) holds the unparsed
//! provider payload before it is mapped down to a verdict.
//!
//! It provides three guards, in decreasing order of strength:
//!
//! 1. [`Redacted<T>`] — wrap any sensitive value (an applicant name, a CPF/CNPJ,
//!    a credential) and it becomes *structurally* impossible to leak: its
//!    `Debug`, `Display`, and `Serialize` impls all emit a fixed placeholder,
//!    never the inner value. That closes every common leak path at once — a
//!    `tracing` field (`%x` uses `Display`, `?x` uses `Debug`), a `format!`, a
//!    `thiserror` `#[error("… {0}")]`, and `serde_json` into a webhook body. The
//!    real value is reachable only through the single, greppable
//!    [`Redacted::expose`] escape hatch, used solely at the boundary that must
//!    see it (e.g. an encrypted store write).
//!
//! 2. [`RawProviderPayload`] — the same guarantee specialized for raw bytes (a
//!    webhook body, a vendor HTTP response). It reveals only the byte length for
//!    operational correlation; the bytes themselves never reach a formatter.
//!
//! 3. [`redact_pii`] — a free-text scrubber for the defense-in-depth case where
//!    a string still reaches a log despite the typed guards. It masks the
//!    Brazilian document-number and email patterns that can be detected
//!    structurally (CPF, CNPJ, email). Names and other free-form PII cannot be
//!    pattern-matched, so they must travel inside [`Redacted`] /
//!    [`RawProviderPayload`] — the scrubber is the net, not the wall.
//!
//! Like the rest of the crate, this module is **pure**: no I/O, no clock, no new
//! dependencies. Every guarantee here is deterministic and unit-tested.

use std::borrow::Cow;
use std::fmt;

use serde::{Serialize, Serializer};

/// The text emitted in place of any redacted value.
pub const PLACEHOLDER: &str = "[REDACTED]";

/// A wrapper that holds a sensitive value but refuses to reveal it through any
/// formatting or serialization path that could feed a log, error message,
/// trace, or webhook body.
///
/// `Debug`, `Display`, and `Serialize` all render [`PLACEHOLDER`] regardless of
/// `T`, so a `Redacted<T>` is safe to embed in a struct that is logged with
/// `{:?}`, recorded as a `tracing` field, interpolated into a `thiserror`
/// message, or serialized to JSON. The inner value is reachable only through
/// [`expose`](Self::expose) / [`into_inner`](Self::into_inner) — a deliberate,
/// auditable seam (grep for `.expose()` to find every read of raw PII).
///
/// Note there is intentionally **no** `Deserialize` impl: this guard is for
/// *output* redaction. A value is wrapped at the point it is constructed from a
/// raw source; it is never round-tripped back from the placeholder.
///
/// **Not for secret comparison.** The derived `PartialEq`/`Eq`/`Hash` defer to
/// `T`'s ordinary, short-circuiting implementation, so they are **not**
/// constant-time. Wrapping a secret here keeps it out of logs, but do not use
/// `==` on a `Redacted` to check an HMAC tag, an API token, or a webhook
/// signature — that comparison is timing-observable. For those, [`expose`] the
/// value and compare it with a constant-time primitive (e.g.
/// `subtle::ConstantTimeEq`) instead.
///
/// [`expose`]: Self::expose
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Redacted<T>(T);

impl<T> Redacted<T> {
    /// Wrap a sensitive value.
    pub fn new(value: T) -> Self {
        Self(value)
    }

    /// The single escape hatch to the inner value, by reference. Named so that a
    /// `grep -rn '\.expose()'` enumerates every place raw PII is read.
    pub fn expose(&self) -> &T {
        &self.0
    }

    /// Consume the guard and return the inner value, for the boundary that must
    /// own it (e.g. a write to the encrypted store).
    pub fn into_inner(self) -> T {
        self.0
    }

    /// Transform the inner value while keeping it wrapped, so the result is never
    /// momentarily unguarded.
    pub fn map<U>(self, f: impl FnOnce(T) -> U) -> Redacted<U> {
        Redacted(f(self.0))
    }
}

impl<T> fmt::Debug for Redacted<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(PLACEHOLDER)
    }
}

impl<T> fmt::Display for Redacted<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(PLACEHOLDER)
    }
}

impl<T> Serialize for Redacted<T> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(PLACEHOLDER)
    }
}

impl<T> From<T> for Redacted<T> {
    fn from(value: T) -> Self {
        Self(value)
    }
}

/// A raw, unparsed provider payload — a KYC/AML webhook body or a vendor HTTP
/// response. These carry the full applicant dossier (names, document numbers,
/// addresses, adverse-media hits), so the bytes must never reach a log, error,
/// trace, or outbound webhook body.
///
/// This newtype makes that structural: `Debug`/`Display`/`Serialize` reveal only
/// the byte length (safe operational metadata), and the bytes are reachable only
/// through [`expose`](Self::expose) — the boundary that parses them into a
/// PII-free verdict or hands them to a signature verifier.
#[derive(Clone, PartialEq, Eq)]
pub struct RawProviderPayload {
    bytes: Vec<u8>,
}

impl RawProviderPayload {
    /// Wrap raw provider bytes.
    pub fn new(bytes: impl Into<Vec<u8>>) -> Self {
        Self {
            bytes: bytes.into(),
        }
    }

    /// The escape hatch to the raw bytes, for the parse / signature-verify
    /// boundary. As with [`Redacted::expose`], grep-able by design.
    pub fn expose(&self) -> &[u8] {
        &self.bytes
    }

    /// Consume the guard and return the raw bytes.
    pub fn into_inner(self) -> Vec<u8> {
        self.bytes
    }

    /// Byte length — safe to log for correlation, carries no content.
    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    /// Whether the payload is empty.
    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }
}

impl fmt::Debug for RawProviderPayload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "RawProviderPayload {{ len: {}, body: {PLACEHOLDER} }}",
            self.bytes.len()
        )
    }
}

impl fmt::Display for RawProviderPayload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{PLACEHOLDER} ({} bytes)", self.bytes.len())
    }
}

impl Serialize for RawProviderPayload {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        // A struct shape, so a body accidentally placed in a JSON log/webhook
        // surfaces only the length and the placeholder — never the bytes.
        use serde::ser::SerializeStruct;
        let mut s = serializer.serialize_struct("RawProviderPayload", 2)?;
        s.serialize_field("len", &self.bytes.len())?;
        s.serialize_field("body", PLACEHOLDER)?;
        s.end()
    }
}

const REDACTED_CPF: &str = "[REDACTED_CPF]";
const REDACTED_CNPJ: &str = "[REDACTED_CNPJ]";
const REDACTED_EMAIL: &str = "[REDACTED_EMAIL]";

/// Scrub the structurally-detectable Brazilian PII patterns — CPF, CNPJ, and
/// email — from a free-text string, returning a [`Cow`] that borrows the input
/// unchanged when nothing matched (no allocation in the clean case).
///
/// This is the last-resort net for any string that still reaches a log, error,
/// or trace despite the typed [`Redacted`] / [`RawProviderPayload`] guards. It
/// detects:
///
/// * **CPF** — a token of only digits and `.`/`-` with exactly 11 digits
///   (`123.456.789-09` or `12345678909`) → `[REDACTED_CPF]`.
/// * **CNPJ** — the same with exactly 14 digits (`12.345.678/0001-95` or
///   `12345678000195`) → `[REDACTED_CNPJ]`.
/// * **email** — a `local@domain.tld` token → `[REDACTED_EMAIL]`.
///
/// It is deliberately conservative on free digit runs: only an *exactly* 11- or
/// 14-digit token is masked, so order ids, status codes, and millisecond/epoch
/// timestamps are left intact. The trade-off is that any bare 11/14-digit run is
/// treated as a document number (a Brazilian phone without a country code is 11
/// digits, for instance) and masked — over-redaction here is the safe direction.
///
/// **Out of scope by design.** Only the three structurally-unambiguous patterns
/// above are masked. An RG (`12.345.678-9`, ~9 digits, no canonical length), a
/// passport number (alphanumeric), a phone written with a country code
/// (`+5511987654321`), and any document fused to letters (`cpf12345678909`) are
/// *not* detected — matching them would also swallow ordinary identifiers and
/// defeat the conservative-by-construction contract above.
///
/// **Names and other free-form PII cannot be pattern-matched** at all. These,
/// and the out-of-scope shapes just listed, must travel inside [`Redacted`] /
/// [`RawProviderPayload`] so they never reach a log in the first place — the
/// scrubber is the net, not the wall.
pub fn redact_pii(input: &str) -> Cow<'_, str> {
    let mut out = String::with_capacity(input.len());
    let mut changed = false;

    let mut idx = 0;
    while idx < input.len() {
        let rest = &input[idx..];
        // A token is a maximal run of characters that could form a CPF/CNPJ
        // (digits, `.`, `-`, `/`) or an email (alnum, `.`, `_`, `%`, `+`, `-`,
        // `@`). Everything else (whitespace, quotes, JSON punctuation, commas)
        // is a boundary copied through verbatim.
        let ch = rest.chars().next().expect("non-empty rest");
        if is_token_char(ch) {
            let tok_len = rest.find(|c: char| !is_token_char(c)).unwrap_or(rest.len());
            push_classified_token(&mut out, &rest[..tok_len], &mut changed);
            idx += tok_len;
        } else {
            out.push(ch);
            idx += ch.len_utf8();
        }
    }

    if changed {
        Cow::Owned(out)
    } else {
        Cow::Borrowed(input)
    }
}

fn is_token_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '/' | '_' | '%' | '+' | '@')
}

/// Classify one token and push either its redaction or the token verbatim.
/// Leading/trailing structural separators (`.`/`-`/`/`, e.g. a sentence period
/// abutting an email) are preserved around the classified core.
fn push_classified_token(out: &mut String, token: &str, changed: &mut bool) {
    let is_sep = |c: char| matches!(c, '.' | '-' | '/');
    let trimmed_front = token.trim_start_matches(is_sep);
    let lead = &token[..token.len() - trimmed_front.len()];
    let core = trimmed_front.trim_end_matches(is_sep);
    let trail = &token[lead.len() + core.len()..];

    out.push_str(lead);
    match classify_core(core) {
        Some(redaction) => {
            out.push_str(redaction);
            *changed = true;
        }
        None => out.push_str(core),
    }
    out.push_str(trail);
}

/// The PII verdict for a trimmed token core, or `None` to keep it verbatim.
fn classify_core(core: &str) -> Option<&'static str> {
    if core.is_empty() {
        return None;
    }

    // Email: exactly one `@`, non-empty local part, and a dotted domain whose
    // labels are all non-empty (rejects `@x`, `a@`, `a@b.`, `a@.b`).
    if let Some((local, domain)) = core.split_once('@') {
        if !local.is_empty()
            && !domain.contains('@')
            && domain.contains('.')
            && domain.split('.').all(|label| !label.is_empty())
        {
            return Some(REDACTED_EMAIL);
        }
        return None;
    }

    // Document number: only digits and `.`/`-`/`/`, classified by digit count.
    let only_doc_chars = core
        .bytes()
        .all(|b| b.is_ascii_digit() || matches!(b, b'.' | b'-' | b'/'));
    if only_doc_chars {
        match core.bytes().filter(u8::is_ascii_digit).count() {
            11 => return Some(REDACTED_CPF),
            14 => return Some(REDACTED_CNPJ),
            _ => return None,
        }
    }

    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use thiserror::Error;

    // ---- Redacted<T>: structural redaction across every leak path -----------

    #[test]
    fn redacted_debug_and_display_hide_the_value() {
        let secret = Redacted::new("Joao da Silva");
        assert_eq!(format!("{secret:?}"), PLACEHOLDER);
        assert_eq!(format!("{secret}"), PLACEHOLDER);
        assert!(!format!("{secret:?} {secret}").contains("Joao"));
    }

    #[test]
    fn redacted_serialize_hides_the_value() {
        let secret = Redacted::new("123.456.789-09".to_string());
        let json = serde_json::to_string(&secret).unwrap();
        assert_eq!(json, "\"[REDACTED]\"");
        assert!(!json.contains("123"));
    }

    #[test]
    fn redacted_inside_a_logged_struct_leaks_nothing() {
        // Mimics an adapter/webhook log record: opaque refs + verdict stay,
        // the applicant name is wrapped and never appears.
        #[derive(Debug, Serialize)]
        struct AuditLine {
            provider_ref: &'static str,
            verdict: &'static str,
            applicant_name: Redacted<&'static str>,
        }
        let line = AuditLine {
            provider_ref: "applicant-opaque-1",
            verdict: "confirmed_hit",
            applicant_name: Redacted::new("Joao da Silva"),
        };

        let dbg = format!("{line:?}");
        let json = serde_json::to_string(&line).unwrap();
        for rendered in [&dbg, &json] {
            assert!(rendered.contains("applicant-opaque-1"), "ref must survive");
            assert!(rendered.contains("confirmed_hit"), "verdict must survive");
            assert!(rendered.contains(PLACEHOLDER), "placeholder must show");
            assert!(!rendered.contains("Joao"), "name must never appear");
            assert!(!rendered.contains("Silva"), "name must never appear");
        }
    }

    #[test]
    fn redacted_in_a_thiserror_message_does_not_leak() {
        #[derive(Debug, Error)]
        #[error("provider rejected applicant: {0}")]
        struct RejectionError(Redacted<String>);

        let err = RejectionError(Redacted::new("CPF 123.456.789-09 / Joao".to_string()));
        let shown = err.to_string();
        assert_eq!(shown, "provider rejected applicant: [REDACTED]");
        assert!(!shown.contains("123"));
        assert!(!shown.contains("Joao"));
    }

    #[test]
    fn expose_and_into_inner_return_the_value() {
        let secret = Redacted::new("doc-number".to_string());
        assert_eq!(secret.expose(), "doc-number");
        assert_eq!(secret.into_inner(), "doc-number".to_string());
    }

    #[test]
    fn map_keeps_the_value_wrapped() {
        let secret = Redacted::new("  raw-name  ".to_string());
        let trimmed = secret.map(|s| s.trim().to_string());
        assert_eq!(trimmed.expose(), "raw-name");
        assert_eq!(format!("{trimmed:?}"), PLACEHOLDER); // still redacted
    }

    #[test]
    fn from_and_equality_work() {
        let a: Redacted<u32> = 42u32.into();
        let b = Redacted::new(42u32);
        assert_eq!(a, b);
        assert_ne!(a, Redacted::new(7u32));
    }

    // ---- RawProviderPayload: bytes never reach a formatter ------------------

    #[test]
    fn raw_payload_debug_display_and_json_hide_the_body() {
        let body = br#"{"applicant":{"name":"Joao da Silva","cpf":"123.456.789-09"}}"#.to_vec();
        let len = body.len();
        let payload = RawProviderPayload::new(body);

        let dbg = format!("{payload:?}");
        let disp = format!("{payload}");
        let json = serde_json::to_string(&payload).unwrap();

        for rendered in [&dbg, &disp, &json] {
            assert!(
                !rendered.contains("Joao"),
                "name must never appear: {rendered}"
            );
            assert!(
                !rendered.contains("123.456"),
                "cpf must never appear: {rendered}"
            );
            assert!(
                !rendered.contains("applicant"),
                "body key must never appear: {rendered}"
            );
            assert!(
                rendered.contains(PLACEHOLDER),
                "placeholder must show: {rendered}"
            );
        }
        // Length is preserved as safe correlation metadata.
        assert!(dbg.contains(&len.to_string()));
        assert!(json.contains(&len.to_string()));
    }

    #[test]
    fn raw_payload_exposes_bytes_only_through_expose() {
        let payload = RawProviderPayload::new(b"raw-body".to_vec());
        assert_eq!(payload.expose(), b"raw-body");
        assert_eq!(payload.len(), 8);
        assert!(!payload.is_empty());
        assert!(RawProviderPayload::new(Vec::new()).is_empty());
        assert_eq!(payload.into_inner(), b"raw-body".to_vec());
    }

    #[test]
    fn raw_payload_in_a_log_line_simulation() {
        // The exact misuse the guard defends against: someone logs the payload.
        let payload = RawProviderPayload::new(
            br#"{"name":"Maria Souza","email":"maria@example.com"}"#.to_vec(),
        );
        let log_line = format!("received provider webhook: {payload:?}");
        assert!(!log_line.contains("Maria"));
        assert!(!log_line.contains("maria@example.com"));
        assert!(log_line.contains("received provider webhook"));
    }

    // ---- redact_pii: the free-text scrubber ---------------------------------

    #[test]
    fn scrubs_cpf_formatted_and_bare() {
        let formatted = redact_pii("subject cpf 123.456.789-09 failed");
        assert_eq!(formatted, "subject cpf [REDACTED_CPF] failed");
        let bare = redact_pii("doc=12345678909 mismatch");
        assert_eq!(bare, "doc=[REDACTED_CPF] mismatch");
    }

    #[test]
    fn scrubs_cnpj_formatted_and_bare() {
        let formatted = redact_pii("company 12.345.678/0001-95 onboarding");
        assert_eq!(formatted, "company [REDACTED_CNPJ] onboarding");
        let bare = redact_pii("cnpj 12345678000195 ok");
        assert_eq!(bare, "cnpj [REDACTED_CNPJ] ok");
    }

    #[test]
    fn scrubs_email_even_with_trailing_punctuation() {
        assert_eq!(
            redact_pii("contact joao.silva+kyc@example.com.br for details"),
            "contact [REDACTED_EMAIL] for details"
        );
        // Sentence period abutting the address must not defeat detection.
        assert_eq!(
            redact_pii("sent to maria@example.com."),
            "sent to [REDACTED_EMAIL]."
        );
    }

    #[test]
    fn scrubs_pii_embedded_in_a_raw_json_string() {
        let raw = r#"{"cpf":"123.456.789-09","email":"joao@example.com","ref":"applicant-1"}"#;
        let scrubbed = redact_pii(raw);
        assert!(!scrubbed.contains("123.456.789-09"));
        assert!(!scrubbed.contains("joao@example.com"));
        assert!(scrubbed.contains("[REDACTED_CPF]"));
        assert!(scrubbed.contains("[REDACTED_EMAIL]"));
        // The opaque ref is not PII and is preserved for correlation.
        assert!(scrubbed.contains("applicant-1"));
    }

    #[test]
    fn preserves_verdict_tokens_refs_and_short_numbers() {
        // Nothing here is PII; the scrubber must be a no-op and borrow the input.
        let clean = "gate=pay_in status=confirmed_hit reason=sanctions_confirmed \
                     provider_ref=applicant-ref-opaque order=42 http=502";
        let out = redact_pii(clean);
        assert_eq!(out, clean);
        assert!(matches!(out, Cow::Borrowed(_)), "no allocation when clean");
    }

    #[test]
    fn does_not_mask_non_document_digit_runs() {
        // 13-digit epoch-millis timestamp and a 16-digit value are not 11/14, so
        // they are left intact — only true CPF/CNPJ lengths are masked.
        let out = redact_pii("ts=1718000000000 seq=1234567890123456");
        assert_eq!(out, "ts=1718000000000 seq=1234567890123456");
    }

    #[test]
    fn masks_multiple_pii_in_one_line() {
        let out = redact_pii("cpf 123.456.789-09 cnpj 12.345.678/0001-95 mail a@b.com done");
        assert_eq!(
            out,
            "cpf [REDACTED_CPF] cnpj [REDACTED_CNPJ] mail [REDACTED_EMAIL] done"
        );
    }

    #[test]
    fn does_not_mangle_paths_or_words_with_digits() {
        // Paths (slashes + a version digit) and hyphenated refs must survive.
        let out = redact_pii("GET /api/v1/applicants/applicant-7b2 -> 200");
        assert_eq!(out, "GET /api/v1/applicants/applicant-7b2 -> 200");
    }
}
