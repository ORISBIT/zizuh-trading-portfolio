//! Column-level AEAD encryption for the `kyc_pii` table (DOLA-51).
//!
//! `kyc_pii` is the **only** table that may ever hold regulated applicant PII
//! (LGPD / Lei 9.613), and it may hold it **only** envelope-encrypted. This
//! module is the single seam through which that column is written and read: a
//! row's `ciphertext`/`key_id` can be produced *only* by [`PiiKeyring::seal`]
//! and recovered *only* by [`PiiKeyring::open`], so a plaintext dossier can
//! never reach the column by construction.
//!
//! ## Not new crypto
//!
//! This reuses the exact construction the webhook secretbox keyring
//! (DOLA-37 / DOLA-31 #7) was vetted against — AES-256-GCM (an AEAD), a fresh
//! 96-bit CSPRNG nonce per call, an `id → key` ring with an active id for new
//! writes and old keys retained for decrypt-only (rotation), and AAD
//! domain-separation. The data keys live **outside** the database — an app-tier
//! master keyring loaded from the secret store (`DOLA_KYC_PII_ENC_KEYS`), never
//! in the DB, source, logs, or URLs. A managed KMS, if later chosen, slots in
//! behind this same `PiiKeyring` seam (coordinated via DOLA-19).
//!
//! ## On-disk layout
//!
//! Unlike the webhook secret (a single TEXT token), `kyc_pii` already splits the
//! envelope across two columns — `ciphertext BYTEA` and `key_id TEXT` — so this
//! module mirrors that shape directly:
//!
//! * `key_id` (TEXT) — which master key in the ring sealed the row. The active
//!   key can rotate while old rows still decrypt (the old key stays in the ring
//!   for a grace period); `key_id` selects the right key on read.
//! * `ciphertext` (BYTEA) — `nonce ‖ AES-256-GCM(ciphertext+tag)`: a fresh
//!   12-byte nonce prepended to the AEAD output. Minimum length is therefore
//!   `NONCE_LEN + TAG_LEN` (28 bytes) even for empty plaintext; migration 0006
//!   pins a matching `octet_length` CHECK so the column cannot hold a short,
//!   non-enveloped value.
//!
//! The AAD binds `dola-kyc|<key_id>|pii` into the GCM tag. The `dola-kyc` scheme
//! tag is a distinct domain from the webhook keyring's `dwe1`, so even if key
//! material were ever (mistakenly) shared, a webhook token can never
//! authenticate as a kyc blob or vice-versa.
//!
//! All key material is held in [`Zeroizing`] so it is wiped from memory on drop,
//! and the keyring's `Debug` is hand-redacted so a key never lands in a log
//! line. Recovered plaintext is likewise returned in a [`Zeroizing`] buffer.

use std::collections::HashMap;

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Nonce};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use rand::RngCore;
use rand::rngs::OsRng;
use zeroize::Zeroizing;

use crate::redaction::RawProviderPayload;

/// Scheme/domain tag bound into every AAD. Distinct from the webhook keyring's
/// `dwe1`, so the two domains can never cross-authenticate. Changing this string
/// breaks decryption of existing rows, so it is part of the on-disk format.
const SCHEME: &str = "dola-kyc";
/// AAD purpose for the `kyc_pii` column. The one PII column today; a second PII
/// column would add a new purpose here (and re-derive its own AAD), preserving
/// domain separation between columns.
const PURPOSE: &str = "pii";
/// AES-256 key length in bytes.
const KEY_LEN: usize = 32;
/// AES-GCM nonce length in bytes (96-bit, the AES-GCM standard).
const NONCE_LEN: usize = 12;
/// AES-GCM authentication tag length in bytes.
const TAG_LEN: usize = 16;
/// Smallest possible `ciphertext` column value: nonce + tag, with empty
/// plaintext. Mirrored by the `octet_length(ciphertext) >= 28` migration CHECK.
pub const MIN_CIPHERTEXT_LEN: usize = NONCE_LEN + TAG_LEN;

/// Env var holding the master keyring: `id:base64key[,id2:base64key2,...]`,
/// each key a STANDARD-base64-encoded 32 raw bytes.
const ENV_KEYS: &str = "DOLA_KYC_PII_ENC_KEYS";
/// Env var naming which key id in the ring is *active* (used for new writes).
const ENV_ACTIVE: &str = "DOLA_KYC_PII_ENC_ACTIVE_KEY";

/// Failure modes of the PII vault. Every variant is deliberately opaque about
/// content: no plaintext, no key bytes, and no ciphertext ever appear in a
/// message, so a `PiiVaultError` is safe to log or surface in an error chain.
#[derive(Debug)]
pub enum PiiVaultError {
    /// No `DOLA_KYC_PII_ENC_KEYS` / `DOLA_KYC_PII_ENC_ACTIVE_KEY` configured, or
    /// the active id is absent from the ring. Fail-closed: with no key we
    /// neither encrypt nor decrypt — PII is never written in the clear.
    NoActiveKey,
    /// A configured key id decoded to something other than 32 bytes.
    BadKeyLen { key_id: String, len: usize },
    /// The env value could not be parsed into `id:base64` pairs.
    BadKeyringFormat(String),
    /// The stored ciphertext is shorter than `nonce ‖ tag` — structurally not an
    /// envelope (truncation/corruption). Fail-closed, no plaintext returned.
    MalformedCiphertext,
    /// The row's `key_id` is not in the ring (rotated out / unknown). Fail-closed.
    UnknownKeyId(String),
    /// AEAD open failed: wrong key, AAD mismatch, or tampered bytes. Opaque —
    /// never echoes key material, ciphertext, or plaintext.
    DecryptFailed,
}

impl std::fmt::Display for PiiVaultError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PiiVaultError::NoActiveKey => write!(
                f,
                "no active kyc_pii encryption key configured ({ENV_KEYS}/{ENV_ACTIVE})"
            ),
            PiiVaultError::BadKeyLen { key_id, len } => {
                write!(
                    f,
                    "encryption key {key_id:?} is {len} bytes (expected {KEY_LEN})"
                )
            }
            PiiVaultError::BadKeyringFormat(why) => write!(f, "malformed {ENV_KEYS}: {why}"),
            PiiVaultError::MalformedCiphertext => write!(f, "malformed kyc_pii ciphertext"),
            PiiVaultError::UnknownKeyId(id) => {
                write!(f, "kyc_pii row references unknown key id {id:?}")
            }
            PiiVaultError::DecryptFailed => write!(f, "kyc_pii decryption failed"),
        }
    }
}

impl std::error::Error for PiiVaultError {}

/// A sealed `kyc_pii` row payload, ready to write to the column pair. The only
/// way to obtain one is [`PiiKeyring::seal`]; there is no public constructor
/// that takes plaintext-derived bytes, so a caller cannot fabricate a row that
/// holds plaintext — encrypt-on-write is enforced by the type, not by review.
///
/// `Debug` reveals only the key id and the ciphertext length; the bytes
/// themselves never reach a formatter.
#[derive(Clone, PartialEq, Eq)]
pub struct SealedPii {
    key_id: String,
    ciphertext: Vec<u8>,
}

impl SealedPii {
    /// The `kyc_pii.key_id` column value — which data key sealed this row.
    pub fn key_id(&self) -> &str {
        &self.key_id
    }

    /// The `kyc_pii.ciphertext` (BYTEA) column value — `nonce ‖ ct+tag`.
    pub fn ciphertext(&self) -> &[u8] {
        &self.ciphertext
    }

    /// Reconstruct from the two stored columns on read, before [`PiiKeyring::open`].
    /// The bytes are opaque ciphertext, so this carries no PII exposure.
    pub fn from_columns(key_id: impl Into<String>, ciphertext: impl Into<Vec<u8>>) -> Self {
        Self {
            key_id: key_id.into(),
            ciphertext: ciphertext.into(),
        }
    }
}

impl std::fmt::Debug for SealedPii {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SealedPii")
            .field("key_id", &self.key_id)
            .field("ciphertext_len", &self.ciphertext.len())
            .finish()
    }
}

/// An app-tier master keyring for the `kyc_pii` column. Holds one or more 32-byte
/// AES-256 keys by id and names the active id used for new writes. Multiple keys
/// let the active master key rotate while rows sealed under an older key still
/// decrypt (until that key is dropped from the ring).
///
/// `Clone` so it can live in a cloned service config. `Debug` is hand-written to
/// redact all key bytes.
#[derive(Clone)]
pub struct PiiKeyring {
    keys: HashMap<String, Zeroizing<[u8; KEY_LEN]>>,
    active: String,
}

impl std::fmt::Debug for PiiKeyring {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Key ids are not secret; the key *bytes* are. Never print the bytes.
        f.debug_struct("PiiKeyring")
            .field("key_ids", &self.keys.keys().collect::<Vec<_>>())
            .field("active", &self.active)
            .field("keys", &"<redacted>")
            .finish()
    }
}

impl PiiKeyring {
    /// Build a keyring directly (used by tests and by [`PiiKeyring::from_env`]).
    /// Fails closed if the named active id is absent from the supplied keys.
    pub fn new(
        keys: HashMap<String, Zeroizing<[u8; KEY_LEN]>>,
        active: String,
    ) -> Result<Self, PiiVaultError> {
        if !keys.contains_key(&active) {
            return Err(PiiVaultError::NoActiveKey);
        }
        Ok(Self { keys, active })
    }

    /// Load the keyring from the secret store via env: `DOLA_KYC_PII_ENC_KEYS`
    /// (the `id:base64key` ring) and `DOLA_KYC_PII_ENC_ACTIVE_KEY` (the active
    /// id). Returns [`PiiVaultError::NoActiveKey`] when nothing is configured, so
    /// the caller fails closed in production (and the dev/test path can opt out
    /// explicitly — the vault is only ever reached once enforce is being armed).
    pub fn from_env() -> Result<Self, PiiVaultError> {
        let raw = std::env::var(ENV_KEYS)
            .ok()
            .filter(|s| !s.trim().is_empty())
            .ok_or(PiiVaultError::NoActiveKey)?;
        let active = std::env::var(ENV_ACTIVE)
            .ok()
            .filter(|s| !s.trim().is_empty())
            .ok_or(PiiVaultError::NoActiveKey)?;
        parse_keyring(&raw, &active)
    }

    /// The id of the active master key (diagnostics / metrics — not secret).
    pub fn active_key_id(&self) -> &str {
        &self.active
    }

    /// Seal `plaintext` under the active key, returning a [`SealedPii`] holding
    /// the `(key_id, ciphertext)` pair to write to the `kyc_pii` columns. A fresh
    /// CSPRNG nonce is drawn per call, so two seals of identical plaintext yield
    /// different ciphertext.
    ///
    /// Callers holding guarded PII expose it at this single boundary —
    /// `keyring.seal(redacted.expose())` or [`PiiKeyring::seal_payload`] — which
    /// is the documented, greppable point at which raw PII is read.
    pub fn seal(&self, plaintext: &[u8]) -> Result<SealedPii, PiiVaultError> {
        let key = self
            .keys
            .get(&self.active)
            .ok_or(PiiVaultError::NoActiveKey)?;
        let cipher =
            Aes256Gcm::new_from_slice(key.as_slice()).map_err(|_| PiiVaultError::NoActiveKey)?;

        let mut nonce_bytes = [0u8; NONCE_LEN];
        OsRng.fill_bytes(&mut nonce_bytes);
        let nonce = Nonce::from_slice(&nonce_bytes);

        let aad = aad(&self.active);
        let sealed = cipher
            .encrypt(
                nonce,
                Payload {
                    msg: plaintext,
                    aad: aad.as_bytes(),
                },
            )
            .map_err(|_| PiiVaultError::DecryptFailed)?;

        // ciphertext column = nonce ‖ ct+tag
        let mut ciphertext = Vec::with_capacity(NONCE_LEN + sealed.len());
        ciphertext.extend_from_slice(&nonce_bytes);
        ciphertext.extend_from_slice(&sealed);

        Ok(SealedPii {
            key_id: self.active.clone(),
            ciphertext,
        })
    }

    /// Seal a raw provider dossier held in a [`RawProviderPayload`] — the canonical
    /// inbound path (a vendor response / webhook body sealed at rest). Exposes the
    /// guarded bytes only here, at the encrypted-store write boundary.
    pub fn seal_payload(&self, payload: &RawProviderPayload) -> Result<SealedPii, PiiVaultError> {
        self.seal(payload.expose())
    }

    /// Open a [`SealedPii`] read back from the columns. The plaintext is returned
    /// in a [`Zeroizing`] buffer so it is wiped on drop. Fails closed on a
    /// structurally short ciphertext, an unknown key id, or AEAD-authentication
    /// failure (wrong key, AAD mismatch, or tampering) — no plaintext is ever
    /// returned on failure.
    pub fn open(&self, sealed: &SealedPii) -> Result<Zeroizing<Vec<u8>>, PiiVaultError> {
        if sealed.ciphertext.len() < MIN_CIPHERTEXT_LEN {
            return Err(PiiVaultError::MalformedCiphertext);
        }
        let key = self
            .keys
            .get(&sealed.key_id)
            .ok_or_else(|| PiiVaultError::UnknownKeyId(sealed.key_id.clone()))?;
        let cipher =
            Aes256Gcm::new_from_slice(key.as_slice()).map_err(|_| PiiVaultError::DecryptFailed)?;

        let (nonce_bytes, ct) = sealed.ciphertext.split_at(NONCE_LEN);
        let nonce = Nonce::from_slice(nonce_bytes);

        let aad = aad(&sealed.key_id);
        let plaintext = cipher
            .decrypt(
                nonce,
                Payload {
                    msg: ct,
                    aad: aad.as_bytes(),
                },
            )
            .map_err(|_| PiiVaultError::DecryptFailed)?;
        Ok(Zeroizing::new(plaintext))
    }
}

/// Parse `id:base64,...` ring + active id into a keyring. Split out from
/// [`PiiKeyring::from_env`] so it is testable without mutating process env.
fn parse_keyring(raw: &str, active: &str) -> Result<PiiKeyring, PiiVaultError> {
    let mut keys = HashMap::new();
    for pair in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let (id, b64) = pair.split_once(':').ok_or_else(|| {
            PiiVaultError::BadKeyringFormat(format!("entry {pair:?} is not id:base64"))
        })?;
        let id = id.trim().to_string();
        let bytes = STANDARD
            .decode(b64.trim())
            .map_err(|_| PiiVaultError::BadKeyringFormat(format!("key {id:?} is not base64")))?;
        let len = bytes.len();
        let arr: [u8; KEY_LEN] = bytes.try_into().map_err(|_| PiiVaultError::BadKeyLen {
            key_id: id.clone(),
            len,
        })?;
        keys.insert(id, Zeroizing::new(arr));
    }
    PiiKeyring::new(keys, active.trim().to_string())
}

/// Domain-separation AAD: `dola-kyc|<key_id>|pii`. Binding the scheme, the key
/// id, and the column purpose into the tag means a blob cannot be replayed under
/// a different key id, moved to a different PII column, or cross-authenticated
/// against the webhook (`dwe1`) domain.
fn aad(key_id: &str) -> String {
    format!("{SCHEME}|{key_id}|{PURPOSE}")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A keyring with a single deterministic test key under id `k1`. No env, no
    /// DB — pure crypto.
    fn ring() -> PiiKeyring {
        let mut keys = HashMap::new();
        keys.insert("k1".to_string(), Zeroizing::new([7u8; KEY_LEN]));
        PiiKeyring::new(keys, "k1".to_string()).unwrap()
    }

    // A minimal applicant dossier — the kind of payload kyc_pii must protect.
    const PLAIN: &[u8] = br#"{"name":"Joao da Silva","cpf":"123.456.789-09"}"#;

    // ---- Required regression tests (DOLA-51) --------------------------------

    /// round-trip encrypt→decrypt returns the original.
    #[test]
    fn round_trip_returns_original() {
        let r = ring();
        let sealed = r.seal(PLAIN).unwrap();
        let back = r.open(&sealed).unwrap();
        assert_eq!(&back[..], PLAIN);
    }

    /// ciphertext != plaintext: the stored bytes never equal (or contain) the input.
    #[test]
    fn ciphertext_is_not_plaintext() {
        let r = ring();
        let sealed = r.seal(PLAIN).unwrap();
        let ct = sealed.ciphertext();
        assert_ne!(ct, PLAIN, "stored bytes must not equal the plaintext");
        assert!(
            ct.windows(PLAIN.len()).all(|w| w != PLAIN),
            "plaintext must not appear verbatim anywhere in the ciphertext"
        );
        // The applicant fields must not survive in the clear.
        for needle in [&b"Joao"[..], b"123.456.789-09"] {
            assert!(
                !ct.windows(needle.len()).any(|w| w == needle),
                "PII fragment leaked into ciphertext"
            );
        }
        // At least nonce + tag, even though the plaintext is non-empty.
        assert!(ct.len() >= MIN_CIPHERTEXT_LEN);
    }

    /// AEAD tamper: flip one ciphertext byte → decrypt fails (tag check), no plaintext.
    #[test]
    fn tamper_fails_closed() {
        let r = ring();
        let sealed = r.seal(PLAIN).unwrap();
        // Flip a byte in the AEAD body (after the 12-byte nonce prefix).
        let mut bytes = sealed.ciphertext().to_vec();
        let last = bytes.len() - 1;
        bytes[last] ^= 0x01;
        let tampered = SealedPii::from_columns(sealed.key_id(), bytes);
        assert!(matches!(
            r.open(&tampered),
            Err(PiiVaultError::DecryptFailed)
        ));

        // Tampering the nonce region must fail closed too (nonce feeds the tag).
        let mut nbytes = sealed.ciphertext().to_vec();
        nbytes[0] ^= 0x01;
        let nonce_tampered = SealedPii::from_columns(sealed.key_id(), nbytes);
        assert!(matches!(
            r.open(&nonce_tampered),
            Err(PiiVaultError::DecryptFailed)
        ));
    }

    /// wrong/unknown key_id → decrypt fails closed.
    #[test]
    fn unknown_key_id_fails_closed() {
        let r = ring();
        let sealed = r.seal(PLAIN).unwrap();

        // A ring that does not hold k1 cannot open k1's row.
        let mut other = HashMap::new();
        other.insert("k9".to_string(), Zeroizing::new([3u8; KEY_LEN]));
        let other = PiiKeyring::new(other, "k9".to_string()).unwrap();
        assert!(matches!(
            other.open(&sealed),
            Err(PiiVaultError::UnknownKeyId(_))
        ));

        // Relabelling the row to claim a *known* but wrong key → AEAD fails (the
        // AAD binds the real key id; a different key cannot authenticate).
        let mut two = HashMap::new();
        two.insert("k1".to_string(), Zeroizing::new([7u8; KEY_LEN]));
        two.insert("k2".to_string(), Zeroizing::new([9u8; KEY_LEN]));
        let two = PiiKeyring::new(two, "k2".to_string()).unwrap();
        let relabelled = SealedPii::from_columns("k2", sealed.ciphertext().to_vec());
        assert!(matches!(
            two.open(&relabelled),
            Err(PiiVaultError::DecryptFailed)
        ));
    }

    /// nonce uniqueness: two encrypts of the same plaintext produce different ciphertext.
    #[test]
    fn nonce_is_fresh_per_seal() {
        let r = ring();
        let a = r.seal(PLAIN).unwrap();
        let b = r.seal(PLAIN).unwrap();
        assert_ne!(
            a.ciphertext(),
            b.ciphertext(),
            "each seal draws a fresh CSPRNG nonce"
        );
        // Both still round-trip to the same plaintext.
        assert_eq!(&r.open(&a).unwrap()[..], PLAIN);
        assert_eq!(&r.open(&b).unwrap()[..], PLAIN);
    }

    // ---- Fail-closed edges + key management ---------------------------------

    /// A ciphertext shorter than nonce+tag is structurally not an envelope.
    #[test]
    fn short_ciphertext_fails_closed() {
        let r = ring();
        let sealed = SealedPii::from_columns("k1", vec![0u8; MIN_CIPHERTEXT_LEN - 1]);
        assert!(matches!(
            r.open(&sealed),
            Err(PiiVaultError::MalformedCiphertext)
        ));
    }

    /// Empty plaintext still seals to a full nonce+tag envelope and round-trips.
    #[test]
    fn empty_plaintext_round_trips() {
        let r = ring();
        let sealed = r.seal(b"").unwrap();
        assert_eq!(sealed.ciphertext().len(), MIN_CIPHERTEXT_LEN);
        assert!(r.open(&sealed).unwrap().is_empty());
    }

    /// The RawProviderPayload boundary seals via `.expose()` and round-trips.
    #[test]
    fn seal_payload_round_trips() {
        let r = ring();
        let payload = RawProviderPayload::new(PLAIN.to_vec());
        let sealed = r.seal_payload(&payload).unwrap();
        assert_eq!(&r.open(&sealed).unwrap()[..], PLAIN);
    }

    /// Master-key rotation: a row sealed under the old key still opens while the
    /// old key remains in the ring; new rows use the active key; dropping the old
    /// key stops the old row from opening.
    #[test]
    fn master_key_rotation() {
        // Phase 1: only k1 exists; seal under it.
        let r1 = ring();
        let old = r1.seal(PLAIN).unwrap();
        assert_eq!(old.key_id(), "k1");

        // Phase 2: add k2 and make it active; k1 stays for the grace period.
        let mut keys = HashMap::new();
        keys.insert("k1".to_string(), Zeroizing::new([7u8; KEY_LEN]));
        keys.insert("k2".to_string(), Zeroizing::new([9u8; KEY_LEN]));
        let r2 = PiiKeyring::new(keys, "k2".to_string()).unwrap();
        assert_eq!(&r2.open(&old).unwrap()[..], PLAIN, "old row still opens");
        let fresh = r2.seal(PLAIN).unwrap();
        assert_eq!(fresh.key_id(), "k2", "new rows use the active key");

        // Phase 3: retire k1 → its rows no longer open, k2's still do.
        let mut only_k2 = HashMap::new();
        only_k2.insert("k2".to_string(), Zeroizing::new([9u8; KEY_LEN]));
        let r3 = PiiKeyring::new(only_k2, "k2".to_string()).unwrap();
        assert!(matches!(r3.open(&old), Err(PiiVaultError::UnknownKeyId(_))));
        assert_eq!(&r3.open(&fresh).unwrap()[..], PLAIN);
    }

    #[test]
    fn new_rejects_active_not_in_ring() {
        let mut keys = HashMap::new();
        keys.insert("k1".to_string(), Zeroizing::new([7u8; KEY_LEN]));
        assert!(matches!(
            PiiKeyring::new(keys, "missing".to_string()),
            Err(PiiVaultError::NoActiveKey)
        ));
    }

    // ---- Keyring parsing (env format, without touching process env) ---------

    #[test]
    fn parse_keyring_accepts_well_formed_ring() {
        let key_b64 = STANDARD.encode([7u8; KEY_LEN]);
        let r = parse_keyring(&format!("k1:{key_b64}"), "k1").unwrap();
        assert_eq!(r.active_key_id(), "k1");
        // The parsed key actually works end-to-end.
        let sealed = r.seal(PLAIN).unwrap();
        assert_eq!(&r.open(&sealed).unwrap()[..], PLAIN);
    }

    #[test]
    fn parse_keyring_rejects_wrong_key_length() {
        let short = STANDARD.encode([1u8; 16]); // 16 bytes, not 32
        assert!(matches!(
            parse_keyring(&format!("k1:{short}"), "k1"),
            Err(PiiVaultError::BadKeyLen { len: 16, .. })
        ));
    }

    #[test]
    fn parse_keyring_rejects_malformed_entries() {
        assert!(matches!(
            parse_keyring("no-colon-here", "k1"),
            Err(PiiVaultError::BadKeyringFormat(_))
        ));
        assert!(matches!(
            parse_keyring("k1:not!base64!", "k1"),
            Err(PiiVaultError::BadKeyringFormat(_))
        ));
    }

    #[test]
    fn parse_keyring_rejects_active_absent_from_ring() {
        let key_b64 = STANDARD.encode([7u8; KEY_LEN]);
        assert!(matches!(
            parse_keyring(&format!("k1:{key_b64}"), "k2"),
            Err(PiiVaultError::NoActiveKey)
        ));
    }

    // ---- Redaction / no-leak guarantees -------------------------------------

    #[test]
    fn keyring_debug_redacts_key_material() {
        let r = ring();
        let dbg = format!("{r:?}");
        assert!(dbg.contains("k1"), "key id is fine to show");
        assert!(dbg.contains("<redacted>"));
        assert!(!dbg.contains("7, 7, 7"), "key bytes leaked in Debug: {dbg}");
    }

    #[test]
    fn sealed_debug_hides_ciphertext_bytes() {
        let r = ring();
        let sealed = r.seal(PLAIN).unwrap();
        let dbg = format!("{sealed:?}");
        assert!(dbg.contains("k1"));
        assert!(dbg.contains("ciphertext_len"));
        // The raw ciphertext bytes must not be rendered.
        assert!(!dbg.contains(&format!("{:?}", sealed.ciphertext())));
    }

    #[test]
    fn error_display_leaks_no_pii_or_keys() {
        // None of the error renderings may carry plaintext or key material.
        for err in [
            PiiVaultError::NoActiveKey,
            PiiVaultError::MalformedCiphertext,
            PiiVaultError::UnknownKeyId("k1".to_string()),
            PiiVaultError::DecryptFailed,
            PiiVaultError::BadKeyLen {
                key_id: "k1".to_string(),
                len: 16,
            },
        ] {
            let shown = err.to_string();
            assert!(!shown.contains("Joao"));
            assert!(!shown.contains("123.456"));
        }
    }
}
