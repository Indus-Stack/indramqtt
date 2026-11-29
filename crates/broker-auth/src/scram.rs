//! RFC 5802 and RFC 7677 SCRAM-SHA-256 and SCRAM-SHA-512 primitives.
//!
//! Provides credential derivation, server-first challenge generation, and
//! constant-time client-proof verification with server-signature output.

use base64::Engine as _;
use ring::{digest, hmac, pbkdf2};
use std::num::NonZeroU32;

/// Default PBKDF2 iteration count (RFC 7677 section 3 minimum for SCRAM-SHA-256).
pub const DEFAULT_SCRAM_ITERATIONS: u32 = 4096;

/// Salt length in bytes for newly derived SCRAM credentials (128 bits).
pub const SCRAM_SALT_LEN: usize = 16;

/// Random server nonce byte length before base64 encoding (144 bits).
pub const SCRAM_SERVER_NONCE_LEN: usize = 18;

/// Supported SCRAM hash algorithms.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScramAlgorithm {
    Sha256,
    Sha512,
}

impl ScramAlgorithm {
    /// Parses an MQTT Authentication Method name into a SCRAM algorithm.
    pub fn from_method(method: &str) -> Option<Self> {
        if method.eq_ignore_ascii_case("SCRAM-SHA-256") {
            Some(Self::Sha256)
        } else if method.eq_ignore_ascii_case("SCRAM-SHA-512") {
            Some(Self::Sha512)
        } else {
            None
        }
    }

    /// Returns the canonical SASL mechanism name.
    pub fn method_name(self) -> &'static str {
        match self {
            Self::Sha256 => "SCRAM-SHA-256",
            Self::Sha512 => "SCRAM-SHA-512",
        }
    }

    fn pbkdf2_alg(self) -> pbkdf2::Algorithm {
        match self {
            Self::Sha256 => pbkdf2::PBKDF2_HMAC_SHA256,
            Self::Sha512 => pbkdf2::PBKDF2_HMAC_SHA512,
        }
    }

    fn hmac_alg(self) -> hmac::Algorithm {
        match self {
            Self::Sha256 => hmac::HMAC_SHA256,
            Self::Sha512 => hmac::HMAC_SHA512,
        }
    }

    fn digest_alg(self) -> &'static digest::Algorithm {
        match self {
            Self::Sha256 => &digest::SHA256,
            Self::Sha512 => &digest::SHA512,
        }
    }

    fn hash_len(self) -> usize {
        match self {
            Self::Sha256 => 32,
            Self::Sha512 => 64,
        }
    }
}

/// Stored SCRAM verifier for one algorithm.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScramCredential {
    pub salt: Vec<u8>,
    pub iterations: u32,
    pub stored_key: Vec<u8>,
    pub server_key: Vec<u8>,
}

/// Paired SCRAM-SHA-256 and SCRAM-SHA-512 credentials for one user.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScramCredentials {
    pub sha256: ScramCredential,
    pub sha512: ScramCredential,
}

impl ScramCredentials {
    /// Returns the credential matching `alg`.
    pub fn for_algorithm(&self, alg: ScramAlgorithm) -> &ScramCredential {
        match alg {
            ScramAlgorithm::Sha256 => &self.sha256,
            ScramAlgorithm::Sha512 => &self.sha512,
        }
    }
}

/// Server state held between `client-first-message` and `client-final-message`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScramServerState {
    pub algorithm: ScramAlgorithm,
    pub tenant: String,
    pub username: String,
    pub bare_first: String,
    pub server_first: String,
    pub combined_nonce: String,
}

/// Derives both SCRAM-SHA-256 and SCRAM-SHA-512 credentials from a password.
pub fn derive_credentials(password: &[u8]) -> Option<ScramCredentials> {
    let sha256 = derive_one(password, ScramAlgorithm::Sha256, DEFAULT_SCRAM_ITERATIONS)?;
    let sha512 = derive_one(password, ScramAlgorithm::Sha512, DEFAULT_SCRAM_ITERATIONS)?;
    Some(ScramCredentials { sha256, sha512 })
}

fn derive_one(password: &[u8], alg: ScramAlgorithm, iterations: u32) -> Option<ScramCredential> {
    let iter = NonZeroU32::new(iterations)?;
    let mut salt = vec![0u8; SCRAM_SALT_LEN];
    rand::Rng::fill_bytes(&mut rand::rng(), &mut salt);

    let mut salted = vec![0u8; alg.hash_len()];
    pbkdf2::derive(alg.pbkdf2_alg(), iter, &salt, password, &mut salted);

    let signing_key = hmac::Key::new(alg.hmac_alg(), &salted);
    let client_key = hmac::sign(&signing_key, b"Client Key");
    let stored_key = digest::digest(alg.digest_alg(), client_key.as_ref());
    let server_key = hmac::sign(&signing_key, b"Server Key");

    Some(ScramCredential {
        salt,
        iterations,
        stored_key: stored_key.as_ref().to_vec(),
        server_key: server_key.as_ref().to_vec(),
    })
}

/// Parsed fields of a `client-first-message`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientFirst {
    pub username: String,
    pub client_nonce: String,
    pub bare_first: String,
}

/// Parses an RFC 5802 `client-first-message`.
pub fn parse_client_first(raw: &[u8]) -> Option<ClientFirst> {
    let text = std::str::from_utf8(raw).ok()?;
    let bare = strip_gs2_header(text)?;
    let username_raw = attribute(bare, "n")?;
    let username = unescape_username(&username_raw)?;
    if username.is_empty() {
        return None;
    }
    let client_nonce = attribute(bare, "r")?;
    if client_nonce.is_empty() || client_nonce.contains(',') {
        return None;
    }
    Some(ClientFirst {
        username,
        client_nonce,
        bare_first: bare.to_string(),
    })
}

/// Builds a `server-first-message` and server state for `client_first`.
pub fn build_server_first(
    alg: ScramAlgorithm,
    tenant: &str,
    client_first: &ClientFirst,
    cred: &ScramCredential,
) -> (Vec<u8>, ScramServerState) {
    let mut nonce_bytes = [0u8; SCRAM_SERVER_NONCE_LEN];
    rand::Rng::fill_bytes(&mut rand::rng(), &mut nonce_bytes);
    let server_nonce = base64::engine::general_purpose::STANDARD_NO_PAD.encode(nonce_bytes);
    let combined_nonce = format!("{}{}", client_first.client_nonce, server_nonce);
    let salt_b64 = base64::engine::general_purpose::STANDARD.encode(&cred.salt);
    let server_first = format!("r={combined_nonce},s={salt_b64},i={}", cred.iterations);
    let state = ScramServerState {
        algorithm: alg,
        tenant: tenant.to_string(),
        username: client_first.username.clone(),
        bare_first: client_first.bare_first.clone(),
        server_first: server_first.clone(),
        combined_nonce,
    };
    (server_first.into_bytes(), state)
}

/// Verifies a `client-final-message` against `cred` and returns the
/// `server-final-message` (`v=<base64>`) on success.
pub fn verify_client_final(
    state: &ScramServerState,
    cred: &ScramCredential,
    raw_client_final: &[u8],
) -> Option<Vec<u8>> {
    let client_final = std::str::from_utf8(raw_client_final).ok()?;
    let nonce = attribute(client_final, "r")?;
    if nonce != state.combined_nonce {
        return None;
    }
    let (without_proof, proof_b64) = client_final.rsplit_once(",p=")?;
    if proof_b64.contains(',') {
        return None;
    }
    let proof = base64::engine::general_purpose::STANDARD
        .decode(proof_b64)
        .ok()?;
    let alg = state.algorithm;
    if proof.len() != alg.hash_len() || cred.stored_key.len() != alg.hash_len() {
        return None;
    }
    let auth_message = format!(
        "{},{},{}",
        state.bare_first, state.server_first, without_proof
    );
    let stored_hmac_key = hmac::Key::new(alg.hmac_alg(), &cred.stored_key);
    let client_sig = hmac::sign(&stored_hmac_key, auth_message.as_bytes());
    let mut client_key = vec![0u8; alg.hash_len()];
    for (idx, (p, s)) in proof.iter().zip(client_sig.as_ref().iter()).enumerate() {
        client_key[idx] = p ^ s;
    }
    let candidate_stored = digest::digest(alg.digest_alg(), &client_key);
    if !crate::constant_time_eq_bytes(candidate_stored.as_ref(), &cred.stored_key) {
        return None;
    }
    let server_hmac_key = hmac::Key::new(alg.hmac_alg(), &cred.server_key);
    let server_sig = hmac::sign(&server_hmac_key, auth_message.as_bytes());
    let server_final = format!(
        "v={}",
        base64::engine::general_purpose::STANDARD.encode(server_sig.as_ref())
    );
    Some(server_final.into_bytes())
}

fn strip_gs2_header(text: &str) -> Option<&str> {
    if let Some(rest) = text.strip_prefix("n,,") {
        return Some(rest);
    }
    if let Some(rest) = text.strip_prefix("y,,") {
        return Some(rest);
    }
    if text.starts_with("p=") {
        let (_, rest) = text.split_once(",,")?;
        return Some(rest);
    }
    // Accept bare client-first-message when GS2 header is omitted.
    if text.contains("n=") && text.contains("r=") {
        return Some(text);
    }
    None
}

fn attribute(message: &str, key: &str) -> Option<String> {
    let prefix = format!("{key}=");
    message
        .split(',')
        .find_map(|part| part.strip_prefix(&prefix).map(ToString::to_string))
}

fn unescape_username(raw: &str) -> Option<String> {
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars();
    while let Some(ch) = chars.next() {
        if ch == '=' {
            let a = chars.next()?;
            let b = chars.next()?;
            match (a, b) {
                ('2', 'C') => out.push(','),
                ('3', 'D') => out.push('='),
                _ => return None,
            }
        } else {
            out.push(ch);
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn client_final_for(
        alg: ScramAlgorithm,
        client_first_bare: &str,
        server_first: &str,
        password: &[u8],
    ) -> (Vec<u8>, Vec<u8>) {
        let r = attribute(server_first, "r").unwrap();
        let s_b64 = attribute(server_first, "s").unwrap();
        let i: u32 = attribute(server_first, "i").unwrap().parse().unwrap();
        let salt = base64::engine::general_purpose::STANDARD
            .decode(&s_b64)
            .unwrap();
        let mut salted = vec![0u8; alg.hash_len()];
        pbkdf2::derive(
            alg.pbkdf2_alg(),
            NonZeroU32::new(i).unwrap(),
            &salt,
            password,
            &mut salted,
        );
        let key = hmac::Key::new(alg.hmac_alg(), &salted);
        let client_key = hmac::sign(&key, b"Client Key");
        let stored_key = digest::digest(alg.digest_alg(), client_key.as_ref());
        let server_key = hmac::sign(&key, b"Server Key");

        let without_proof = format!("c=biws,r={r}");
        let auth_message = format!("{client_first_bare},{server_first},{without_proof}");
        let stored_hmac = hmac::Key::new(alg.hmac_alg(), stored_key.as_ref());
        let client_sig = hmac::sign(&stored_hmac, auth_message.as_bytes());
        let proof: Vec<u8> = client_key
            .as_ref()
            .iter()
            .zip(client_sig.as_ref().iter())
            .map(|(a, b)| a ^ b)
            .collect();
        let server_hmac = hmac::Key::new(alg.hmac_alg(), server_key.as_ref());
        let expected_server_sig = hmac::sign(&server_hmac, auth_message.as_bytes());
        let msg = format!(
            "{without_proof},p={}",
            base64::engine::general_purpose::STANDARD.encode(proof)
        );
        (msg.into_bytes(), expected_server_sig.as_ref().to_vec())
    }

    #[test]
    fn scram_sha256_and_sha512_round_trip() {
        let creds = derive_credentials(b"secretpass").unwrap();
        for alg in [ScramAlgorithm::Sha256, ScramAlgorithm::Sha512] {
            let cf = parse_client_first(b"n,,n=user1,r=clientnonce1").unwrap();
            let cred = creds.for_algorithm(alg);
            let (sf_bytes, state) = build_server_first(alg, "default", &cf, cred);
            let sf = std::str::from_utf8(&sf_bytes).unwrap();
            let (client_final, expected_sig) =
                client_final_for(alg, &cf.bare_first, sf, b"secretpass");
            let server_final = verify_client_final(&state, cred, &client_final).unwrap();
            let expected = format!(
                "v={}",
                base64::engine::general_purpose::STANDARD.encode(expected_sig)
            );
            assert_eq!(server_final, expected.as_bytes());

            let (bad_final, _) = client_final_for(alg, &cf.bare_first, sf, b"wrongpass");
            assert!(verify_client_final(&state, cred, &bad_final).is_none());
        }
    }
}
