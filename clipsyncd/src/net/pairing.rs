//! SPAKE2-based pairing handshake.
//!
//! Two devices that both know a short, human-typed pairing code establish a
//! shared secret via symmetric SPAKE2, then each side encrypts and sends its
//! [`PairPayload`] under that secret. Neither side ever transmits its input
//! to the key exchange, or any other pairing material, without it: a peer
//! that does not know the code cannot derive the key, so payload decryption
//! fails and pairing aborts before either device's identity or roster is
//! exposed.
//!
//! This module implements exactly one attempt of the protocol. Retry limits
//! and time windows are a daemon-level concern (see the pairing session in
//! Task 10) and are out of scope here.

use crate::net::frame::{read_frame, write_frame};
use crate::roster::PeerRecord;
use chacha20poly1305::aead::Aead;
use chacha20poly1305::{ChaCha20Poly1305, KeyInit};
use rand::Rng;
use serde::{Deserialize, Serialize};
use spake2::{Ed25519Group, Identity, Password, Spake2};
use tokio::io::{AsyncRead, AsyncWrite};

/// Identity string binding the SPAKE2 transcript to this protocol so a
/// transcript from some other SPAKE2 use can never be replayed here.
const PAIRING_IDENTITY: &[u8] = b"clipsync-pair-v1";

/// Alphabet for human-typed pairing codes: uppercase letters and digits with
/// visually ambiguous characters (0/O, 1/I/L) removed.
const CODE_ALPHABET: &[u8] = b"ABCDEFGHJKMNPQRSTUVWXYZ23456789";

/// Number of characters in a generated pairing code.
const CODE_LEN: usize = 6;
const PAIR_HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// What each side of a pairing exchange sends the other, encrypted under the
/// SPAKE2-derived key.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PairPayload {
    pub name: String,
    pub public_key: [u8; 32],
    pub roster: Vec<PeerRecord>,
}

/// Errors that can occur during a pairing attempt.
#[derive(Debug, thiserror::Error)]
pub enum PairError {
    /// AEAD decryption of the peer's payload failed. Since the AEAD key is
    /// derived from the pairing code via SPAKE2, this is indistinguishable
    /// from (and, in practice, caused by) the two sides having typed
    /// different codes.
    #[error("wrong pairing code")]
    WrongCode,
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("protocol error: {0}")]
    Protocol(String),
    #[error("pairing handshake timed out")]
    Timeout,
}

/// Generate a 6-character pairing code drawn uniformly from
/// [`CODE_ALPHABET`] using a CSPRNG.
///
/// Uses `rand::thread_rng()`, which on all platforms this project targets is
/// seeded from the OS CSPRNG and reseeds periodically; it is safe for
/// generating secrets and avoids the per-call syscall overhead of
/// constructing a fresh `OsRng`.
pub fn generate_code() -> String {
    let mut rng = rand::thread_rng();
    (0..CODE_LEN)
        .map(|_| {
            let idx = rng.gen_range(0..CODE_ALPHABET.len());
            CODE_ALPHABET[idx] as char
        })
        .collect()
}

/// Nonce used by the pairing host's single encrypted message.
fn host_nonce() -> [u8; 12] {
    let mut n = [0u8; 12];
    n[11] = 1;
    n
}

/// Nonce used by the pairing joiner's single encrypted message.
fn joiner_nonce() -> [u8; 12] {
    let mut n = [0u8; 12];
    n[11] = 2;
    n
}

/// Encrypt `payload` under `key` (exactly 32 bytes, from SPAKE2's `finish()`)
/// with the given nonce and frame it onto `stream`.
async fn send_encrypted<S: AsyncWrite + Unpin>(
    stream: &mut S,
    key: &[u8],
    nonce: &[u8; 12],
    payload: &PairPayload,
) -> Result<(), PairError> {
    let cipher = ChaCha20Poly1305::new_from_slice(key)
        .map_err(|e| PairError::Protocol(format!("bad key length: {e}")))?;
    let plaintext = postcard::to_allocvec(payload)
        .map_err(|e| PairError::Protocol(format!("payload encode failed: {e}")))?;
    let ciphertext = cipher
        .encrypt(nonce.into(), plaintext.as_slice())
        .map_err(|_| PairError::Protocol("encryption failed".into()))?;
    write_frame(stream, &ciphertext).await?;
    Ok(())
}

/// Read a frame from `stream` and AEAD-decrypt it under `key` with the given
/// nonce. Any decryption failure is reported as [`PairError::WrongCode`],
/// since the key was derived from the pairing code.
async fn recv_encrypted<S: AsyncRead + Unpin>(
    stream: &mut S,
    key: &[u8],
    nonce: &[u8; 12],
) -> Result<PairPayload, PairError> {
    let ciphertext = read_frame(stream).await?;
    let cipher = ChaCha20Poly1305::new_from_slice(key)
        .map_err(|e| PairError::Protocol(format!("bad key length: {e}")))?;
    let plaintext = cipher
        .decrypt(nonce.into(), ciphertext.as_slice())
        .map_err(|_| PairError::WrongCode)?;
    postcard::from_bytes(&plaintext)
        .map_err(|e| PairError::Protocol(format!("payload decode failed: {e}")))
}

/// N — the new device that displayed the code — is the pairing HOST.
pub async fn pair_host<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    code: &str,
    my: PairPayload,
) -> Result<PairPayload, PairError> {
    pair_host_with_timeout(stream, code, my, PAIR_HANDSHAKE_TIMEOUT).await
}

pub async fn pair_host_with_timeout<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    code: &str,
    my: PairPayload,
    timeout: std::time::Duration,
) -> Result<PairPayload, PairError> {
    tokio::time::timeout(timeout, pair_host_exchange(stream, code, my))
        .await
        .map_err(|_| PairError::Timeout)?
}

async fn pair_host_exchange<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    code: &str,
    my: PairPayload,
) -> Result<PairPayload, PairError> {
    let (state, outbound) = Spake2::<Ed25519Group>::start_symmetric(
        &Password::new(code.as_bytes()),
        &Identity::new(PAIRING_IDENTITY),
    );

    write_frame(&mut stream, &outbound).await?;
    let inbound = read_frame(&mut stream).await?;

    let key = state
        .finish(&inbound)
        .map_err(|e| PairError::Protocol(format!("spake2 finish failed: {e}")))?;

    send_encrypted(&mut stream, &key, &host_nonce(), &my).await?;
    recv_encrypted(&mut stream, &key, &joiner_nonce()).await
}

/// E — the existing device where the user typed the code — is the JOINER.
pub async fn pair_join<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    code: &str,
    my: PairPayload,
) -> Result<PairPayload, PairError> {
    pair_join_with_timeout(stream, code, my, PAIR_HANDSHAKE_TIMEOUT).await
}

pub async fn pair_join_with_timeout<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    code: &str,
    my: PairPayload,
    timeout: std::time::Duration,
) -> Result<PairPayload, PairError> {
    tokio::time::timeout(timeout, pair_join_exchange(stream, code, my))
        .await
        .map_err(|_| PairError::Timeout)?
}

async fn pair_join_exchange<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    code: &str,
    my: PairPayload,
) -> Result<PairPayload, PairError> {
    let (state, outbound) = Spake2::<Ed25519Group>::start_symmetric(
        &Password::new(code.as_bytes()),
        &Identity::new(PAIRING_IDENTITY),
    );

    write_frame(&mut stream, &outbound).await?;
    let inbound = read_frame(&mut stream).await?;

    let key = state
        .finish(&inbound)
        .map_err(|e| PairError::Protocol(format!("spake2 finish failed: {e}")))?;

    let peer = recv_encrypted(&mut stream, &key, &host_nonce()).await?;
    send_encrypted(&mut stream, &key, &joiner_nonce(), &my).await?;
    Ok(peer)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::roster::PeerRecord;

    #[tokio::test]
    async fn matching_codes_exchange_payloads() {
        let (sn, se) = tokio::io::duplex(8192);
        let n = PairPayload {
            name: "new".into(),
            public_key: [1; 32],
            roster: vec![],
        };
        let e = PairPayload {
            name: "old".into(),
            public_key: [2; 32],
            roster: vec![PeerRecord {
                device_id: [9; 32],
                name: "third".into(),
                public_key: [9; 32],
            }],
        };
        let (got_e, got_n) = tokio::try_join!(
            pair_host(sn, "ABC234", n.clone()),
            pair_join(se, "ABC234", e.clone()),
        )
        .unwrap();
        assert_eq!(got_e, e); // host learns joiner's payload incl. roster
        assert_eq!(got_n, n);
    }

    #[tokio::test]
    async fn wrong_code_fails_without_leaking_payload() {
        let (sn, se) = tokio::io::duplex(8192);
        let n = PairPayload {
            name: "new".into(),
            public_key: [1; 32],
            roster: vec![],
        };
        let e = PairPayload {
            name: "old".into(),
            public_key: [2; 32],
            roster: vec![],
        };
        let (rn, re) = tokio::join!(pair_host(sn, "ABC234", n), pair_join(se, "XYZ789", e),);
        assert!(matches!(rn, Err(PairError::WrongCode)) || matches!(re, Err(PairError::WrongCode)));
    }

    #[test]
    fn code_alphabet_is_unambiguous() {
        for _ in 0..100 {
            let c = generate_code();
            assert_eq!(c.len(), 6);
            assert!(c
                .chars()
                .all(|ch| "ABCDEFGHJKMNPQRSTUVWXYZ23456789".contains(ch)));
        }
    }

    #[tokio::test]
    async fn stalled_pairing_handshake_is_bounded() {
        let (_client, server) = tokio::io::duplex(64);
        let payload = PairPayload {
            name: "host".into(),
            public_key: [1; 32],
            roster: vec![],
        };

        let error = pair_host_with_timeout(
            server,
            "ABC234",
            payload,
            std::time::Duration::from_millis(10),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("timed out"));
    }
}
