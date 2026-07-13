use crate::identity::Identity;
use crate::net::frame::{read_frame, write_frame, MAX_FRAME};
use anyhow::{anyhow, Context, Result};
use clipsync_proto::{decode, encode, DeviceId, Message};
use std::collections::HashSet;
use tokio::io::{AsyncRead, AsyncWrite};

/// The Noise protocol pattern used for the secure channel.
///
/// IK: the initiator already knows (pins) the responder's static public key;
/// the responder learns the initiator's static key from the first handshake
/// message and must independently verify it (against the roster) before
/// trusting the channel.
pub const NOISE_PARAMS: &str = "Noise_IK_25519_ChaChaPoly_BLAKE2s";

/// Maximum size of a single Noise transport message (spec-mandated ceiling).
const NOISE_MAX_MESSAGE: usize = 65535;

/// Application payload chunk size. Kept comfortably under
/// `NOISE_MAX_MESSAGE` to leave room for the 1-byte more-follows flag and the
/// Noise authentication tag.
const CHUNK_SIZE: usize = 60_000;

/// A secure, authenticated, encrypted channel established over `S` via a
/// completed Noise IK handshake.
pub struct SecureChannel<S> {
    transport: snow::TransportState,
    stream: S,
}

impl<S: AsyncRead + AsyncWrite + Unpin> SecureChannel<S> {
    /// Encode, chunk, encrypt, and frame a single [`Message`].
    pub async fn send(&mut self, m: &Message) -> Result<()> {
        self.send_encoded(&encode(m)).await
    }

    /// Frames and sends an already-encoded message. Callers that need the
    /// payload length up front (for byte accounting or a size-scaled write
    /// timeout) encode once and pass the bytes here, avoiding a second
    /// serialization of what can be a multi-megabyte clipboard payload.
    pub async fn send_encoded(&mut self, payload: &[u8]) -> Result<()> {
        let chunks: Vec<&[u8]> = if payload.is_empty() {
            vec![payload]
        } else {
            payload.chunks(CHUNK_SIZE).collect()
        };
        let last = chunks.len() - 1;

        for (i, chunk) in chunks.into_iter().enumerate() {
            let more_follows: u8 = if i == last { 0 } else { 1 };
            let mut plaintext = Vec::with_capacity(chunk.len() + 1);
            plaintext.push(more_follows);
            plaintext.extend_from_slice(chunk);

            let mut ciphertext = vec![0u8; plaintext.len() + 16];
            let len = self
                .transport
                .write_message(&plaintext, &mut ciphertext)
                .map_err(|e| anyhow!("noise encryption failed: {e:?}"))?;
            write_frame(&mut self.stream, &ciphertext[..len]).await?;
        }
        Ok(())
    }

    /// Read and reassemble frames into a single decoded [`Message`].
    pub async fn recv(&mut self) -> Result<Message> {
        let mut assembled = Vec::new();
        loop {
            let ciphertext = read_frame(&mut self.stream).await?;
            let mut plaintext = vec![0u8; NOISE_MAX_MESSAGE];
            let len = self
                .transport
                .read_message(&ciphertext, &mut plaintext)
                .map_err(|e| anyhow!("noise decryption failed: {e:?}"))?;
            if len == 0 {
                return Err(anyhow!("empty noise transport message"));
            }
            let more_follows = plaintext[0];
            // Cap total reassembled size (same limit as the frame layer) so
            // a peer streaming endless more-follows chunks cannot exhaust
            // receiver memory. Check before appending; drop the partial
            // buffer on violation.
            if assembled.len() + (len - 1) > MAX_FRAME as usize {
                return Err(anyhow!(
                    "reassembled message exceeds maximum size ({MAX_FRAME} bytes)"
                ));
            }
            assembled.extend_from_slice(&plaintext[1..len]);
            if more_follows == 0 {
                break;
            }
        }
        Ok(decode(&assembled)?)
    }
}

/// Initiator side: we already know who we're dialing, so we pin their static
/// public key up front.
pub async fn connect<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    id: &Identity,
    remote_public: [u8; 32],
) -> Result<SecureChannel<S>> {
    let secret = id.secret_bytes();
    let mut hs = snow::Builder::new(NOISE_PARAMS.parse()?)
        .local_private_key(&secret)
        .map_err(|e| anyhow!("noise builder: local_private_key: {e:?}"))?
        .remote_public_key(&remote_public)
        .map_err(|e| anyhow!("noise builder: remote_public_key: {e:?}"))?
        .build_initiator()
        .map_err(|e| anyhow!("noise builder: build_initiator: {e:?}"))?;

    // -> e, es, s, ss
    let mut msg1 = vec![0u8; 1024];
    let len = hs
        .write_message(&[], &mut msg1)
        .map_err(|e| anyhow!("noise handshake write msg1: {e:?}"))?;
    write_frame(&mut stream, &msg1[..len])
        .await
        .context("writing noise handshake message 1")?;

    // <- e, ee, se
    let msg2 = read_frame(&mut stream)
        .await
        .context("reading noise handshake message 2")?;
    let mut payload = vec![0u8; 1024];
    hs.read_message(&msg2, &mut payload)
        .map_err(|e| anyhow!("noise handshake read msg2: {e:?}"))?;

    let transport = hs
        .into_transport_mode()
        .map_err(|e| anyhow!("noise into_transport_mode: {e:?}"))?;

    Ok(SecureChannel { transport, stream })
}

/// Responder side: we don't yet know who's dialing us. We learn the
/// initiator's static key from handshake message 1 and must verify it
/// against the roster before completing the handshake.
pub async fn accept<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    id: &Identity,
    trusted_devices: &HashSet<DeviceId>,
) -> Result<(SecureChannel<S>, DeviceId)> {
    let secret = id.secret_bytes();
    let mut hs = snow::Builder::new(NOISE_PARAMS.parse()?)
        .local_private_key(&secret)
        .map_err(|e| anyhow!("noise builder: local_private_key: {e:?}"))?
        .build_responder()
        .map_err(|e| anyhow!("noise builder: build_responder: {e:?}"))?;

    // -> e, es, s, ss
    let msg1 = read_frame(&mut stream)
        .await
        .context("reading noise handshake message 1")?;
    let mut payload = vec![0u8; 1024];
    hs.read_message(&msg1, &mut payload)
        .map_err(|e| anyhow!("noise handshake read msg1: {e:?}"))?;

    let remote_static = hs
        .get_remote_static()
        .ok_or_else(|| anyhow!("initiator did not present a static key"))?;
    let device_id: DeviceId = blake3::hash(remote_static).as_bytes().to_owned();

    if !trusted_devices.contains(&device_id) {
        return Err(anyhow!(
            "unknown initiator: device id not present in roster"
        ));
    }

    // <- e, ee, se
    let mut msg2 = vec![0u8; 1024];
    let len = hs
        .write_message(&[], &mut msg2)
        .map_err(|e| anyhow!("noise handshake write msg2: {e:?}"))?;
    write_frame(&mut stream, &msg2[..len])
        .await
        .context("writing noise handshake message 2")?;

    let transport = hs
        .into_transport_mode()
        .map_err(|e| anyhow!("noise into_transport_mode: {e:?}"))?;

    Ok((SecureChannel { transport, stream }, device_id))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::roster::{PeerRecord, Roster};

    fn roster_with(id: &Identity) -> Roster {
        // `keep()` intentionally leaks the tempdir instead of cleaning it up
        // on drop: the returned `Roster` only needs the backing file to
        // exist for construction, but must outlive this helper.
        let dir = tempfile::tempdir().unwrap().keep();
        let path = dir.join("known_peers.json");
        let mut roster = Roster::load_or_empty(path).unwrap();
        roster
            .add(PeerRecord {
                device_id: id.device_id(),
                name: "test-peer".into(),
                public_key: id.public(),
            })
            .unwrap();
        roster
    }

    #[tokio::test]
    async fn paired_devices_establish_channel_and_exchange_messages() {
        let a = Identity::generate();
        let b = Identity::generate();
        let roster_b = roster_with(&a).trusted_device_ids();
        let (sa, sb) = tokio::io::duplex(4096);
        let (ca, (mut cb, who)) =
            tokio::try_join!(connect(sa, &a, b.public()), accept(sb, &b, &roster_b)).unwrap();
        assert_eq!(who, a.device_id());
        let mut ca = ca;
        ca.send(&Message::Ping).await.unwrap();
        assert_eq!(cb.recv().await.unwrap(), Message::Ping);
    }

    #[tokio::test]
    async fn unknown_initiator_is_rejected() {
        let stranger = Identity::generate();
        let b = Identity::generate();
        let empty = HashSet::new();
        let (sa, sb) = tokio::io::duplex(4096);
        let (res_a, res_b) =
            tokio::join!(connect(sa, &stranger, b.public()), accept(sb, &b, &empty));
        assert!(res_b.is_err());
        let _ = res_a; // initiator may error or hang up; only responder behavior is contractual
    }

    #[tokio::test]
    async fn oversized_reassembled_message_is_rejected() {
        let a = Identity::generate();
        let b = Identity::generate();
        let roster_b = roster_with(&a).trusted_device_ids();
        let (sa, sb) = tokio::io::duplex(1 << 16);
        let (mut ca, (mut cb, _who)) =
            tokio::try_join!(connect(sa, &a, b.public()), accept(sb, &b, &roster_b)).unwrap();

        // A message whose encoding exceeds the 16 MiB reassembly cap. On
        // the wire this is hundreds of frames, each under the frame limit
        // and carrying more_follows = 1 until the last one — exactly the
        // shape a malicious peer would stream to exhaust receiver memory.
        // The receiver must refuse to reassemble past the cap rather than
        // buffer without bound.
        let msg = Message::FetchReply {
            seq: 1,
            content: Some(vec![0u8; 17 * 1024 * 1024]),
        };
        let sender = tokio::spawn(async move {
            // A send error is expected when the receiver bails early and
            // the pipe closes under us.
            let _ = ca.send(&msg).await;
        });

        let res = cb.recv().await;
        assert!(res.is_err(), "recv must reject an oversized message");
        drop(cb); // close the pipe so a mid-message sender unblocks
        sender.await.unwrap();
    }

    #[tokio::test]
    async fn large_fetch_reply_round_trips_via_chunking() {
        let a = Identity::generate();
        let b = Identity::generate();
        let roster_b = roster_with(&a).trusted_device_ids();
        let (sa, sb) = tokio::io::duplex(1 << 20);
        let (ca, (mut cb, _who)) =
            tokio::try_join!(connect(sa, &a, b.public()), accept(sb, &b, &roster_b)).unwrap();
        let mut ca = ca;

        let content = vec![0xABu8; 200 * 1024]; // 200 KiB, well over one Noise payload
        let msg = Message::FetchReply {
            seq: 42,
            content: Some(content.clone()),
        };
        ca.send(&msg).await.unwrap();
        let received = cb.recv().await.unwrap();
        assert_eq!(received, msg);
    }

    #[tokio::test]
    async fn maximum_clipboard_payload_round_trips_end_to_end() {
        let a = Identity::generate();
        let b = Identity::generate();
        let trusted = roster_with(&a).trusted_device_ids();
        let (sa, sb) = tokio::io::duplex(1 << 20);
        let (mut sender, (mut receiver, _)) =
            tokio::try_join!(connect(sa, &a, b.public()), accept(sb, &b, &trusted)).unwrap();
        let message = Message::FetchReply {
            seq: 9,
            content: Some(vec![0x5a; clipsync_proto::MAX_CONTENT_BYTES]),
        };
        let expected = message.clone();

        let send = tokio::spawn(async move { sender.send(&message).await });
        assert_eq!(receiver.recv().await.unwrap(), expected);
        send.await.unwrap().unwrap();
    }
}
