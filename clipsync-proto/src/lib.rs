use serde::{Deserialize, Serialize};

pub const PROTOCOL_VERSION: u16 = 1;
pub const MAX_CONTENT_BYTES: usize = 16 * 1024 * 1024 - 1024;
pub type DeviceId = [u8; 32];

#[derive(Debug, thiserror::Error)]
#[error("clipboard content exceeds maximum of {MAX_CONTENT_BYTES} bytes")]
pub struct ContentTooLarge;

pub fn validate_content_len(len: usize) -> Result<(), ContentTooLarge> {
    if len <= MAX_CONTENT_BYTES {
        Ok(())
    } else {
        Err(ContentTooLarge)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Message {
    Announce {
        seq: u64,
        timestamp_ms: u64,
        content_hash: [u8; 32],
        size: u64,
    },
    Fetch {
        seq: u64,
    },
    FetchReply {
        seq: u64,
        content: Option<Vec<u8>>,
    },
    Ping,
    Pong,
    Removal {
        device_id: DeviceId,
    },
}

#[derive(Debug, thiserror::Error)]
#[error("protocol decode error: {0}")]
pub struct ProtoError(#[from] postcard::Error);

pub fn encode(m: &Message) -> Vec<u8> {
    postcard::to_allocvec(m).expect("serialization of Message cannot fail")
}

pub fn decode(b: &[u8]) -> Result<Message, ProtoError> {
    Ok(postcard::from_bytes(b)?)
}

#[allow(dead_code)]
const GOLDEN_ANNOUNCE_HEX: &str =
    "000102aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa03";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_all_variants() {
        let msgs = vec![
            Message::Announce {
                seq: 7,
                timestamp_ms: 1720000000000,
                content_hash: [9; 32],
                size: 42,
            },
            Message::Fetch { seq: 7 },
            Message::FetchReply {
                seq: 7,
                content: Some(b"hello".to_vec()),
            },
            Message::FetchReply {
                seq: 7,
                content: None,
            },
            Message::Ping,
            Message::Pong,
            Message::Removal { device_id: [3; 32] },
        ];
        for m in msgs {
            assert_eq!(decode(&encode(&m)).unwrap(), m);
        }
    }

    #[test]
    fn golden_announce_encoding_is_stable() {
        let m = Message::Announce {
            seq: 1,
            timestamp_ms: 2,
            content_hash: [0xAA; 32],
            size: 3,
        };
        // Pinned after first run (see Step 4). Guards wire compatibility forever after.
        assert_eq!(hex::encode(encode(&m)), GOLDEN_ANNOUNCE_HEX);
    }

    #[test]
    fn maximum_content_fits_inside_bounded_transport_envelope() {
        const FRAME_LIMIT: usize = 16 * 1024 * 1024;
        let at_limit = Message::FetchReply {
            seq: u64::MAX,
            content: Some(vec![0; MAX_CONTENT_BYTES]),
        };
        let over_limit = Message::FetchReply {
            seq: u64::MAX,
            content: Some(vec![0; MAX_CONTENT_BYTES + 1]),
        };

        assert!(encode(&at_limit).len() <= FRAME_LIMIT);
        assert!(encode(&over_limit).len() <= FRAME_LIMIT);
        assert!(validate_content_len(MAX_CONTENT_BYTES).is_ok());
        assert!(validate_content_len(MAX_CONTENT_BYTES + 1).is_err());
    }
}
