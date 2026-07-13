use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub(crate) const MAX_FRAME: u32 = 16 * 1024 * 1024;

pub async fn write_frame<W: AsyncWrite + Unpin>(w: &mut W, payload: &[u8]) -> std::io::Result<()> {
    if payload.len() > MAX_FRAME as usize {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "frame size exceeds maximum",
        ));
    }
    let len = payload.len() as u32;
    let len_bytes = len.to_be_bytes();
    w.write_all(&len_bytes).await?;
    w.write_all(payload).await?;
    Ok(())
}

pub async fn read_frame<R: AsyncRead + Unpin>(r: &mut R) -> std::io::Result<Vec<u8>> {
    let mut len_bytes = [0u8; 4];
    r.read_exact(&mut len_bytes).await?;
    let len = u32::from_be_bytes(len_bytes);

    if len > MAX_FRAME {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "frame size exceeds maximum",
        ));
    }

    let mut payload = vec![0u8; len as usize];
    r.read_exact(&mut payload).await?;
    Ok(payload)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn frame_round_trip() {
        let (mut a, mut b) = tokio::io::duplex(1024);
        write_frame(&mut a, b"payload").await.unwrap();
        assert_eq!(read_frame(&mut b).await.unwrap(), b"payload");
    }

    #[tokio::test]
    async fn oversized_frame_rejected() {
        let (mut a, mut b) = tokio::io::duplex(64);
        // hand-write a 17 MiB length prefix
        tokio::io::AsyncWriteExt::write_all(&mut a, &(17u32 * 1024 * 1024).to_be_bytes())
            .await
            .unwrap();
        let err = read_frame(&mut b).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn oversized_payload_rejected_on_write() {
        let (mut a, _b) = tokio::io::duplex(32 * 1024 * 1024);
        let payload = vec![0u8; MAX_FRAME as usize + 1];
        let err = write_frame(&mut a, &payload).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn zero_length_frame_round_trip() {
        let (mut a, mut b) = tokio::io::duplex(64);
        write_frame(&mut a, b"").await.unwrap();
        assert_eq!(read_frame(&mut b).await.unwrap(), b"");
    }

    #[tokio::test]
    async fn max_size_frame_round_trip() {
        let (mut a, mut b) = tokio::io::duplex(33 * 1024 * 1024);
        let payload = vec![0xABu8; MAX_FRAME as usize];
        write_frame(&mut a, &payload).await.unwrap();
        assert_eq!(read_frame(&mut b).await.unwrap(), payload);
    }
}
