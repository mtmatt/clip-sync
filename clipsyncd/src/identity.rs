use anyhow::Result;
use clipsync_proto::DeviceId;
use rand::RngCore;
use std::path::Path;
use x25519_dalek::StaticSecret;

#[derive(Clone)]
pub struct Identity {
    secret: StaticSecret,
}

impl Identity {
    pub fn generate() -> Self {
        let mut secret_bytes = [0u8; 32];
        rand::thread_rng().fill_bytes(&mut secret_bytes);
        let secret = StaticSecret::from(secret_bytes);
        Identity { secret }
    }

    pub fn load_or_generate(path: &Path) -> Result<Self> {
        if path.exists() {
            let secret_bytes = std::fs::read(path)?;
            let bytes: [u8; 32] = secret_bytes.as_slice().try_into().map_err(|_| {
                anyhow::anyhow!(
                    "identity key file is corrupt: expected 32 bytes, found {}",
                    secret_bytes.len()
                )
            })?;
            Ok(Identity {
                secret: StaticSecret::from(bytes),
            })
        } else {
            let identity = Identity::generate();
            let secret_bytes = identity.secret_bytes();
            std::fs::create_dir_all(path.parent().unwrap_or_else(|| Path::new(".")))?;

            // Create the file with restrictive permissions atomically so the
            // secret is never observable with a broader mode.
            let mut options = std::fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let mut file = options.open(path)?;
            use std::io::Write;
            file.write_all(&secret_bytes)?;

            Ok(identity)
        }
    }

    pub fn public(&self) -> [u8; 32] {
        let public_key = x25519_dalek::PublicKey::from(&self.secret);
        public_key.as_bytes().to_owned()
    }

    pub fn device_id(&self) -> DeviceId {
        let public_bytes = self.public();
        let hash = blake3::hash(&public_bytes);
        hash.as_bytes().to_owned()
    }

    pub fn fingerprint(&self) -> String {
        let device_id = self.device_id();
        let first_8_bytes = &device_id[..8];
        let hex_string = hex::encode(first_8_bytes);
        format!(
            "{}-{}-{}-{}",
            &hex_string[0..4],
            &hex_string[4..8],
            &hex_string[8..12],
            &hex_string[12..16]
        )
    }

    pub fn secret_bytes(&self) -> [u8; 32] {
        self.secret.to_bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn load_or_generate_is_stable() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("identity.key");
        let a = Identity::load_or_generate(&path).unwrap();
        let b = Identity::load_or_generate(&path).unwrap();
        assert_eq!(a.public(), b.public());
        assert_eq!(
            a.device_id(),
            blake3::hash(&a.public()).as_bytes().to_owned()
        );
    }

    #[test]
    fn fingerprint_format() {
        let id = Identity::generate();
        let fp = id.fingerprint();
        assert_eq!(fp.len(), 19); // 16 hex chars + 3 dashes
        assert_eq!(fp.matches('-').count(), 3);
    }

    #[cfg(unix)]
    #[test]
    fn key_file_created_with_mode_0600() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("identity.key");
        Identity::load_or_generate(&path).unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    #[test]
    fn truncated_key_file_returns_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("identity.key");
        std::fs::write(&path, [0u8; 7]).unwrap();
        assert!(Identity::load_or_generate(&path).is_err());
    }
}
