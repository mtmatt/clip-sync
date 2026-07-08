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
            let mut bytes = [0u8; 32];
            bytes.copy_from_slice(&secret_bytes);
            Ok(Identity {
                secret: StaticSecret::from(bytes),
            })
        } else {
            let identity = Identity::generate();
            let secret_bytes = identity.secret_bytes();
            std::fs::create_dir_all(path.parent().unwrap())?;
            std::fs::write(path, secret_bytes)?;

            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let perms = std::fs::Permissions::from_mode(0o600);
                std::fs::set_permissions(path, perms)?;
            }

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
}
