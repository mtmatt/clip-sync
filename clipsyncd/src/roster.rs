use anyhow::Result;
use clipsync_proto::DeviceId;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PeerRecord {
    pub device_id: DeviceId,
    pub name: String,
    pub public_key: [u8; 32],
}

pub struct Roster {
    path: PathBuf,
    peers: Vec<PeerRecord>,
}

impl Roster {
    pub fn load_or_empty(path: PathBuf) -> Result<Self> {
        if path.exists() {
            let contents = std::fs::read_to_string(&path)?;
            let peers = serde_json::from_str(&contents)?;
            Ok(Roster { path, peers })
        } else {
            Ok(Roster {
                path,
                peers: Vec::new(),
            })
        }
    }

    pub fn add(&mut self, rec: PeerRecord) -> Result<()> {
        // Upsert: remove existing with same device_id, then add
        self.peers.retain(|p| p.device_id != rec.device_id);
        self.peers.push(rec);
        self.save()?;
        Ok(())
    }

    pub fn remove(&mut self, id: &DeviceId) -> Result<bool> {
        let initial_len = self.peers.len();
        self.peers.retain(|p| &p.device_id != id);
        let removed = self.peers.len() < initial_len;
        self.save()?;
        Ok(removed)
    }

    pub fn get(&self, id: &DeviceId) -> Option<&PeerRecord> {
        self.peers.iter().find(|p| &p.device_id == id)
    }

    pub fn peers(&self) -> &[PeerRecord] {
        &self.peers
    }

    fn save(&self) -> Result<()> {
        let json = serde_json::to_string_pretty(&self.peers)?;

        // Write to a temp file first, then rename (crash-safe)
        let temp_path = self
            .path
            .parent()
            .unwrap_or_else(|| std::path::Path::new("."))
            .join(format!(
                ".{}.tmp",
                self.path.file_name().unwrap_or_default().to_string_lossy()
            ));

        std::fs::write(&temp_path, json)?;
        std::fs::rename(&temp_path, &self.path)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roster_round_trip_and_remove() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("known_peers.json");
        let rec = PeerRecord {
            device_id: [1; 32],
            name: "laptop".into(),
            public_key: [2; 32],
        };
        let mut r = Roster::load_or_empty(path.clone()).unwrap();
        r.add(rec.clone()).unwrap();
        let r2 = Roster::load_or_empty(path).unwrap();
        assert_eq!(r2.peers(), &[rec]);
        let mut r2 = r2;
        assert!(r2.remove(&[1; 32]).unwrap());
        assert!(r2.peers().is_empty());
    }
}
