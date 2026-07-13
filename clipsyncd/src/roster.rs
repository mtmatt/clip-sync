use anyhow::{Context, Result};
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
            let contents = std::fs::read_to_string(&path)
                .with_context(|| format!("reading roster {}", path.display()))?;
            let peers = serde_json::from_str(&contents).with_context(|| {
                format!(
                    "roster {} is corrupt; move it aside to start fresh (re-pairing devices)",
                    path.display()
                )
            })?;
            Ok(Roster { path, peers })
        } else {
            Ok(Roster {
                path,
                peers: Vec::new(),
            })
        }
    }

    pub fn add(&mut self, rec: PeerRecord) -> Result<()> {
        self.add_many(std::iter::once(rec))
    }

    /// Upserts several records with a single clone and a single persist,
    /// instead of O(N) full-file rewrites when adding N records at once.
    pub fn add_many(&mut self, records: impl IntoIterator<Item = PeerRecord>) -> Result<()> {
        let mut peers = self.peers.clone();
        for rec in records {
            peers.retain(|p| p.device_id != rec.device_id);
            peers.push(rec);
        }
        self.save(&peers)?;
        self.peers = peers;
        Ok(())
    }

    pub fn remove(&mut self, id: &DeviceId) -> Result<bool> {
        let mut peers = self.peers.clone();
        let initial_len = peers.len();
        peers.retain(|p| &p.device_id != id);
        let removed = peers.len() < initial_len;
        self.save(&peers)?;
        self.peers = peers;
        Ok(removed)
    }

    pub fn get(&self, id: &DeviceId) -> Option<&PeerRecord> {
        self.peers.iter().find(|p| &p.device_id == id)
    }

    pub fn peers(&self) -> &[PeerRecord] {
        &self.peers
    }

    pub fn trusted_device_ids(&self) -> std::collections::HashSet<DeviceId> {
        self.peers.iter().map(|peer| peer.device_id).collect()
    }

    fn save(&self, peers: &[PeerRecord]) -> Result<()> {
        let json = serde_json::to_string_pretty(peers)?;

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

    #[test]
    fn failed_remove_persistence_keeps_peer_in_memory() {
        let temp = tempfile::tempdir().unwrap();
        let parent = temp.path().join("roster-parent");
        std::fs::create_dir(&parent).unwrap();
        let path = parent.join("known_peers.json");
        let record = PeerRecord {
            device_id: [7; 32],
            name: "live".into(),
            public_key: [8; 32],
        };
        let mut roster = Roster::load_or_empty(path.clone()).unwrap();
        roster.add(record).unwrap();

        std::fs::remove_file(path).unwrap();
        std::fs::remove_dir(&parent).unwrap();
        std::fs::write(&parent, b"not a directory").unwrap();

        assert!(roster.remove(&[7; 32]).is_err());
        assert!(roster.get(&[7; 32]).is_some());
    }
}
