//! `sidecar.lock.json`: the rendezvous file clients read before `hello`.
//!
//! Contract §1/§2: `%LOCALAPPDATA%\dsh-win-sidecar\<profile-hash8>\sidecar.lock.json` holds
//! `{pid, process_seq, pipe, token_hex, proto_version: 1}`. Writes are atomic (temp + rename) so a
//! client never reads a half-written token.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// One lock-file document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LockFile {
    /// Sidecar pid.
    pub pid: u32,
    /// Kernel process sequence number of the sidecar, for stale-file detection.
    pub process_seq: u64,
    /// Fully qualified pipe name.
    pub pipe: String,
    /// 64 lowercase hex characters.
    pub token_hex: String,
    /// Protocol version; must be 1 for this binary.
    pub proto_version: u32,
}

impl LockFile {
    /// Path of the lock file inside `state_dir`.
    pub fn path_in(state_dir: &Path) -> PathBuf {
        state_dir.join(crate::LOCK_FILE)
    }

    /// Serialize and atomically replace the file at `path`.
    pub fn write(&self, path: &Path) -> std::io::Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let text = serde_json::to_vec(self)
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
        let temporary = path.with_extension("json.tmp");
        std::fs::write(&temporary, text)?;
        std::fs::rename(&temporary, path)
    }

    /// Read and parse the lock file at `path`.
    pub fn read(path: &Path) -> std::io::Result<Self> {
        let bytes = std::fs::read(path)?;
        serde_json::from_slice(&bytes)
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))
    }

    /// True when `proto_version` matches this binary.
    pub fn proto_supported(&self) -> bool {
        self.proto_version == crate::PROTO_VERSION
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::tests_support::temp_dir;

    #[test]
    fn lock_file_roundtrips_through_disk() {
        let dir = temp_dir("lockfile");
        let path = LockFile::path_in(&dir);
        let lock = LockFile {
            pid: 4242,
            process_seq: 99,
            pipe: "\\\\.\\pipe\\dsh-win-sidecar-v1-deadbeef-00112233".to_string(),
            token_hex: "ab".repeat(32),
            proto_version: 1,
        };
        lock.write(&path).expect("write lock file");
        let parsed = LockFile::read(&path).expect("read lock file");
        assert_eq!(parsed, lock);
        assert!(parsed.proto_supported());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn missing_lock_file_is_an_error() {
        let dir = temp_dir("lockfile-missing");
        assert!(LockFile::read(&LockFile::path_in(&dir)).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
