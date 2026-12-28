//! One command at a time for each group.

use std::fs::{File, OpenOptions, TryLockError};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::path::{Path, PathBuf};

use crate::host::{Failure, Result};

/// Held while a command works on a group. The system lets go of it when the command ends, however it ends, so one that
/// was killed never leaves it behind.
#[derive(Debug)]
pub struct Alone {
    _file: File,
}

fn place(folder: &Path, cluster: &str, group: &str) -> PathBuf {
    let mut hasher = DefaultHasher::new();
    (cluster, group).hash(&mut hasher);
    folder.join(format!("midsentence-{:016x}.lock", hasher.finish()))
}

/// Takes the group, and fails when another command on this computer has it. Two computers do not see each other's.
pub fn alone(folder: &Path, cluster: &str, group: &str) -> Result<Alone> {
    let path = place(folder, cluster, group);
    let wrong = |error: std::io::Error| Failure(format!("{}: {error}", path.display()));
    let mut options = OpenOptions::new();
    let file = options.create(true).truncate(false).write(true).open(&path);
    let file = file.map_err(wrong)?;
    match file.try_lock() {
        Ok(()) => Ok(Alone { _file: file }),
        Err(TryLockError::WouldBlock) => Err(Failure(format!(
            "another midsentence is working on group {group}; wait until it ends, or stop it first"
        ))),
        Err(TryLockError::Error(error)) => Err(wrong(error)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_group_is_taken_once_and_free_again_afterwards() {
        let folder = std::env::temp_dir().join(format!("midsentence-lock-{}", std::process::id()));
        std::fs::create_dir_all(&folder).unwrap();
        let first = alone(&folder, "a", "g").unwrap();
        let Failure(why) = alone(&folder, "a", "g").unwrap_err();
        assert!(why.contains("another midsentence"), "{why}");
        assert!(alone(&folder, "a", "other").is_ok());
        assert!(alone(&folder, "b", "g").is_ok(), "another cluster's group");
        drop(first);
        assert!(alone(&folder, "a", "g").is_ok());
        std::fs::remove_dir_all(&folder).unwrap();
    }
}
