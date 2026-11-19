use std::fmt;
use std::str::FromStr;
use std::time::Duration;

use crate::core::{FazeError, Result};
use crate::db::Options;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Profile {
    Balanced,
    HotReads,
    BulkIngest,
    LowMemory,
}

impl Profile {
    pub fn as_str(&self) -> &'static str {
        match self {
            Profile::Balanced => "balanced",
            Profile::HotReads => "hot-reads",
            Profile::BulkIngest => "bulk-ingest",
            Profile::LowMemory => "low-memory",
        }
    }
}

impl fmt::Display for Profile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Profile {
    type Err = FazeError;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "balanced" => Ok(Profile::Balanced),
            "hot-reads" => Ok(Profile::HotReads),
            "bulk-ingest" => Ok(Profile::BulkIngest),
            "low-memory" => Ok(Profile::LowMemory),
            _ => Err(FazeError::Other(format!(
                "unknown profile {:?} (valid: {})",
                s,
                valid_profiles().join(", ")
            ))),
        }
    }
}

pub fn valid_profiles() -> [&'static str; 4] {
    ["balanced", "hot-reads", "bulk-ingest", "low-memory"]
}

impl Options {
    pub fn apply_profile(&mut self, p: Profile) -> Result<()> {
        const MIB: i64 = 1 << 20;
        match p {
            Profile::Balanced => {
                self.memtable_size = 4 * MIB;
                self.block_size = 4096;
                self.l0_trigger = 4;
                self.level_ratio = 4;
                self.max_level = 5;
                self.sst_max_size = 16 * MIB;
                self.group_commit_delay = Duration::ZERO;
            }
            Profile::HotReads => {
                self.memtable_size = 16 * MIB;
                self.block_size = 2048;
                self.l0_trigger = 3;
                self.level_ratio = 4;
                self.max_level = 5;
                self.sst_max_size = 32 * MIB;
                self.group_commit_delay = Duration::ZERO;
            }
            Profile::BulkIngest => {
                self.memtable_size = 32 * MIB;
                self.block_size = 8192;
                self.l0_trigger = 8;
                self.level_ratio = 6;
                self.max_level = 5;
                self.sst_max_size = 64 * MIB;
                self.group_commit_delay = Duration::from_millis(2);
            }
            Profile::LowMemory => {
                self.memtable_size = MIB;
                self.block_size = 2048;
                self.l0_trigger = 3;
                self.level_ratio = 4;
                self.max_level = 5;
                self.sst_max_size = 4 * MIB;
                self.group_commit_delay = Duration::ZERO;
                self.block_cache_bytes = 4 * MIB;
                self.value_log_threshold = 512 * 1024;
                self.memory_limit_bytes = 256 * MIB;
                self.max_open_readers = 128;
            }
        }
        Ok(())
    }

    pub fn apply_profile_name(&mut self, name: &str) -> Result<()> {
        let p = Profile::from_str(name)?;
        self.apply_profile(p)
    }
}
