use serde::{Deserialize, Serialize};

pub const DEFAULT_PORT: u16 = 5050;
pub const DISCOVERY_PORT: u16 = 5051;
pub const DISCOVERY_MAGIC: &str = "AIRPIPE_V1";
pub const CHUNK_SIZE: usize = 64 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileOffer {
    pub filename: String,
    pub size: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferResponse {
    pub ok: bool,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Beacon {
    pub magic: String,
    pub name: String,
    pub port: u16,
}

impl Beacon {
    pub fn new(name: String, port: u16) -> Self {
        Self {
            magic: DISCOVERY_MAGIC.to_string(),
            name,
            port,
        }
    }

    pub fn is_valid(&self) -> bool {
        self.magic == DISCOVERY_MAGIC && self.port > 0 && !self.name.trim().is_empty()
    }
}
