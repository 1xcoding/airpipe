use std::path::PathBuf;

#[derive(Debug, Clone)]
pub enum TransferEvent {
    Log(String),
    ReceiverListening { bind: String, name: String, output: String },
    Incoming { peer: String, filename: String, size: u64 },
    Progress { bytes: u64, total: u64 },
    Completed { path: PathBuf },
    Error(String),
}
