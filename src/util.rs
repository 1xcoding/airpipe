use anyhow::{Context, Result, anyhow};
use std::io::{Read, Write};
use std::net::TcpStream;

pub fn write_json_line<T: serde::Serialize, W: Write>(writer: &mut W, value: &T) -> Result<()> {
    let mut line = serde_json::to_vec(value).context("failed to serialize message")?;
    line.push(b'\n');
    writer.write_all(&line).context("failed to write message")?;
    writer.flush().context("failed to flush message")?;
    Ok(())
}

pub fn read_json_line<T: serde::de::DeserializeOwned, R: Read>(reader: &mut R) -> Result<T> {
    let mut line = Vec::new();
    let mut buf = [0u8; 1];
    loop {
        let n = reader.read(&mut buf).context("failed to read message")?;
        if n == 0 {
            if line.is_empty() {
                return Err(anyhow!("connection closed before message was received"));
            }
            break;
        }
        if buf[0] == b'\n' {
            break;
        }
        line.push(buf[0]);
        if line.len() > 1024 * 1024 {
            return Err(anyhow!("protocol message is too large"));
        }
    }
    serde_json::from_slice(&line).context("failed to parse protocol message")
}

pub fn default_device_name() -> String {
    std::env::var("COMPUTERNAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .unwrap_or_else(|_| "airpipe-node".to_string())
}

pub fn sanitize_filename(name: &str) -> Result<String> {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return Err(anyhow!("received empty filename"));
    }
    let base = std::path::Path::new(trimmed)
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or_else(|| anyhow!("invalid filename: {trimmed}"))?;
    if base == "." || base == ".." {
        return Err(anyhow!("invalid filename: {trimmed}"));
    }
    Ok(base.to_string())
}

pub fn peer_addr_string(stream: &TcpStream) -> String {
    stream
        .peer_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|_| "unknown".to_string())
}

pub fn format_size(bytes: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = 1024.0 * 1024.0;
    const GB: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= GB {
        format!("{:.2} GB", b / GB)
    } else if b >= MB {
        format!("{:.2} MB", b / MB)
    } else if b >= KB {
        format!("{:.2} KB", b / KB)
    } else {
        format!("{} B", bytes)
    }
}
