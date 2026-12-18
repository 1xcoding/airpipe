use crate::protocol::{FileOffer, TransferResponse, CHUNK_SIZE};
use crate::util::{format_size, read_json_line, write_json_line};
use anyhow::{Context, Result, anyhow};
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::path::Path;
use std::time::Duration;

pub struct SendOptions {
    pub file: std::path::PathBuf,
    pub host: String,
    pub port: u16,
}

pub fn run_send(opts: SendOptions) -> Result<()> {
    run_send_with_progress(opts, |_, _| {}, true)
}

pub fn run_send_with_progress<F>(opts: SendOptions, mut on_progress: F, print: bool) -> Result<()>
where
    F: FnMut(u64, u64),
{
    let path = &opts.file;
    let meta = std::fs::metadata(path)
        .with_context(|| format!("failed to read file metadata for {}", path.display()))?;
    if !meta.is_file() {
        return Err(anyhow!("{} is not a regular file", path.display()));
    }
    let size = meta.len();
    let filename = path
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or_else(|| anyhow!("file name is not valid UTF-8: {}", path.display()))?
        .to_string();

    if print {
        println!("airpipe sender");
        println!("  file: {} ({})", path.display(), format_size(size));
        println!("  to:   {}:{}", opts.host, opts.port);
        println!("  hashing...");
    }

    let sha256 = sha256_file(path)?;

    let addr_str = format!("{}:{}", opts.host, opts.port);
    let mut addrs = addr_str
        .to_socket_addrs()
        .with_context(|| format!("invalid target address: {addr_str}"))?;
    let addr = addrs
        .next()
        .ok_or_else(|| anyhow!("could not resolve target address: {addr_str}"))?;

    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(10))
        .with_context(|| format!("failed to connect to {addr_str}. Is the receiver running?"))?;
    stream.set_nodelay(true).ok();
    stream
        .set_write_timeout(Some(Duration::from_secs(300)))
        .ok();
    stream
        .set_read_timeout(Some(Duration::from_secs(300)))
        .ok();

    let offer = FileOffer {
        filename: filename.clone(),
        size,
        sha256: sha256.clone(),
    };
    write_json_line(&mut stream, &offer)?;

    let response: TransferResponse =
        read_json_line(&mut stream).context("failed to read receiver response")?;
    if !response.ok {
        return Err(anyhow!("receiver rejected transfer: {}", response.message));
    }

    if print {
        println!("  receiver accepted, sending...");
    }

    let mut file = File::open(path).with_context(|| format!("failed to open {}", path.display()))?;
    let mut buf = vec![0u8; CHUNK_SIZE];
    let mut sent: u64 = 0;
    let mut last_pct: u64 = 101;
    on_progress(0, size);
    loop {
        let n = file.read(&mut buf).context("failed to read source file")?;
        if n == 0 {
            break;
        }
        stream
            .write_all(&buf[..n])
            .context("failed to send file data")?;
        sent += n as u64;
        on_progress(sent, size);
        let pct = if size == 0 { 100 } else { (sent * 100) / size };
        if print && (pct / 10 != last_pct / 10 || pct == 100) {
            println!(
                "  progress: {}% ({}/{})",
                pct,
                format_size(sent),
                format_size(size)
            );
            last_pct = pct;
        }
    }
    stream.flush().context("failed to flush network stream")?;

    let final_resp: TransferResponse =
        read_json_line(&mut stream).context("failed to read final confirmation from receiver")?;
    if !final_resp.ok {
        return Err(anyhow!("transfer failed: {}", final_resp.message));
    }

    if print {
        println!("done. sent {} ({})", filename, format_size(sent));
        println!("sha256: {}", sha256);
    }
    Ok(())
}

fn sha256_file(path: &Path) -> Result<String> {
    let mut file = File::open(path).with_context(|| format!("failed to open {}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; CHUNK_SIZE];
    loop {
        let n = file.read(&mut buf).context("failed to read file for hashing")?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(format!("{:x}", hasher.finalize()))
}
