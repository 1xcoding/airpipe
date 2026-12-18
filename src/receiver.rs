use crate::protocol::{FileOffer, TransferResponse, CHUNK_SIZE};
use crate::util::{
    default_device_name, format_size, peer_addr_string, read_json_line, sanitize_filename,
    write_json_line,
};
use anyhow::{Context, Result, anyhow};
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

pub struct ReceiveOptions {
    pub port: u16,
    pub output_dir: PathBuf,
    pub once: bool,
    pub name: Option<String>,
}

pub fn run_receive(opts: ReceiveOptions) -> Result<()> {
    let output_dir = opts.output_dir;
    fs::create_dir_all(&output_dir)
        .with_context(|| format!("failed to create output directory {}", output_dir.display()))?;

    let bind_addr = format!("0.0.0.0:{}", opts.port);
    let listener = TcpListener::bind(&bind_addr)
        .with_context(|| format!("failed to bind TCP listener on {bind_addr}"))?;
    listener
        .set_nonblocking(true)
        .context("failed to configure listener")?;

    let name = opts.name.unwrap_or_else(default_device_name);
    let stop = Arc::new(AtomicBool::new(false));
    let beacon_stop = stop.clone();
    let beacon_name = name.clone();
    let beacon_port = opts.port;
    let beacon_handle = crate::discovery::start_beacon(beacon_name, beacon_port, beacon_stop)?;

    println!("airpipe receiver");
    println!("  name: {name}");
    println!("  listening: {bind_addr}");
    println!("  saving to: {}", output_dir.display());
    println!(
        "  mode: {}",
        if opts.once {
            "single file then exit"
        } else {
            "keep running (Ctrl+C to stop)"
        }
    );
    println!();

    while !stop.load(Ordering::Relaxed) {
        match listener.accept() {
            Ok((stream, _)) => {
                let peer = peer_addr_string(&stream);
                println!("incoming connection from {peer}");
                match handle_incoming(stream, &output_dir) {
                    Ok(saved) => {
                        println!("saved: {}\n", saved.display());
                        if opts.once {
                            break;
                        }
                    }
                    Err(e) => {
                        eprintln!("transfer failed from {peer}: {e:#}\n");
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(200));
            }
            Err(e) => {
                eprintln!("accept error: {e}");
                thread::sleep(Duration::from_millis(200));
            }
        }
    }

    stop.store(true, Ordering::Relaxed);
    let _ = beacon_handle.join();
    Ok(())
}

fn handle_incoming(mut stream: TcpStream, output_dir: &Path) -> Result<PathBuf> {
    stream.set_read_timeout(Some(Duration::from_secs(300))).ok();
    stream
        .set_write_timeout(Some(Duration::from_secs(60)))
        .ok();

    let offer: FileOffer = read_json_line(&mut stream).context("failed to read file offer")?;
    let safe_name = sanitize_filename(&offer.filename)?;
    let dest = unique_destination(output_dir, &safe_name);

    println!(
        "  offer: {} ({}, sha256 {})",
        safe_name,
        format_size(offer.size),
        &offer.sha256
    );

    write_json_line(
        &mut stream,
        &TransferResponse {
            ok: true,
            message: "accepted".to_string(),
        },
    )?;

    let mut file = File::create(&dest)
        .with_context(|| format!("failed to create destination file {}", dest.display()))?;

    let mut hasher = Sha256::new();
    let mut remaining = offer.size;
    let mut buf = vec![0u8; CHUNK_SIZE];
    while remaining > 0 {
        let to_read = std::cmp::min(remaining as usize, buf.len());
        let n = stream
            .read(&mut buf[..to_read])
            .context("failed while reading file data from network")?;
        if n == 0 {
            let _ = fs::remove_file(&dest);
            return Err(anyhow!(
                "connection closed early: received {} of {} bytes",
                offer.size - remaining,
                offer.size
            ));
        }
        file.write_all(&buf[..n])
            .context("failed to write to destination file")?;
        hasher.update(&buf[..n]);
        remaining -= n as u64;
    }
    file.flush().context("failed to flush destination file")?;

    let digest = format!("{:x}", hasher.finalize());
    if !offer.sha256.is_empty() && digest.to_lowercase() != offer.sha256.to_lowercase() {
        let _ = fs::remove_file(&dest);
        write_json_line(
            &mut stream,
            &TransferResponse {
                ok: false,
                message: "sha256 mismatch".to_string(),
            },
        )
        .ok();
        return Err(anyhow!(
            "sha256 mismatch: expected {}, got {}",
            offer.sha256,
            digest
        ));
    }

    write_json_line(
        &mut stream,
        &TransferResponse {
            ok: true,
            message: "received".to_string(),
        },
    )?;

    Ok(dest)
}

fn unique_destination(dir: &Path, filename: &str) -> PathBuf {
    let candidate = dir.join(filename);
    if !candidate.exists() {
        return candidate;
    }
    let path = Path::new(filename);
    let stem = path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or(filename);
    let ext = path.extension().and_then(|s| s.to_str());
    for i in 1.. {
        let name = match ext {
            Some(ext) if !ext.is_empty() => format!("{stem} ({i}).{ext}"),
            _ => format!("{stem} ({i})"),
        };
        let cand = dir.join(name);
        if !cand.exists() {
            return cand;
        }
    }
    dir.join(format!("{filename}.copy"))
}
