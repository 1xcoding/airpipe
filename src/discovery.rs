use crate::protocol::{Beacon, DISCOVERY_PORT};
use anyhow::{Context, Result};
use socket2::{Domain, Protocol, SockAddr, Socket, Type};
use std::collections::BTreeMap;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, UdpSocket};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct DiscoveredPeer {
    pub name: String,
    pub ip: String,
    pub port: u16,
    #[allow(dead_code)]
    pub last_seen_unix: u64,
}

pub fn start_beacon(
    name: String,
    transfer_port: u16,
    stop: Arc<AtomicBool>,
) -> Result<thread::JoinHandle<()>> {
    let socket = UdpSocket::bind(("0.0.0.0", 0)).context("failed to bind discovery beacon socket")?;
    socket
        .set_broadcast(true)
        .context("failed to enable UDP broadcast")?;
    let beacon = Beacon::new(name, transfer_port);
    let payload = serde_json::to_vec(&beacon).context("failed to serialize beacon")?;
    let addr = SocketAddrV4::new(Ipv4Addr::BROADCAST, DISCOVERY_PORT);

    let handle = thread::spawn(move || {
        while !stop.load(Ordering::Relaxed) {
            let _ = socket.send_to(&payload, addr);
            for _ in 0..20 {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                thread::sleep(Duration::from_millis(100));
            }
        }
    });
    Ok(handle)
}

pub fn discover(timeout: Duration) -> Result<Vec<DiscoveredPeer>> {
    let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))
        .context("failed to create discovery socket")?;
    socket
        .set_reuse_address(true)
        .context("failed to set SO_REUSEADDR for discovery socket")?;
    #[cfg(not(windows))]
    {
        let _ = socket.set_reuse_port(true);
    }
    let bind_addr = SockAddr::from(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, DISCOVERY_PORT));
    socket.bind(&bind_addr).with_context(|| {
        format!(
            "failed to bind UDP discovery port {DISCOVERY_PORT}. Is another airpipe discover running, or is the port blocked?"
        )
    })?;
    let socket: UdpSocket = socket.into();
    socket
        .set_read_timeout(Some(Duration::from_millis(500)))
        .context("failed to set discovery read timeout")?;
    socket
        .set_broadcast(true)
        .context("failed to enable UDP broadcast on listener")?;

    let start = Instant::now();
    let mut buf = [0u8; 2048];
    let mut peers: BTreeMap<String, DiscoveredPeer> = BTreeMap::new();

    while start.elapsed() < timeout {
        match socket.recv_from(&mut buf) {
            Ok((n, from)) => {
                if let Ok(beacon) = serde_json::from_slice::<Beacon>(&buf[..n]) {
                    if !beacon.is_valid() {
                        continue;
                    }
                    let ip = match from {
                        SocketAddr::V4(v4) => v4.ip().to_string(),
                        SocketAddr::V6(v6) => v6.ip().to_string(),
                    };
                    let key = format!("{}:{}:{}", ip, beacon.port, beacon.name);
                    peers.insert(
                        key,
                        DiscoveredPeer {
                            name: beacon.name,
                            ip,
                            port: beacon.port,
                            last_seen_unix: unix_now(),
                        },
                    );
                }
            }
            Err(e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut => {}
            Err(e) => {
                eprintln!("discovery receive error: {e}");
                thread::sleep(Duration::from_millis(100));
            }
        }
    }

    Ok(peers.into_values().collect())
}

fn unix_now() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
