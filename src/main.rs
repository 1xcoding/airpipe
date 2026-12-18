mod discovery;
mod events;
mod protocol;
mod receiver;
mod sender;
mod tui;
mod util;

use anyhow::Result;
use clap::{Parser, Subcommand};
use protocol::DEFAULT_PORT;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Parser, Debug)]
#[command(
    name = "airpipe",
    version,
    about = "Simple file transfer between PCs on the same local network (CLI + TUI)",
    long_about = "Airpipe sends files directly between PCs on the same LAN over TCP.\n\nRun without arguments to open the TUI.\n\nExamples:\n  airpipe\n  airpipe receive\n  airpipe discover\n  airpipe send ./photo.zip --to 192.168.1.42\n  airpipe send ./photo.zip --to 192.168.1.42:5050"
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Start a receiver and wait for incoming files
    Receive {
        /// TCP port to listen on
        #[arg(short, long, default_value_t = DEFAULT_PORT)]
        port: u16,
        /// Directory where received files are saved
        #[arg(short, long, default_value = "received")]
        output: PathBuf,
        /// Exit after receiving one file
        #[arg(long)]
        once: bool,
        /// Name shown to senders during discovery (defaults to computer name)
        #[arg(long)]
        name: Option<String>,
    },

    /// Send a file to a receiver
    Send {
        /// Path to the file to send
        file: PathBuf,
        /// Target receiver as IP, IP:PORT, or host:port
        #[arg(short = 't', long = "to")]
        to: String,
    },

    /// Listen for receivers broadcasting on the local network
    Discover {
        /// How long to listen for receivers, in seconds
        #[arg(long, default_value_t = 3)]
        timeout: u64,
    },

    /// Open interactive terminal UI (default when no command is given)
    Tui,
}

fn main() {
    if let Err(e) = run() {
        eprintln!("error: {e:#}");
        std::process::exit(1);
    }
}

fn run() -> Result<()> {
    let cli = Cli::parse();
    match cli.command.unwrap_or(Commands::Tui) {
        Commands::Receive { port, output, once, name } => receiver::run_receive(receiver::ReceiveOptions {
            port,
            output_dir: output,
            once,
            name,
        }),
        Commands::Send { file, to } => {
            let (host, port) = parse_target(&to, DEFAULT_PORT)?;
            sender::run_send(sender::SendOptions { file, host, port })
        }
        Commands::Discover { timeout } => run_discover(timeout),
        Commands::Tui => tui::run_tui(),
    }
}

fn parse_target(input: &str, default_port: u16) -> Result<(String, u16)> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        anyhow::bail!("target is empty");
    }

    // Handle plain IPv6 in brackets: [::1]:5050 or [::1]
    if trimmed.starts_with('[') {
        if let Some(end) = trimmed.rfind(']') {
            let host = trimmed[1..end].to_string();
            let rest = &trimmed[end + 1..];
            if rest.is_empty() {
                return Ok((host, default_port));
            }
            if let Some(port_str) = rest.strip_prefix(':') {
                let port: u16 = port_str
                    .parse()
                    .map_err(|_| anyhow::anyhow!("invalid port in target: {trimmed}"))?;
                return Ok((host, port));
            }
        }
        anyhow::bail!("invalid IPv6 target format: {trimmed}");
    }

    // host:port (single colon) or plain host/IP
    let colon_count = trimmed.chars().filter(|c| *c == ':').count();
    if colon_count == 1 {
        let (host, port_str) = trimmed.rsplit_once(':').unwrap();
        if host.is_empty() {
            anyhow::bail!("invalid target: {trimmed}");
        }
        let port: u16 = port_str
            .parse()
            .map_err(|_| anyhow::anyhow!("invalid port in target: {trimmed}"))?;
        return Ok((host.to_string(), port));
    }

    // Plain IPv4, hostname, or raw IPv6 without port
    Ok((trimmed.to_string(), default_port))
}

fn run_discover(timeout_secs: u64) -> Result<()> {
    let timeout = Duration::from_secs(timeout_secs.clamp(1, 60));
    println!("Listening for airpipe receivers on the local network for {}s...", timeout.as_secs());
    println!("(Receivers announce themselves every ~2 seconds.)\n");
    let peers = discovery::discover(timeout)?;
    if peers.is_empty() {
        println!("No receivers found.");
        println!("Make sure the other PC is running: airpipe receive");
        return Ok(());
    }

    println!("Found {} receiver(s):\n", peers.len());
    for (i, p) in peers.iter().enumerate() {
        println!("  {}. {}  ({}:{})", i + 1, p.name, p.ip, p.port);
        println!("     send with: airpipe send <FILE> --to {}:{}", p.ip, p.port);
    }
    Ok(())
}
