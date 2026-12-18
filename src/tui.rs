use crate::discovery::{self, DiscoveredPeer};
use crate::events::TransferEvent;
use crate::protocol::DEFAULT_PORT;
use crate::receiver::{self, ReceiveOptions};
use crate::sender::{self, SendOptions};
use crate::util::{default_device_name, format_size, now_hms};
use anyhow::{Context, Result};
use crossterm::event::{self, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use crossterm::terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen};
use crossterm::ExecutableCommand;
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Cell, Clear, Gauge, List, ListItem, Paragraph, Row, Table, Tabs, Wrap};
use ratatui::Terminal;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Tab { Send, Receive, Logs }

#[derive(Clone, Copy, PartialEq, Eq)]
enum InputMode { Normal, EditingFile, EditingTarget, EditingName, EditingOutput, EditingPort }

struct App {
    tab: Tab,
    input_mode: InputMode,
    peers: Vec<DiscoveredPeer>,
    selected_peer: usize,
    file_input: String,
    target_input: String,
    name_input: String,
    output_input: String,
    port_input: String,
    logs: Vec<String>,
    status: String,
    busy_sending: bool,
    send_progress: (u64, u64),
    receiver_running: bool,
    receiver_stop: Option<Arc<AtomicBool>>,
    recv_progress: (u64, u64),
    last_discovery_refresh: Instant,
    events_rx: mpsc::Receiver<AppEvent>,
    events_tx: mpsc::Sender<AppEvent>,
    show_help: bool,
}

enum AppEvent {
    Peers(Vec<DiscoveredPeer>),
    Transfer(TransferEvent),
    SendFinished(Result<(), String>),
    ReceiverFinished(Result<(), String>),
}

impl App {
    fn new(default_port: u16) -> Self {
        let (tx, rx) = mpsc::channel();
        Self {
            tab: Tab::Send,
            input_mode: InputMode::Normal,
            peers: Vec::new(),
            selected_peer: 0,
            file_input: String::new(),
            target_input: String::new(),
            name_input: default_device_name(),
            output_input: "./received".to_string(),
            port_input: default_port.to_string(),
            logs: vec![format!("[{}] airpipe TUI started", now_hms())],
            status: "Ready".to_string(),
            busy_sending: false,
            send_progress: (0, 0),
            receiver_running: false,
            receiver_stop: None,
            recv_progress: (0, 0),
            last_discovery_refresh: Instant::now() - Duration::from_secs(10),
            events_rx: rx,
            events_tx: tx,
            show_help: false,
        }
    }

    fn log(&mut self, msg: impl Into<String>) {
        self.logs.push(format!("[{}] {}", now_hms(), msg.into()));
        if self.logs.len() > 500 {
            let drain = self.logs.len() - 500;
            self.logs.drain(0..drain);
        }
    }

    fn set_status(&mut self, msg: impl Into<String>) { self.status = msg.into(); }
    fn selected_peer(&self) -> Option<&DiscoveredPeer> { self.peers.get(self.selected_peer) }

    fn on_event(&mut self, ev: AppEvent) {
        match ev {
            AppEvent::Peers(mut peers) => {
                peers.sort_by(|a, b| a.name.cmp(&b.name).then(a.ip.cmp(&b.ip)).then(a.port.cmp(&b.port)));
                self.peers = peers;
                if self.selected_peer >= self.peers.len() && !self.peers.is_empty() { self.selected_peer = self.peers.len() - 1; }
                self.status = format!("Discovered {} peer(s)", self.peers.len());
            }
            AppEvent::Transfer(ev) => match ev {
                TransferEvent::Log(s) => self.log(s),
                TransferEvent::ReceiverListening { bind, name, output } => {
                    self.log(format!("Receiver listening on {bind} (name={name}, output={output})"));
                    self.status = format!("Receiver listening on {bind}");
                }
                TransferEvent::Incoming { peer, filename, size } => {
                    self.log(format!("Incoming from {peer}: {filename} ({})", format_size(size)));
                    self.recv_progress = (0, size);
                    self.status = format!("Receiving {filename}...");
                }
                TransferEvent::Progress { bytes, total } => {
                    // Used by both send and receive; update whichever is active.
                    if self.busy_sending { self.send_progress = (bytes, total); }
                    else { self.recv_progress = (bytes, total); }
                }
                TransferEvent::Completed { path } => {
                    self.log(format!("Saved: {}", path.display()));
                    self.status = format!("Received: {}", path.display());
                    self.recv_progress = (0, 0);
                }
                TransferEvent::Error(e) => { self.log(format!("ERROR: {e}")); self.status = format!("Error: {e}"); }
            },
            AppEvent::SendFinished(res) => {
                self.busy_sending = false;
                match res {
                    Ok(()) => { self.log("Send completed"); self.status = "Send completed".to_string(); self.send_progress.0 = self.send_progress.1; }
                    Err(e) => { self.log(format!("Send failed: {e}")); self.status = format!("Send failed: {e}"); }
                }
            }
            AppEvent::ReceiverFinished(res) => {
                self.receiver_running = false;
                self.receiver_stop = None;
                match res {
                    Ok(()) => { self.log("Receiver stopped"); self.status = "Receiver stopped".to_string(); }
                    Err(e) => { self.log(format!("Receiver stopped with error: {e}")); self.status = format!("Receiver error: {e}"); }
                }
            }
        }
    }

    fn start_discovery_scan(&mut self) {
        let tx = self.events_tx.clone();
        self.last_discovery_refresh = Instant::now();
        self.log("Scanning for receivers...");
        thread::spawn(move || match discovery::discover(Duration::from_secs(2)) {
            Ok(peers) => { let _ = tx.send(AppEvent::Peers(peers)); }
            Err(e) => { let _ = tx.send(AppEvent::Transfer(TransferEvent::Error(format!("discover failed: {e:#}")))); }
        });
    }

    fn start_send(&mut self) {
        if self.busy_sending { self.set_status("Send already in progress"); return; }
        let file = self.file_input.trim().to_string();
        let target = self.target_input.trim().to_string();
        if file.is_empty() { self.set_status("File path is empty (press 'f' to edit)"); return; }
        if target.is_empty() { self.set_status("Target is empty (press 't' to edit or pick a peer)"); return; }
        let (host, port) = match parse_target(&target, DEFAULT_PORT) {
            Ok(v) => v,
            Err(e) => { self.set_status(format!("Bad target: {e}")); return; }
        };
        let path = PathBuf::from(&file);
        if !path.exists() { self.set_status(format!("File not found: {}", path.display())); return; }
        if !path.is_file() { self.set_status("Selected path is not a file"); return; }
        let total = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        self.busy_sending = true;
        self.send_progress = (0, total);
        self.set_status(format!("Sending to {}:{}...", host, port));
        self.log(format!("Sending {} -> {}:{}", path.display(), host, port));

        let tx = self.events_tx.clone();
        thread::spawn(move || {
            let txp = tx.clone();
            let res = sender::run_send_with_progress(
                SendOptions { file: path, host, port },
                move |bytes, total| { let _ = txp.send(AppEvent::Transfer(TransferEvent::Progress { bytes, total })); },
                false,
            );
            match res {
                Ok(()) => { let _ = tx.send(AppEvent::SendFinished(Ok(()))); }
                Err(e) => { let _ = tx.send(AppEvent::SendFinished(Err(format!("{e:#}")))); }
            }
        });
    }

    fn start_receiver(&mut self) {
        if self.receiver_running { self.set_status("Receiver already running"); return; }
        let port: u16 = match self.port_input.trim().parse() { Ok(p) if p > 0 => p, _ => { self.set_status("Invalid port"); return; } };
        let output_dir = PathBuf::from(self.output_input.trim());
        if self.output_input.trim().is_empty() { self.set_status("Output directory is empty"); return; }
        let name = Some(self.name_input.trim().to_string()).filter(|s| !s.is_empty());
        let stop = Arc::new(AtomicBool::new(false));
        let stop_clone = stop.clone();
        let tx = self.events_tx.clone();
        self.receiver_running = true;
        self.receiver_stop = Some(stop);
        self.set_status("Starting receiver...");
        self.log(format!("Starting receiver on port {port}"));

        thread::spawn(move || {
            let (inner_tx, inner_rx) = mpsc::channel::<TransferEvent>();
            let tx_forward = tx.clone();
            let forward = thread::spawn(move || { while let Ok(ev) = inner_rx.recv() { let _ = tx_forward.send(AppEvent::Transfer(ev)); } });
            let res = receiver::run_receive_with_events(ReceiveOptions { port, output_dir, once: false, name }, stop_clone, inner_tx);
            let _ = forward.join();
            match res {
                Ok(()) => { let _ = tx.send(AppEvent::ReceiverFinished(Ok(()))); }
                Err(e) => { let _ = tx.send(AppEvent::ReceiverFinished(Err(format!("{e:#}")))); }
            }
        });
    }

    fn stop_receiver(&mut self) {
        if let Some(stop) = &self.receiver_stop {
            stop.store(true, Ordering::Relaxed);
            self.set_status("Stopping receiver...");
            self.log("Stop requested for receiver");
        } else {
            self.set_status("Receiver is not running");
        }
    }

    fn use_selected_peer(&mut self) {
        if let Some(peer) = self.selected_peer().cloned() {
            self.target_input = format!("{}:{}", peer.ip, peer.port);
            self.set_status(format!("Selected peer {} ({})", peer.name, self.target_input));
            self.log(format!("Target set to {} ({})", peer.name, self.target_input));
        }
    }
}

pub fn run_tui() -> Result<()> {
    enable_raw_mode().context("failed to enable raw mode")?;
    let mut stdout = io::stdout();
    stdout.execute(EnterAlternateScreen).context("failed to enter alternate screen")?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend).context("failed to create terminal")?;

    let mut app = App::new(DEFAULT_PORT);
    app.start_discovery_scan();
    let res = run_app(&mut terminal, &mut app);

    disable_raw_mode().ok();
    let _ = terminal.backend_mut().execute(LeaveAlternateScreen);
    let _ = terminal.show_cursor();
    if let Some(stop) = &app.receiver_stop { stop.store(true, Ordering::Relaxed); }
    res
}

fn run_app<B: ratatui::backend::Backend>(terminal: &mut Terminal<B>, app: &mut App) -> Result<()> {
    loop {
        while let Ok(ev) = app.events_rx.try_recv() { app.on_event(ev); }
        terminal.draw(|f| ui(f, app))?;

        if event::poll(Duration::from_millis(200))? {
            match event::read()? {
                Event::Key(key) if key.kind == KeyEventKind::Press => { if handle_key(app, key)? { break; } }
                Event::Resize(_, _) => {}
                _ => {}
            }
        }

        if app.tab == Tab::Send && app.input_mode == InputMode::Normal && app.last_discovery_refresh.elapsed() >= Duration::from_secs(5) {
            app.start_discovery_scan();
        }
    }
    Ok(())
}

fn handle_key(app: &mut App, key: KeyEvent) -> Result<bool> {
    if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c') { return Ok(true); }
    match app.input_mode {
        InputMode::Normal => handle_normal_key(app, key),
        mode => handle_edit_key(app, key, mode),
    }
}

fn handle_normal_key(app: &mut App, key: KeyEvent) -> Result<bool> {
    match key.code {
        KeyCode::Char('q') => return Ok(true),
        KeyCode::Char('?') | KeyCode::F(1) => app.show_help = !app.show_help,
        KeyCode::Tab => { app.tab = match app.tab { Tab::Send => Tab::Receive, Tab::Receive => Tab::Logs, Tab::Logs => Tab::Send }; }
        KeyCode::BackTab => { app.tab = match app.tab { Tab::Send => Tab::Logs, Tab::Receive => Tab::Send, Tab::Logs => Tab::Receive }; }
        KeyCode::Char('1') => app.tab = Tab::Send,
        KeyCode::Char('2') => app.tab = Tab::Receive,
        KeyCode::Char('3') => app.tab = Tab::Logs,
        KeyCode::Char('r') if app.tab == Tab::Send => app.start_discovery_scan(),
        KeyCode::Char('s') if app.tab == Tab::Send => app.start_send(),
        KeyCode::Char('f') if app.tab == Tab::Send => app.input_mode = InputMode::EditingFile,
        KeyCode::Char('t') if app.tab == Tab::Send => app.input_mode = InputMode::EditingTarget,
        KeyCode::Char('n') if app.tab == Tab::Receive => app.input_mode = InputMode::EditingName,
        KeyCode::Char('o') if app.tab == Tab::Receive => app.input_mode = InputMode::EditingOutput,
        KeyCode::Char('p') if app.tab == Tab::Receive => app.input_mode = InputMode::EditingPort,
        KeyCode::Char('x') if app.tab == Tab::Receive => app.stop_receiver(),
        KeyCode::Enter if app.tab == Tab::Receive && !app.receiver_running => app.start_receiver(),
        KeyCode::Enter if app.tab == Tab::Send => app.use_selected_peer(),
        KeyCode::Up | KeyCode::Char('k') if app.tab == Tab::Send => { if !app.peers.is_empty() { app.selected_peer = app.selected_peer.saturating_sub(1); } }
        KeyCode::Down | KeyCode::Char('j') if app.tab == Tab::Send => { if !app.peers.is_empty() { app.selected_peer = (app.selected_peer + 1).min(app.peers.len() - 1); } }
        KeyCode::Char('c') if app.tab == Tab::Logs => { app.logs.clear(); app.log("Logs cleared"); }
        _ => {}
    }
    Ok(false)
}

fn handle_edit_key(app: &mut App, key: KeyEvent, mode: InputMode) -> Result<bool> {
    let target = match mode {
        InputMode::EditingFile => &mut app.file_input,
        InputMode::EditingTarget => &mut app.target_input,
        InputMode::EditingName => &mut app.name_input,
        InputMode::EditingOutput => &mut app.output_input,
        InputMode::EditingPort => &mut app.port_input,
        InputMode::Normal => return Ok(false),
    };
    match key.code {
        KeyCode::Esc | KeyCode::Enter => { app.input_mode = InputMode::Normal; app.set_status("Ready"); }
        KeyCode::Backspace => { target.pop(); }
        KeyCode::Char(c) => { if !key.modifiers.contains(KeyModifiers::CONTROL) { target.push(c); } }
        _ => {}
    }
    Ok(false)
}

fn ui(f: &mut ratatui::Frame, app: &App) {
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Length(3), Constraint::Min(10), Constraint::Length(3)])
        .split(f.area());

    let titles = ["Send / Discover", "Receive", "Logs"].iter().map(|t| Line::from(*t)).collect::<Vec<_>>();
    let selected = match app.tab { Tab::Send => 0, Tab::Receive => 1, Tab::Logs => 2 };
    let tabs = Tabs::new(titles)
        .block(Block::default().borders(Borders::ALL).title("airpipe (TUI)"))
        .select(selected)
        .highlight_style(Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD))
        .style(Style::default().fg(Color::Gray));
    f.render_widget(tabs, chunks[0]);

    match app.tab {
        Tab::Send => draw_send_tab(f, app, chunks[1]),
        Tab::Receive => draw_receive_tab(f, app, chunks[1]),
        Tab::Logs => draw_logs_tab(f, app, chunks[1]),
    }

    let help = match app.tab {
        Tab::Send => "Tab switch | f file | t target | Enter use peer | r rescan | s send | ? help | q quit",
        Tab::Receive => "Tab switch | n name | p port | o output | Enter start | x stop | ? help | q quit",
        Tab::Logs => "Tab switch | c clear | ? help | q quit",
    };
    let status = Paragraph::new(vec![
        Line::from(vec![Span::styled("Status: ", Style::default().fg(Color::DarkGray)), Span::raw(&app.status)]),
        Line::from(Span::styled(help, Style::default().fg(Color::DarkGray))),
    ]).block(Block::default().borders(Borders::ALL));
    f.render_widget(status, chunks[2]);

    if app.show_help { draw_help_popup(f); }
}

fn draw_send_tab(f: &mut ratatui::Frame, app: &App, area: Rect) {
    let rows = Layout::default().direction(Direction::Vertical)
        .constraints([Constraint::Length(3), Constraint::Length(3), Constraint::Min(6), Constraint::Length(3)])
        .split(area);
    let file_style = if app.input_mode == InputMode::EditingFile { Style::default().fg(Color::Yellow) } else { Style::default() };
    let target_style = if app.input_mode == InputMode::EditingTarget { Style::default().fg(Color::Yellow) } else { Style::default() };

    f.render_widget(Paragraph::new(app.file_input.as_str()).style(file_style)
        .block(Block::default().borders(Borders::ALL).title("File path (press 'f' to edit)")), rows[0]);
    f.render_widget(Paragraph::new(app.target_input.as_str()).style(target_style)
        .block(Block::default().borders(Borders::ALL).title("Target IP:PORT (press 't' to edit, or select peer below + Enter)")), rows[1]);

    let body = Layout::default().direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(65), Constraint::Percentage(35)]).split(rows[2]);
    let header = Row::new(vec!["Name", "IP", "Port"]).style(Style::default().fg(Color::Cyan));
    let table_rows: Vec<Row> = app.peers.iter().enumerate().map(|(i, p)| {
        let style = if i == app.selected_peer { Style::default().bg(Color::DarkGray).fg(Color::White).add_modifier(Modifier::BOLD) } else { Style::default() };
        Row::new(vec![Cell::from(p.name.clone()), Cell::from(p.ip.clone()), Cell::from(p.port.to_string())]).style(style)
    }).collect();
    let table = Table::new(table_rows, [Constraint::Percentage(50), Constraint::Percentage(35), Constraint::Percentage(15)])
        .header(header)
        .block(Block::default().borders(Borders::ALL).title(format!("Discovered receivers ({})  [Up/Down select]", app.peers.len())));
    f.render_widget(table, body[0]);

    let info_lines = vec![
        Line::from("Actions:"),
        Line::from("  Enter = use selected peer"),
        Line::from("  r     = rescan network"),
        Line::from("  s     = send file"),
        Line::from(""),
        Line::from("Notes:"),
        Line::from("  Receiver must run airpipe."),
        Line::from("  Discovery uses LAN UDP broadcast."),
        Line::from("  Manual IP works even if discovery is blocked."),
    ];
    f.render_widget(Paragraph::new(info_lines).wrap(Wrap { trim: true }).block(Block::default().borders(Borders::ALL).title("Help")), body[1]);

    let (sent, total) = app.send_progress;
    let ratio = if total == 0 { 0.0 } else { (sent as f64 / total as f64).min(1.0) };
    let label = if app.busy_sending || total > 0 {
        format!("{}/{} ({}%)", format_size(sent), format_size(total), if total == 0 { 0 } else { (sent * 100) / total })
    } else { "idle".to_string() };
    let gauge = Gauge::default()
        .block(Block::default().borders(Borders::ALL).title("Send progress"))
        .gauge_style(Style::default().fg(Color::Green).bg(Color::Black))
        .ratio(ratio)
        .label(label);
    f.render_widget(gauge, rows[3]);
}

fn draw_receive_tab(f: &mut ratatui::Frame, app: &App, area: Rect) {
    let rows = Layout::default().direction(Direction::Vertical)
        .constraints([Constraint::Length(3), Constraint::Length(3), Constraint::Length(3), Constraint::Min(5), Constraint::Length(3)])
        .split(area);
    let name_style = if app.input_mode == InputMode::EditingName { Style::default().fg(Color::Yellow) } else { Style::default() };
    let port_style = if app.input_mode == InputMode::EditingPort { Style::default().fg(Color::Yellow) } else { Style::default() };
    let out_style = if app.input_mode == InputMode::EditingOutput { Style::default().fg(Color::Yellow) } else { Style::default() };

    f.render_widget(Paragraph::new(app.name_input.as_str()).style(name_style)
        .block(Block::default().borders(Borders::ALL).title("Device name (press 'n' to edit)")), rows[0]);
    f.render_widget(Paragraph::new(app.port_input.as_str()).style(port_style)
        .block(Block::default().borders(Borders::ALL).title("Listen port (press 'p' to edit)")), rows[1]);
    f.render_widget(Paragraph::new(app.output_input.as_str()).style(out_style)
        .block(Block::default().borders(Borders::ALL).title("Output directory (press 'o' to edit)")), rows[2]);

    let state = if app.receiver_running { "RUNNING" } else { "STOPPED" };
    let state_color = if app.receiver_running { Color::Green } else { Color::Red };
    let info = vec![
        Line::from(vec![Span::raw("Receiver state: "), Span::styled(state, Style::default().fg(state_color).add_modifier(Modifier::BOLD))]),
        Line::from(""),
        Line::from("Press Enter to start receiver. Press 'x' to stop."),
        Line::from("When running, this PC announces itself on the LAN for discovery."),
        Line::from("Incoming files are saved with SHA-256 verification."),
        Line::from("If a filename already exists, a unique suffix is added."),
    ];
    f.render_widget(Paragraph::new(info).wrap(Wrap { trim: true }).block(Block::default().borders(Borders::ALL).title("Receiver")), rows[3]);

    let (bytes, total) = app.recv_progress;
    let ratio = if total == 0 { 0.0 } else { (bytes as f64 / total as f64).min(1.0) };
    let label = if total > 0 {
        format!("{}/{} ({}%)", format_size(bytes), format_size(total), if total == 0 { 0 } else { (bytes * 100) / total })
    } else if app.receiver_running { "waiting for incoming file...".to_string() } else { "idle".to_string() };
    let gauge = Gauge::default()
        .block(Block::default().borders(Borders::ALL).title("Receive progress"))
        .gauge_style(Style::default().fg(Color::Cyan).bg(Color::Black))
        .ratio(ratio)
        .label(label);
    f.render_widget(gauge, rows[4]);
}

fn draw_logs_tab(f: &mut ratatui::Frame, app: &App, area: Rect) {
    let items: Vec<ListItem> = app.logs.iter().rev().take(area.height.saturating_sub(2) as usize)
        .map(|l| ListItem::new(Line::from(l.clone()))).collect();
    let list = List::new(items).block(Block::default().borders(Borders::ALL).title("Logs (latest first)"));
    f.render_widget(list, area);
}

fn draw_help_popup(f: &mut ratatui::Frame) {
    let area = centered_rect(70, 60, f.area());
    f.render_widget(Clear, area);
    let text = vec![
        Line::from(Span::styled("airpipe TUI help", Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD))),
        Line::from(""),
        Line::from("Global: Tab/Shift+Tab switch tabs, 1/2/3 jump tabs, q quit, ? help"),
        Line::from(""),
        Line::from("Send/Discover tab:"),
        Line::from("  f - edit file path    t - edit target (IP or IP:PORT)"),
        Line::from("  Up/Down or j/k - select discovered peer    Enter - use selected peer"),
        Line::from("  r - rescan LAN        s - send file"),
        Line::from(""),
        Line::from("Receive tab:"),
        Line::from("  n - edit device name  p - edit port  o - edit output folder"),
        Line::from("  Enter - start receiver    x - stop receiver"),
        Line::from(""),
        Line::from("Logs tab: c - clear logs"),
        Line::from(""),
        Line::from("Notes: same LAN required for discovery; TCP port must be reachable for transfer."),
    ];
    let p = Paragraph::new(text).wrap(Wrap { trim: false })
        .block(Block::default().borders(Borders::ALL).title("Help").style(Style::default().bg(Color::Black)));
    f.render_widget(p, area);
}

fn centered_rect(percent_x: u16, percent_y: u16, r: Rect) -> Rect {
    let popup_layout = Layout::default().direction(Direction::Vertical)
        .constraints([Constraint::Percentage((100 - percent_y) / 2), Constraint::Percentage(percent_y), Constraint::Percentage((100 - percent_y) / 2)])
        .split(r);
    Layout::default().direction(Direction::Horizontal)
        .constraints([Constraint::Percentage((100 - percent_x) / 2), Constraint::Percentage(percent_x), Constraint::Percentage((100 - percent_x) / 2)])
        .split(popup_layout[1])[1]
}

fn parse_target(input: &str, default_port: u16) -> Result<(String, u16)> {
    let trimmed = input.trim();
    if trimmed.is_empty() { anyhow::bail!("target is empty"); }
    if trimmed.starts_with('[') {
        if let Some(end) = trimmed.rfind(']') {
            let host = trimmed[1..end].to_string();
            let rest = &trimmed[end + 1..];
            if rest.is_empty() { return Ok((host, default_port)); }
            if let Some(port_str) = rest.strip_prefix(':') {
                let port: u16 = port_str.parse().map_err(|_| anyhow::anyhow!("invalid port in target: {trimmed}"))?;
                return Ok((host, port));
            }
        }
        anyhow::bail!("invalid IPv6 target format: {trimmed}");
    }
    let colon_count = trimmed.chars().filter(|c| *c == ':').count();
    if colon_count == 1 {
        let (host, port_str) = trimmed.rsplit_once(':').unwrap();
        if host.is_empty() { anyhow::bail!("invalid target: {trimmed}"); }
        let port: u16 = port_str.parse().map_err(|_| anyhow::anyhow!("invalid port in target: {trimmed}"))?;
        return Ok((host.to_string(), port));
    }
    Ok((trimmed.to_string(), default_port))
}
