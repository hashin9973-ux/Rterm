use crate::registry::{Registry, RuntimeProfile};
use crate::ssh::SshTunnel;
use anyhow::{Context, Result, anyhow, bail};
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use crossterm::{
    event::{self, Event, KeyCode, KeyEvent, KeyModifiers},
    terminal::{self, disable_raw_mode, enable_raw_mode},
};
use futures_util::{SinkExt, StreamExt};
use http::{HeaderMap, HeaderValue, header::AUTHORIZATION};
use rterm_protocol::{AgentEvent, AgentRequest, OutputFrame, RuntimeInfo, TerminalStatus};
use rterm_runtime::{MAX_FILE_BYTES, MAX_FILE_CHUNK_BYTES};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, IsTerminal, Read, Write},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::Duration,
};
use tokio::sync::mpsc;
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, client_async, connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};
use uuid::Uuid;

type AgentSocket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

pub async fn connect_profile(
    registry: &Registry,
    profile: &RuntimeProfile,
) -> Result<(AgentSocket, RuntimeInfo, Option<SshTunnel>)> {
    let token = if profile.auth_mode == "none" {
        None
    } else {
        Some(registry.runtime_token(profile)?)
    };
    let (endpoint, mut ssh_tunnel) = if profile.transport == "ssh" {
        let tunnel = SshTunnel::start(&profile.endpoint).await?;
        (tunnel.websocket_endpoint(), Some(tunnel))
    } else {
        (profile.endpoint.clone(), None)
    };
    let mut request = endpoint
        .as_str()
        .into_client_request()
        .context("invalid runtime WebSocket endpoint")?;
    set_authorization_header(request.headers_mut(), token.as_deref())?;

    let connect = if let Some(tunnel) = ssh_tunnel.as_mut() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let stream = tunnel.take_stream()?;
            client_async(request, MaybeTlsStream::Plain(stream))
                .await
                .map_err(anyhow::Error::from)
        })
        .await
        .context("connection timed out")?
    } else {
        tokio::time::timeout(Duration::from_secs(10), connect_async(request))
            .await
            .context("connection timed out")?
            .map_err(anyhow::Error::from)
    };
    let (mut socket, _) = connect
        .map_err(|error| anyhow!("could not connect to runtime {}: {error}", profile.name))?;
    let first = next_event(&mut socket).await?;
    match first {
        AgentEvent::Hello { runtime } => {
            if runtime.protocol_version != rterm_protocol::PROTOCOL_VERSION {
                bail!(
                    "agent protocol mismatch: client={} agent={}",
                    rterm_protocol::PROTOCOL_VERSION,
                    runtime.protocol_version
                );
            }
            registry.save_runtime_instance(profile, &runtime)?;
            Ok((socket, runtime, ssh_tunnel))
        }
        AgentEvent::Error { code, message, .. } => {
            bail!("agent handshake failed ({code}): {message}")
        }
        other => bail!("unexpected agent handshake response: {other:?}"),
    }
}

pub async fn test_runtime(registry: &Registry, runtime_name: &str) -> Result<RuntimeInfo> {
    let profile = registry.runtime_by_name(runtime_name)?;
    let (_socket, runtime, _ssh_tunnel) = connect_profile(registry, &profile).await?;
    Ok(runtime)
}

fn set_authorization_header(headers: &mut HeaderMap, token: Option<&str>) -> Result<()> {
    if let Some(token) = token {
        headers.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}"))
                .context("runtime credential contains invalid HTTP header characters")?,
        );
    } else {
        headers.remove(AUTHORIZATION);
    }
    Ok(())
}

async fn send_request(socket: &mut AgentSocket, request: &AgentRequest) -> Result<()> {
    let text = serde_json::to_string(request)?;
    socket
        .send(Message::Text(text.into()))
        .await
        .context("could not send agent request")
}

async fn next_wire_message(socket: &mut AgentSocket) -> Result<Message> {
    loop {
        let message = tokio::time::timeout(Duration::from_secs(30), socket.next())
            .await
            .context("agent response timed out")?
            .ok_or_else(|| anyhow!("agent closed the WebSocket"))??;
        match message {
            Message::Ping(payload) => socket.send(Message::Pong(payload)).await?,
            Message::Pong(_) | Message::Frame(_) => {}
            Message::Close(_) => bail!("agent closed the WebSocket"),
            other => return Ok(other),
        }
    }
}

async fn next_event(socket: &mut AgentSocket) -> Result<AgentEvent> {
    loop {
        match next_wire_message(socket).await? {
            Message::Text(text) => {
                return serde_json::from_str(&text).context("invalid agent event");
            }
            Message::Binary(_) => continue,
            _ => continue,
        }
    }
}

async fn next_file_event(socket: &mut AgentSocket) -> Result<AgentEvent> {
    match next_wire_message(socket).await? {
        Message::Text(text) => {
            serde_json::from_str(&text).context("invalid agent file-transfer event")
        }
        Message::Binary(_) => {
            bail!("received unexpected binary file chunk while waiting for transfer metadata")
        }
        _ => bail!("unexpected WebSocket message while waiting for file-transfer metadata"),
    }
}

const DEFAULT_FILE_CHUNK_BYTES: usize = 1024 * 1024;

pub async fn upload_file(
    registry: &Registry,
    runtime_name: &str,
    local_path: &Path,
    remote_path: &str,
    mode: Option<u32>,
) -> Result<(u64, String)> {
    let profile = registry.runtime_by_name(runtime_name)?;
    let (mut socket, runtime, _ssh_tunnel) = connect_profile(registry, &profile).await?;
    ensure_file_transfer_capability(&runtime)?;
    let remote = remote_path;
    if remote.is_empty() {
        bail!("remote path cannot be empty");
    }
    let source_metadata = fs::symlink_metadata(local_path).with_context(|| {
        format!(
            "local upload source does not exist: {}",
            local_path.display()
        )
    })?;
    if source_metadata.file_type().is_symlink() || !source_metadata.is_file() {
        bail!("local upload source must be a regular file, not a symbolic link");
    }
    let mut source = File::open(local_path).with_context(|| {
        format!(
            "could not open local upload source {}",
            local_path.display()
        )
    })?;
    let initial_metadata = source.metadata()?;
    let total_bytes = initial_metadata.len();
    if total_bytes > MAX_FILE_BYTES {
        bail!("file size {total_bytes} exceeds the {MAX_FILE_BYTES}-byte transfer limit");
    }

    let request_id = Uuid::now_v7();
    send_request(
        &mut socket,
        &AgentRequest::FileUploadStart {
            request_id,
            path: remote.to_owned(),
            total_bytes,
            mode,
            chunk_bytes: DEFAULT_FILE_CHUNK_BYTES,
        },
    )
    .await?;

    let ready = match next_file_event(&mut socket).await? {
        AgentEvent::FileTransferReady {
            request_id: ready_request,
            transfer_id,
            total_bytes: ready_bytes,
            chunk_bytes,
            ..
        } if ready_request == request_id => {
            if ready_bytes != total_bytes || chunk_bytes == 0 || chunk_bytes > MAX_FILE_CHUNK_BYTES
            {
                bail!("agent returned invalid upload transfer metadata");
            }
            (transfer_id, chunk_bytes)
        }
        AgentEvent::Error { code, message, .. } => {
            bail!("remote upload rejected ({code}): {message}")
        }
        other => bail!("unexpected upload-ready response: {other:?}"),
    };

    let (transfer_id, chunk_bytes) = ready;
    let mut hasher = Sha256::new();
    let mut sent = 0_u64;
    while sent < total_bytes {
        let length = (total_bytes - sent).min(chunk_bytes as u64) as usize;
        let mut bytes = vec![0_u8; length];
        source.read_exact(&mut bytes).with_context(|| {
            format!("local upload source changed or was truncated after {sent} bytes")
        })?;
        hasher.update(&bytes);
        socket
            .send(Message::Binary(bytes.into()))
            .await
            .context("could not send upload chunk")?;
        sent += length as u64;
    }

    let after_metadata = source.metadata()?;
    let current_path = fs::symlink_metadata(local_path)?;
    if metadata_snapshot(&initial_metadata) != metadata_snapshot(&after_metadata)
        || metadata_snapshot(&initial_metadata) != metadata_snapshot(&current_path)
    {
        bail!(
            "local upload source changed during transfer; remote temporary upload was not committed"
        );
    }
    let sha256 = hex_digest(&hasher.finalize());
    send_request(
        &mut socket,
        &AgentRequest::FileUploadCommit {
            request_id,
            transfer_id,
            sha256: sha256.clone(),
        },
    )
    .await?;

    match next_file_event(&mut socket).await? {
        AgentEvent::FileTransferComplete {
            request_id: completed_request,
            transfer_id: completed_transfer,
            total_bytes: completed_bytes,
            sha256: completed_sha,
            ..
        } if completed_request == request_id && completed_transfer == transfer_id => {
            if completed_bytes != total_bytes || completed_sha != sha256 {
                bail!("remote upload completion did not match the transmitted bytes");
            }
            Ok((completed_bytes, sha256))
        }
        AgentEvent::Error { code, message, .. } => {
            bail!("remote upload failed ({code}): {message}")
        }
        other => bail!("unexpected upload completion response: {other:?}"),
    }
}

pub async fn download_file(
    registry: &Registry,
    runtime_name: &str,
    remote_path: &str,
    local_path: &Path,
    requested_chunk_bytes: usize,
) -> Result<(u64, String)> {
    let profile = registry.runtime_by_name(runtime_name)?;
    let (mut socket, runtime, _ssh_tunnel) = connect_profile(registry, &profile).await?;
    ensure_file_transfer_capability(&runtime)?;
    let remote = remote_path;
    if remote.trim().is_empty() {
        bail!("remote path cannot be empty");
    }

    let request_id = Uuid::now_v7();
    send_request(
        &mut socket,
        &AgentRequest::FileDownloadStart {
            request_id,
            path: remote.to_owned(),
            chunk_bytes: requested_chunk_bytes.clamp(1, MAX_FILE_CHUNK_BYTES),
        },
    )
    .await?;

    let (transfer_id, total_bytes, chunk_bytes, mode, snapshot) =
        match next_file_event(&mut socket).await? {
            AgentEvent::FileTransferReady {
                request_id: ready_request,
                transfer_id,
                total_bytes,
                chunk_bytes,
                mode,
                snapshot,
            } if ready_request == request_id => {
                if total_bytes > MAX_FILE_BYTES
                    || chunk_bytes == 0
                    || chunk_bytes > MAX_FILE_CHUNK_BYTES
                {
                    bail!("agent returned invalid download transfer metadata");
                }
                (transfer_id, total_bytes, chunk_bytes, mode, snapshot)
            }
            AgentEvent::Error { code, message, .. } => {
                bail!("remote download rejected ({code}): {message}")
            }
            other => bail!("unexpected download-ready response: {other:?}"),
        };

    let mut destination = LocalTempFile::create(local_path)?;
    let mut hasher = Sha256::new();
    let mut received = 0_u64;
    while received < total_bytes {
        match next_wire_message(&mut socket).await? {
            Message::Binary(bytes) => {
                let bytes = bytes.as_ref();
                if bytes.is_empty()
                    || bytes.len() > chunk_bytes
                    || received.saturating_add(bytes.len() as u64) > total_bytes
                {
                    bail!("remote download sent an invalid or oversized chunk");
                }
                destination.file_mut()?.write_all(bytes)?;
                hasher.update(bytes);
                received += bytes.len() as u64;
            }
            Message::Text(text) => {
                let event: AgentEvent =
                    serde_json::from_str(&text).context("invalid event during remote download")?;
                match event {
                    AgentEvent::Error { code, message, .. } => {
                        bail!("remote download failed ({code}): {message}");
                    }
                    other => bail!("unexpected event before all download bytes arrived: {other:?}"),
                }
            }
            _ => bail!("unexpected WebSocket message during remote download"),
        }
    }

    let local_sha256 = hex_digest(&hasher.finalize());
    match next_file_event(&mut socket).await? {
        AgentEvent::FileTransferComplete {
            request_id: completed_request,
            transfer_id: completed_transfer,
            total_bytes: completed_bytes,
            sha256,
            mode: completed_mode,
            snapshot: completed_snapshot,
        } if completed_request == request_id && completed_transfer == transfer_id => {
            if completed_bytes != total_bytes
                || sha256 != local_sha256
                || completed_mode != mode
                || completed_snapshot != snapshot
            {
                bail!("download completion metadata or SHA-256 did not match the received chunks");
            }
            destination.commit(mode)?;
            Ok((received, local_sha256))
        }
        AgentEvent::Error { code, message, .. } => {
            bail!("remote download failed ({code}): {message}")
        }
        other => bail!("unexpected download completion response: {other:?}"),
    }
}

fn ensure_file_transfer_capability(runtime: &RuntimeInfo) -> Result<()> {
    if !runtime
        .capabilities
        .iter()
        .any(|capability| capability == "file_transfer")
    {
        bail!(
            "runtime agent does not advertise file_transfer; update the remote rterm-agent first"
        );
    }
    Ok(())
}

struct LocalTempFile {
    target: PathBuf,
    temporary: PathBuf,
    file: Option<File>,
    committed: bool,
}

impl LocalTempFile {
    fn create(path: &Path) -> Result<Self> {
        let candidate = if path.is_absolute() {
            path.to_path_buf()
        } else {
            std::env::current_dir()?.join(path)
        };
        let name = candidate
            .file_name()
            .context("local destination must name a file")?;
        let parent = candidate
            .parent()
            .context("local destination has no parent")?;
        let parent = fs::canonicalize(parent).with_context(|| {
            format!(
                "local destination directory does not exist: {}",
                parent.display()
            )
        })?;
        if !parent.is_dir() {
            bail!("local destination parent is not a directory");
        }
        let target = parent.join(name);
        match fs::symlink_metadata(&target) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                bail!("refusing to replace a local symbolic link")
            }
            Ok(metadata) if !metadata.is_file() => {
                bail!("local destination must be a regular file")
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let temporary = parent.join(format!(".rterm-download-{}.part", Uuid::now_v7()));
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
            .with_context(|| {
                format!(
                    "could not create local download temporary file {}",
                    temporary.display()
                )
            })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if let Err(error) = file.set_permissions(fs::Permissions::from_mode(0o600)) {
                drop(file);
                let _ = fs::remove_file(&temporary);
                return Err(error.into());
            }
        }
        Ok(Self {
            target,
            temporary,
            file: Some(file),
            committed: false,
        })
    }

    fn file_mut(&mut self) -> Result<&mut File> {
        self.file
            .as_mut()
            .context("local download temporary file is unavailable")
    }

    fn commit(mut self, mode: u32) -> Result<()> {
        if mode > 0o777 {
            bail!("remote file returned unsafe permission bits");
        }
        let file = self
            .file
            .take()
            .context("local download temporary file is unavailable")?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(fs::Permissions::from_mode(mode))?;
        }
        file.sync_all()?;
        drop(file);
        replace_local_file(&self.temporary, &self.target)?;
        self.committed = true;
        Ok(())
    }
}

impl Drop for LocalTempFile {
    fn drop(&mut self) {
        if !self.committed {
            self.file.take();
            let _ = fs::remove_file(&self.temporary);
        }
    }
}

fn metadata_snapshot(metadata: &fs::Metadata) -> String {
    let modified_ns = metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|duration| duration.as_nanos())
        .unwrap_or_default();
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        format!(
            "{}:{}:{}:{}",
            metadata.dev(),
            metadata.ino(),
            metadata.len(),
            modified_ns
        )
    }
    #[cfg(not(unix))]
    {
        format!("{}:{}", metadata.len(), modified_ns)
    }
}

fn hex_digest(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output
}

#[cfg(unix)]
fn replace_local_file(source: &Path, destination: &Path) -> Result<()> {
    fs::rename(source, destination).with_context(|| {
        format!(
            "could not atomically replace local file {}",
            destination.display()
        )
    })
}

#[cfg(windows)]
fn replace_local_file(source: &Path, destination: &Path) -> Result<()> {
    use std::os::windows::ffi::OsStrExt;
    #[link(name = "Kernel32")]
    unsafe extern "system" {
        fn MoveFileExW(existing: *const u16, new: *const u16, flags: u32) -> i32;
    }
    const MOVEFILE_REPLACE_EXISTING: u32 = 0x1;
    const MOVEFILE_WRITE_THROUGH: u32 = 0x8;
    let source: Vec<u16> = source.as_os_str().encode_wide().chain(Some(0)).collect();
    let destination: Vec<u16> = destination
        .as_os_str()
        .encode_wide()
        .chain(Some(0))
        .collect();
    // SAFETY: both buffers are NUL-terminated UTF-16 paths and remain alive for the call.
    let result = unsafe {
        MoveFileExW(
            source.as_ptr(),
            destination.as_ptr(),
            MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
        )
    };
    if result == 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn replace_local_file(source: &Path, destination: &Path) -> Result<()> {
    if destination.exists() {
        fs::remove_file(destination)?;
    }
    fs::rename(source, destination)?;
    Ok(())
}

pub async fn open_remote_shell(registry: &Registry, runtime_name: &str) -> Result<()> {
    require_interactive_shell_streams(io::stdin().is_terminal(), io::stdout().is_terminal())?;

    match client_terminal_process() {
        Some((pid, process_name)) => {
            eprintln!("Local console shell PID: {pid} ({process_name})")
        }
        None => {
            eprintln!(
                "Local console shell PID: unavailable (no attached interactive shell process could be verified)"
            )
        }
    }

    let profile = registry.runtime_by_name(runtime_name)?;
    let (mut socket, runtime, ssh_tunnel) = connect_profile(registry, &profile).await?;
    if !runtime
        .capabilities
        .iter()
        .any(|capability| capability == "connection_owned_shells")
    {
        bail!(
            "runtime agent {} does not support connection-owned shells; restart its runtime notebook with the v0.4.0 agent",
            profile.name
        );
    }

    let (cols, rows) = terminal::size().unwrap_or((120, 32));
    let request_id = Uuid::now_v7();
    let name = format!("rterm-{}", Uuid::now_v7().simple());
    send_request(
        &mut socket,
        &AgentRequest::CreateTerminal {
            request_id,
            name,
            ephemeral: true,
            shell: None,
            cwd: None,
            cols,
            rows,
        },
    )
    .await?;

    let terminal = match next_event(&mut socket).await? {
        AgentEvent::TerminalCreated { terminal } => terminal,
        AgentEvent::Error { code, message, .. } => {
            bail!("remote shell creation failed ({code}): {message}")
        }
        other => bail!("unexpected remote shell creation response: {other:?}"),
    };
    ensure_same_runtime(runtime.runtime_instance_id, terminal.runtime_instance_id)?;

    attach_connected_terminal(
        registry,
        profile.clone(),
        socket,
        ssh_tunnel,
        terminal.terminal_id,
        0,
        &format!("{} remote shell", profile.name),
    )
    .await
}

fn require_interactive_shell_streams(
    stdin_is_terminal: bool,
    stdout_is_terminal: bool,
) -> Result<()> {
    if !stdin_is_terminal {
        bail!(
            "remote shell requires interactive stdin attached to a terminal (pipes and redirection are not supported)"
        );
    }
    if !stdout_is_terminal {
        bail!(
            "remote shell requires interactive stdout attached to a terminal (pipes and redirection are not supported)"
        );
    }
    Ok(())
}

async fn attach_connected_terminal(
    registry: &Registry,
    profile: RuntimeProfile,
    mut socket: AgentSocket,
    _ssh_tunnel: Option<SshTunnel>,
    terminal_id: Uuid,
    after_seq: u64,
    terminal_label: &str,
) -> Result<()> {
    send_request(
        &mut socket,
        &AgentRequest::Attach {
            terminal_id,
            after_seq,
        },
    )
    .await?;

    struct RawModeGuard;
    impl Drop for RawModeGuard {
        fn drop(&mut self) {
            let _ = disable_raw_mode();
        }
    }
    enable_raw_mode().context("could not enable raw terminal mode")?;
    let _raw = RawModeGuard;

    eprintln!("Opening {terminal_label} in this terminal. Press Ctrl+] to close it.");
    let (mut writer, mut reader) = socket.split();
    let (key_tx, mut key_rx) = mpsc::channel::<Option<Vec<u8>>>(32);
    let (resize_tx, mut resize_rx) = mpsc::channel::<(u16, u16)>(8);
    let stop_keyboard = Arc::new(AtomicBool::new(false));
    struct KeyboardReaderStop(Arc<AtomicBool>);
    impl Drop for KeyboardReaderStop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }
    let _keyboard_reader_stop = KeyboardReaderStop(Arc::clone(&stop_keyboard));
    let keyboard_stop_signal = Arc::clone(&stop_keyboard);

    let keyboard_reader = thread::Builder::new()
        .name("rterm-keyboard".into())
        .spawn(move || {
            while !keyboard_stop_signal.load(Ordering::Acquire) {
                match event::poll(Duration::from_millis(100)) {
                    Ok(true) => match event::read() {
                        Ok(Event::Key(key)) => {
                            if is_detach_key(key) {
                                let _ = key_tx.blocking_send(None);
                                break;
                            }
                            if let Some(bytes) = key_to_bytes(key)
                                && key_tx.blocking_send(Some(bytes)).is_err()
                            {
                                break;
                            }
                        }
                        Ok(Event::Resize(cols, rows)) => {
                            let _ = resize_tx.blocking_send((cols, rows));
                        }
                        Ok(_) => {}
                        Err(_) => break,
                    },
                    Ok(false) => {}
                    Err(_) => break,
                }
            }
        })
        .context("could not start keyboard reader")?;

    let session_result: Result<()> = async {
        let mut lease_heartbeat = tokio::time::interval(Duration::from_secs(60 * 60));
        let mut status_poll = tokio::time::interval(Duration::from_millis(750));
        loop {
        tokio::select! {
            _ = lease_heartbeat.tick() => {
                registry.renew_runtime_lease(profile.profile_id)?;
            }
            _ = status_poll.tick() => {
                send_ws_request(&mut writer, &AgentRequest::Status { terminal_id }).await?;
            }
            message = reader.next() => {
                let message = match message {
                    Some(Ok(message)) => message,
                    Some(Err(error)) => return Err(error.into()),
                    None => bail!("agent disconnected while remote shell was open"),
                };
                match message {
                    Message::Text(text) => {
                        let event: AgentEvent = serde_json::from_str(&text).context("invalid agent event")?;
                        match event {
                            AgentEvent::Output { terminal_id: output_id, frame } if output_id == terminal_id => {
                                display_frame(&frame)?;
                            }
                            AgentEvent::OutputGap { requested_after_seq, oldest_available_seq, .. } => {
                                let mut stderr = io::stderr().lock();
                                writeln!(stderr, "\r\n[output gap: requested after {requested_after_seq}, oldest available {oldest_available_seq}]")?;
                                stderr.flush()?;
                            }
                            AgentEvent::TerminalStatus { terminal } => {
                                if matches!(terminal.status, TerminalStatus::Exited | TerminalStatus::Closed | TerminalStatus::Failed | TerminalStatus::Lost) {
                                    send_ws_request(&mut writer, &AgentRequest::Close { terminal_id }).await?;
                                    break;
                                }
                            }
                            AgentEvent::Error { code, message, .. } => {
                                return Err(anyhow!("agent error ({code}): {message}"));
                            }
                            _ => {}
                        }
                    }
                    Message::Close(_) => bail!("agent closed the remote shell connection"),
                    Message::Ping(payload) => {
                        writer.send(Message::Pong(payload)).await?;
                    }
                    Message::Binary(_) | Message::Pong(_) | Message::Frame(_) => {}
                }
            }
            input = key_rx.recv() => {
                match input {
                    Some(Some(bytes)) => {
                        let request = AgentRequest::Input {
                            terminal_id,
                            request_id: Uuid::now_v7(),
                            data_b64: B64.encode(bytes),
                        };
                        send_ws_request(&mut writer, &request).await?;
                    }
                    Some(None) | None => {
                        send_ws_request(&mut writer, &AgentRequest::Close { terminal_id }).await?;
                        break;
                    }
                }
            }
            resize = resize_rx.recv() => {
                if let Some((cols, rows)) = resize {
                    send_ws_request(&mut writer, &AgentRequest::Resize { terminal_id, cols, rows }).await?;
                }
            }
        }
        }
        Ok(())
    }
    .await;

    // Stop the blocking console-reader thread on every path. Drop the receivers
    // before joining so a thread blocked on a full channel can always unwind.
    stop_keyboard.store(true, Ordering::Release);
    drop(key_rx);
    drop(resize_rx);
    keyboard_reader
        .join()
        .map_err(|_| anyhow!("keyboard reader thread panicked"))?;

    session_result?;

    eprintln!("\r\nRemote shell closed.");
    Ok(())
}

#[cfg(windows)]
#[derive(Debug, Clone, PartialEq, Eq)]
struct ProcessSnapshot {
    process_id: u32,
    parent_process_id: u32,
    executable: String,
}

#[cfg(windows)]
fn is_interactive_shell(executable: &str) -> bool {
    let name = executable.to_ascii_lowercase();
    matches!(
        name.as_str(),
        "powershell.exe" | "pwsh.exe" | "cmd.exe" | "bash.exe" | "sh.exe"
    )
}

#[cfg(windows)]
fn resolve_client_console_shell(
    current_pid: u32,
    console_process_ids: &[u32],
    processes: &[ProcessSnapshot],
) -> Option<(u32, String)> {
    // A PID is meaningful here only if Windows confirms it is attached to
    // the exact console inherited by this Rterm process.
    if !console_process_ids.contains(&current_pid) {
        return None;
    }

    let mut current = current_pid;
    let mut visited = vec![current_pid];
    for _ in 0..32 {
        let process = processes.iter().find(|item| item.process_id == current)?;
        let parent_pid = process.parent_process_id;
        if parent_pid == 0 || visited.contains(&parent_pid) {
            return None;
        }
        visited.push(parent_pid);

        let parent = processes
            .iter()
            .find(|item| item.process_id == parent_pid)?;
        if console_process_ids.contains(&parent_pid) && is_interactive_shell(&parent.executable) {
            return Some((parent.process_id, parent.executable.clone()));
        }
        current = parent_pid;
    }
    None
}

#[cfg(windows)]
fn client_terminal_process() -> Option<(u32, String)> {
    use std::{
        ffi::c_void,
        mem::{size_of, zeroed},
    };

    type Handle = *mut c_void;
    const TH32CS_SNAPPROCESS: u32 = 0x0000_0002;
    const INVALID_HANDLE_VALUE: Handle = -1isize as Handle;

    #[repr(C)]
    struct ProcessEntry32W {
        size: u32,
        usage: u32,
        process_id: u32,
        default_heap_id: usize,
        module_id: u32,
        threads: u32,
        parent_process_id: u32,
        base_priority: i32,
        flags: u32,
        exe_file: [u16; 260],
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetConsoleProcessList(process_list: *mut u32, process_count: u32) -> u32;
        fn CreateToolhelp32Snapshot(flags: u32, process_id: u32) -> Handle;
        fn Process32FirstW(snapshot: Handle, entry: *mut ProcessEntry32W) -> i32;
        fn Process32NextW(snapshot: Handle, entry: *mut ProcessEntry32W) -> i32;
        fn CloseHandle(handle: Handle) -> i32;
    }

    // GetConsoleProcessList is authoritative for console membership. Retry
    // if another process attaches between the count and fill calls.
    // The API requires a non-null buffer and a positive element count.
    // A larger required count is returned when the current buffer is too small.
    let mut capacity = 16_usize;
    let console_process_ids = (0..3).find_map(|_| {
        let mut ids = vec![0_u32; capacity];
        let actual = unsafe { GetConsoleProcessList(ids.as_mut_ptr(), ids.len() as u32) };
        if actual == 0 {
            return None;
        }
        if actual as usize > ids.len() {
            capacity = actual as usize;
            return None;
        }
        ids.truncate(actual as usize);
        Some(ids)
    })?;
    let current_pid = std::process::id();
    if !console_process_ids.contains(&current_pid) {
        return None;
    }

    let snapshot = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0) };
    if snapshot == INVALID_HANDLE_VALUE {
        return None;
    }

    let mut processes = Vec::new();
    let mut entry: ProcessEntry32W = unsafe { zeroed() };
    entry.size = size_of::<ProcessEntry32W>() as u32;
    let mut has_entry = unsafe { Process32FirstW(snapshot, &mut entry) } != 0;
    while has_entry {
        let end = entry
            .exe_file
            .iter()
            .position(|unit| *unit == 0)
            .unwrap_or(entry.exe_file.len());
        processes.push(ProcessSnapshot {
            process_id: entry.process_id,
            parent_process_id: entry.parent_process_id,
            executable: String::from_utf16_lossy(&entry.exe_file[..end]),
        });
        has_entry = unsafe { Process32NextW(snapshot, &mut entry) } != 0;
    }
    unsafe { CloseHandle(snapshot) };
    resolve_client_console_shell(current_pid, &console_process_ids, &processes)
}

#[cfg(unix)]
fn client_terminal_process() -> Option<(u32, String)> {
    unsafe extern "C" {
        fn getppid() -> i32;
    }
    let parent_pid = unsafe { getppid() };
    (parent_pid > 0).then(|| (parent_pid as u32, "parent process".to_owned()))
}

#[cfg(not(any(unix, windows)))]
fn client_terminal_process() -> Option<(u32, String)> {
    None
}

async fn send_ws_request<S>(
    writer: &mut futures_util::stream::SplitSink<WebSocketStream<S>, Message>,
    request: &AgentRequest,
) -> Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    writer
        .send(Message::Text(serde_json::to_string(request)?.into()))
        .await
        .context("could not send terminal input")
}

fn display_frame(frame: &OutputFrame) -> Result<()> {
    let bytes = B64
        .decode(&frame.data_b64)
        .context("agent output is not valid base64")?;
    let mut stdout = io::stdout().lock();
    stdout.write_all(&bytes)?;
    stdout.flush()?;
    Ok(())
}

fn ensure_same_runtime(expected: Uuid, actual: Uuid) -> Result<()> {
    if expected != actual {
        bail!(
            "runtime instance changed (expected {expected}, connected to {actual}); this terminal belongs to the old instance and is lost"
        );
    }
    Ok(())
}

fn is_detach_key(key: KeyEvent) -> bool {
    key.code == KeyCode::Char(']') && key.modifiers.contains(KeyModifiers::CONTROL)
}

fn key_to_bytes(key: KeyEvent) -> Option<Vec<u8>> {
    if key.kind == crossterm::event::KeyEventKind::Release {
        return None;
    }
    match key.code {
        KeyCode::Char(character) if key.modifiers.contains(KeyModifiers::CONTROL) => {
            if character.is_ascii() {
                Some(vec![(character as u8) & 0x1f])
            } else {
                None
            }
        }
        KeyCode::Char(character) => {
            let mut bytes = [0_u8; 4];
            Some(character.encode_utf8(&mut bytes).as_bytes().to_vec())
        }
        KeyCode::Enter => Some(vec![b'\r']),
        KeyCode::Backspace => Some(vec![0x7f]),
        KeyCode::Tab => Some(vec![b'\t']),
        KeyCode::Esc => Some(vec![0x1b]),
        KeyCode::Up => Some(b"\x1b[A".to_vec()),
        KeyCode::Down => Some(b"\x1b[B".to_vec()),
        KeyCode::Right => Some(b"\x1b[C".to_vec()),
        KeyCode::Left => Some(b"\x1b[D".to_vec()),
        KeyCode::Home => Some(b"\x1b[H".to_vec()),
        KeyCode::End => Some(b"\x1b[F".to_vec()),
        KeyCode::PageUp => Some(b"\x1b[5~".to_vec()),
        KeyCode::PageDown => Some(b"\x1b[6~".to_vec()),
        KeyCode::Delete => Some(b"\x1b[3~".to_vec()),
        KeyCode::Insert => Some(b"\x1b[2~".to_vec()),
        _ => None,
    }
}

#[cfg(test)]
mod file_transfer_destination_tests {
    use super::*;
    use std::fs;

    fn temp_dir() -> PathBuf {
        let path = std::env::temp_dir().join(format!("rterm-local-download-{}", Uuid::now_v7()));
        fs::create_dir_all(&path).expect("create test directory");
        path
    }

    #[test]
    fn interrupted_download_does_not_replace_existing_destination() {
        let root = temp_dir();
        let target = root.join("result.bin");
        fs::write(&target, b"existing-good-file").expect("create existing destination");
        {
            let mut temp = LocalTempFile::create(&target).expect("create local temp download");
            temp.file_mut()
                .expect("temp file")
                .write_all(b"partial-new-file")
                .unwrap();
        }
        assert_eq!(fs::read(&target).unwrap(), b"existing-good-file");
        assert_eq!(
            fs::read_dir(&root).unwrap().count(),
            1,
            "aborted temporary file must be removed"
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn verified_download_atomically_replaces_destination() {
        let root = temp_dir();
        let target = root.join("result.bin");
        fs::write(&target, b"old").expect("create existing destination");
        {
            let mut temp = LocalTempFile::create(&target).expect("create local temp download");
            temp.file_mut()
                .expect("temp file")
                .write_all(b"verified-new-content")
                .unwrap();
            temp.commit(0o640).expect("commit validated download");
        }
        assert_eq!(fs::read(&target).unwrap(), b"verified-new-content");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&target).unwrap().permissions().mode() & 0o777,
                0o640
            );
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn local_download_refuses_symlink_destination() {
        use std::os::unix::fs::symlink;
        let root = temp_dir();
        let target = root.join("target");
        let link = root.join("link");
        fs::write(&target, b"keep").unwrap();
        symlink(&target, &link).unwrap();
        assert!(LocalTempFile::create(&link).is_err());
        assert_eq!(fs::read(&target).unwrap(), b"keep");
        fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
mod connection_auth_tests {
    use super::*;

    #[test]
    fn anonymous_colab_request_has_no_authorization_header() {
        let mut headers = HeaderMap::new();
        headers.insert(
            AUTHORIZATION,
            HeaderValue::from_static("Bearer should-not-survive"),
        );
        set_authorization_header(&mut headers, None).expect("apply anonymous policy");
        assert!(!headers.contains_key(AUTHORIZATION));
    }

    #[test]
    fn authenticated_request_keeps_bearer_authorization() {
        let mut headers = HeaderMap::new();
        set_authorization_header(&mut headers, Some("test-token-0123456789abcdef"))
            .expect("apply bearer policy");
        assert_eq!(
            headers.get(AUTHORIZATION).unwrap(),
            "Bearer test-token-0123456789abcdef"
        );
    }
}

#[cfg(all(test, windows))]
mod windows_console_process_tests {
    use super::{ProcessSnapshot, resolve_client_console_shell};

    fn process(process_id: u32, parent_process_id: u32, executable: &str) -> ProcessSnapshot {
        ProcessSnapshot {
            process_id,
            parent_process_id,
            executable: executable.to_owned(),
        }
    }

    #[test]
    fn selects_the_nearest_ancestor_confirmed_on_the_current_console() {
        let processes = [
            process(4000, 3000, "rterm.exe"),
            process(3000, 2000, "cmd.exe"),
            process(2000, 1000, "pwsh.exe"),
            process(1000, 500, "WindowsTerminal.exe"),
        ];
        assert_eq!(
            resolve_client_console_shell(4000, &[4000, 3000, 2000, 1500], &processes),
            Some((3000, "cmd.exe".to_owned()))
        );
    }

    #[test]
    fn skips_a_wrapper_that_is_not_attached_to_the_current_console() {
        let processes = [
            process(4000, 3000, "rterm.exe"),
            process(3000, 2000, "rterm-wrapper.exe"),
            process(2000, 1000, "powershell.exe"),
            process(1000, 500, "WindowsTerminal.exe"),
        ];
        assert_eq!(
            resolve_client_console_shell(4000, &[4000, 2000], &processes),
            Some((2000, "powershell.exe".to_owned()))
        );
    }

    #[test]
    fn refuses_to_guess_when_no_shell_ancestor_is_in_the_current_console() {
        let processes = [
            process(4000, 3000, "rterm.exe"),
            process(3000, 2000, "explorer.exe"),
            process(2000, 1000, "WindowsTerminal.exe"),
        ];
        assert_eq!(
            resolve_client_console_shell(4000, &[4000], &processes),
            None
        );
    }

    #[test]
    fn refuses_resolution_when_rterm_itself_is_not_on_a_console() {
        let processes = [
            process(4000, 3000, "rterm.exe"),
            process(3000, 2000, "pwsh.exe"),
        ];
        assert_eq!(
            resolve_client_console_shell(4000, &[3000], &processes),
            None
        );
    }
}

#[cfg(test)]
mod keyboard_detach_tests {
    use super::is_detach_key;
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

    #[test]
    fn ctrl_right_bracket_closes_the_remote_shell() {
        assert!(is_detach_key(KeyEvent::new(
            KeyCode::Char(']'),
            KeyModifiers::CONTROL,
        )));
    }

    #[test]
    fn plain_right_bracket_does_not_close_the_remote_shell() {
        assert!(!is_detach_key(KeyEvent::new(
            KeyCode::Char(']'),
            KeyModifiers::NONE,
        )));
    }

    #[test]
    fn other_control_keys_do_not_close_the_remote_shell() {
        assert!(!is_detach_key(KeyEvent::new(
            KeyCode::Char('c'),
            KeyModifiers::CONTROL,
        )));
    }
}

#[cfg(test)]
mod remote_shell_tty_precondition_tests {
    use super::require_interactive_shell_streams;

    #[test]
    fn accepts_interactive_stdin_and_stdout() {
        assert!(require_interactive_shell_streams(true, true).is_ok());
    }

    #[test]
    fn rejects_redirected_stdin_before_starting_remote_shell() {
        let error = require_interactive_shell_streams(false, true).unwrap_err();
        assert!(error.to_string().contains("interactive stdin"));
    }

    #[test]
    fn rejects_redirected_stdout_before_starting_remote_shell() {
        let error = require_interactive_shell_streams(true, false).unwrap_err();
        assert!(error.to_string().contains("interactive stdout"));
    }
}
