use anyhow::{Context, Result, anyhow, bail};
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use portable_pty::{CommandBuilder, MasterPty, PtySize, native_pty_system};
use rterm_protocol::{
    OutputFrame, PROTOCOL_VERSION, RuntimeInfo, TerminalInfo, TerminalStatus, unix_time_ms,
};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, VecDeque},
    io::{Read, Write},
    path::PathBuf,
    sync::{Arc, Mutex, Weak},
    thread,
};
use tokio::sync::{Mutex as AsyncMutex, RwLock, broadcast};
use uuid::Uuid;

mod files;
mod server;
pub use files::{
    DownloadSession, MAX_FILE_BYTES, MAX_FILE_CHUNK_BYTES, TransferComplete, TransferReady,
    UploadSession,
};
pub use server::{ServerLimits, serve, serve_anonymous_with_limits, serve_with_limits};

const INPUT_DEDUP_LIMIT: usize = 1024;
const MAX_OUTPUT_FRAME_BYTES: usize = 8 * 1024;

#[derive(Clone)]
pub struct TerminalManager {
    inner: Arc<ManagerInner>,
}

struct ManagerInner {
    runtime: RuntimeInfo,
    sessions: RwLock<HashMap<Uuid, Arc<TerminalSession>>>,
    name_gate: AsyncMutex<()>,
    max_output_bytes: usize,
    max_total_output_bytes: usize,
    max_sessions: usize,
}

pub struct TerminalSession {
    info: Mutex<TerminalInfo>,
    master: Mutex<Option<Box<dyn MasterPty + Send>>>,
    writer: Mutex<Option<Box<dyn Write + Send>>>,
    child: Mutex<Box<dyn portable_pty::Child + Send>>,
    reader_thread: Mutex<Option<thread::JoinHandle<()>>>,
    output: Mutex<OutputBuffer>,
    output_tx: broadcast::Sender<OutputFrame>,
    input_dedup: Mutex<InputDedup>,
}

#[derive(Debug)]
struct RetainedFrame {
    frame: OutputFrame,
    payload_bytes: usize,
}

#[derive(Debug)]
struct OutputBuffer {
    max_bytes: usize,
    used_bytes: usize,
    next_sequence: u64,
    frames: VecDeque<RetainedFrame>,
}

#[derive(Debug)]
struct InputDedup {
    entries: HashMap<Uuid, ([u8; 32], usize)>,
    order: VecDeque<Uuid>,
}

#[derive(Debug, Clone)]
pub struct OutputSnapshot {
    pub frames: Vec<OutputFrame>,
    pub next_sequence: u64,
    pub oldest_sequence: u64,
    pub gap: bool,
}

impl OutputBuffer {
    fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes: max_bytes.max(1),
            used_bytes: 0,
            next_sequence: 1,
            frames: VecDeque::new(),
        }
    }

    fn push(&mut self, bytes: &[u8]) -> Vec<OutputFrame> {
        // Split large PTY reads into complete frames. Never trim bytes inside a frame:
        // loss is represented only by whole-frame eviction and the sequence gap.
        let mut emitted = Vec::new();
        // Keep one base64-encoded Output event below the minimum 16 KiB
        // outbound budget, including JSON metadata and terminal identifiers.
        for data in bytes.chunks(self.max_bytes.min(MAX_OUTPUT_FRAME_BYTES)) {
            let frame = OutputFrame {
                sequence: self.next_sequence,
                data_b64: B64.encode(data),
            };
            self.next_sequence = self.next_sequence.saturating_add(1);
            self.used_bytes = self.used_bytes.saturating_add(data.len());
            self.frames.push_back(RetainedFrame {
                frame: frame.clone(),
                payload_bytes: data.len(),
            });

            while self.used_bytes > self.max_bytes {
                if let Some(oldest) = self.frames.pop_front() {
                    self.used_bytes = self.used_bytes.saturating_sub(oldest.payload_bytes);
                } else {
                    self.used_bytes = 0;
                    break;
                }
            }
            emitted.push(frame);
        }
        emitted
    }

    fn after(&self, after_sequence: u64, max_frames: usize) -> OutputSnapshot {
        let oldest = self
            .frames
            .front()
            .map(|frame| frame.frame.sequence)
            .unwrap_or(self.next_sequence);
        let gap = after_sequence < oldest.saturating_sub(1);
        let frames = self
            .frames
            .iter()
            .filter(|frame| frame.frame.sequence > after_sequence)
            .take(max_frames.max(1))
            .map(|frame| frame.frame.clone())
            .collect();

        OutputSnapshot {
            frames,
            next_sequence: self.next_sequence,
            oldest_sequence: oldest,
            gap,
        }
    }
}

impl InputDedup {
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    fn find(&self, request_id: Uuid, digest: [u8; 32]) -> Result<Option<usize>> {
        match self.entries.get(&request_id) {
            Some((existing, accepted)) if existing == &digest => Ok(Some(*accepted)),
            Some(_) => bail!("input request ID was reused with different bytes"),
            None => Ok(None),
        }
    }

    fn remember(&mut self, request_id: Uuid, digest: [u8; 32], accepted: usize) {
        self.entries.insert(request_id, (digest, accepted));
        self.order.push_back(request_id);
        while self.order.len() > INPUT_DEDUP_LIMIT {
            if let Some(oldest) = self.order.pop_front() {
                self.entries.remove(&oldest);
            }
        }
    }
}

impl TerminalManager {
    pub fn new(
        hostname: String,
        os: String,
        architecture: String,
        max_output_bytes: usize,
        max_sessions: usize,
    ) -> Self {
        let session_limit = max_sessions.clamp(1, 256);
        let legacy_per_terminal_bytes = max_output_bytes.max(1024);
        let legacy_total_budget = legacy_per_terminal_bytes.saturating_mul(session_limit);
        Self::with_output_budget(
            hostname,
            os,
            architecture,
            legacy_per_terminal_bytes,
            legacy_total_budget,
            session_limit,
        )
    }

    /// Construct a manager with a runtime-wide retained PTY payload budget.
    ///
    /// The total budget is partitioned evenly across the configured maximum
    /// session count. This makes the aggregate ring-buffer ceiling deterministic
    /// without introducing cross-session eviction locks. Unused shares are not
    /// borrowed by other sessions.
    pub fn with_output_budget(
        hostname: String,
        os: String,
        architecture: String,
        max_output_bytes: usize,
        max_total_output_bytes: usize,
        max_sessions: usize,
    ) -> Self {
        let max_sessions = max_sessions.clamp(1, 256);
        let max_total_output_bytes = max_total_output_bytes.max(max_sessions);
        let per_session_share = (max_total_output_bytes / max_sessions).max(1);
        let max_output_bytes = max_output_bytes.max(1).min(per_session_share);

        Self {
            inner: Arc::new(ManagerInner {
                runtime: RuntimeInfo {
                    runtime_instance_id: Uuid::now_v7(),
                    agent_version: env!("CARGO_PKG_VERSION").to_owned(),
                    protocol_version: PROTOCOL_VERSION,
                    hostname,
                    os,
                    architecture,
                    capabilities: vec![
                        "pty".to_owned(),
                        "multi_terminal".to_owned(),
                        "output_replay".to_owned(),
                        "input_ack".to_owned(),
                        "resize".to_owned(),
                        "file_transfer".to_owned(),
                        "connection_owned_shells".to_owned(),
                    ],
                },
                sessions: RwLock::new(HashMap::new()),
                name_gate: AsyncMutex::new(()),
                max_output_bytes,
                max_total_output_bytes,
                max_sessions,
            }),
        }
    }

    /// Effective (per-terminal, runtime-total) retained PTY payload limits.
    pub fn output_budget_limits(&self) -> (usize, usize) {
        (
            self.inner.max_output_bytes,
            self.inner.max_total_output_bytes,
        )
    }

    pub fn runtime_info(&self) -> RuntimeInfo {
        self.inner.runtime.clone()
    }

    pub async fn create_terminal(
        &self,
        name: String,
        shell: Option<String>,
        cwd: Option<String>,
        cols: u16,
        rows: u16,
    ) -> Result<TerminalInfo> {
        let _name_guard = self.inner.name_gate.lock().await;
        validate_name(&name)?;

        {
            let sessions = self.inner.sessions.read().await;
            if sessions.len() >= self.inner.max_sessions {
                bail!("agent terminal limit reached ({})", self.inner.max_sessions);
            }
            if sessions
                .values()
                .any(|session| session.info().name.eq_ignore_ascii_case(&name))
            {
                bail!("terminal name already exists: {name}");
            }
        }

        let shell = shell.unwrap_or_else(default_shell);
        let cwd = cwd.map(PathBuf::from).unwrap_or_else(default_cwd);
        let cwd = cwd.canonicalize().with_context(|| {
            format!(
                "terminal working directory does not exist: {}",
                cwd.display()
            )
        })?;
        if !cwd.is_dir() {
            bail!("terminal working directory is not a directory");
        }

        let manager = self.inner.clone();
        let name_for_spawn = name.clone();
        let shell_for_spawn = shell.clone();
        let cwd_for_spawn = cwd.clone();
        let size = PtySize {
            rows: rows.clamp(1, 500),
            cols: cols.clamp(1, 500),
            pixel_width: 0,
            pixel_height: 0,
        };

        let session = tokio::task::spawn_blocking(move || {
            spawn_terminal(
                manager.runtime.runtime_instance_id,
                name_for_spawn,
                shell_for_spawn,
                cwd_for_spawn,
                size,
                manager.max_output_bytes,
            )
        })
        .await
        .context("PTY spawn task failed to join")??;

        let info = session.info();
        self.inner
            .sessions
            .write()
            .await
            .insert(info.terminal_id, session);
        Ok(info)
    }

    pub async fn list_terminals(&self) -> Vec<TerminalInfo> {
        let sessions = self.inner.sessions.read().await;
        let mut terminals: Vec<_> = sessions.values().map(|s| s.info()).collect();
        terminals.sort_by(|a, b| {
            a.name
                .to_lowercase()
                .cmp(&b.name.to_lowercase())
                .then_with(|| a.terminal_id.cmp(&b.terminal_id))
        });
        terminals
    }

    pub async fn get_terminal(&self, terminal_id: Uuid) -> Result<Arc<TerminalSession>> {
        self.inner
            .sessions
            .read()
            .await
            .get(&terminal_id)
            .cloned()
            .ok_or_else(|| anyhow!("terminal not found: {terminal_id}"))
    }

    pub async fn close_terminal(&self, terminal_id: Uuid) -> Result<()> {
        let session = self.get_terminal(terminal_id).await?;
        let close_session = Arc::clone(&session);
        let close_result = tokio::task::spawn_blocking(move || close_session.close())
            .await
            .map_err(|error| anyhow!("PTY termination worker failed: {error}"))?;
        // Remove the terminal even if termination reported an error. The last
        // session reference then drops the child handle and retries best-effort cleanup.
        self.inner.sessions.write().await.remove(&terminal_id);
        close_result
    }

    pub async fn shutdown(&self) -> usize {
        let sessions: Vec<_> = self.inner.sessions.read().await.values().cloned().collect();
        let close_tasks = sessions
            .iter()
            .cloned()
            .map(|session| tokio::task::spawn_blocking(move || session.close()))
            .collect::<Vec<_>>();
        for task in close_tasks {
            let _ = task.await;
        }
        self.inner.sessions.write().await.clear();
        sessions.len()
    }
}

impl Drop for TerminalSession {
    fn drop(&mut self) {
        if let Ok(child) = self.child.get_mut() {
            let _ = child.kill();
        }
    }
}

impl TerminalSession {
    fn info(&self) -> TerminalInfo {
        self.info
            .lock()
            .expect("terminal info lock poisoned")
            .clone()
    }

    fn publish_output(&self, bytes: &[u8]) {
        let frames = {
            let mut output = self.output.lock().expect("output buffer lock poisoned");
            output.push(bytes)
        };
        if let Some(last) = frames.last() {
            let mut info = self.info.lock().expect("terminal info lock poisoned");
            info.last_output_seq = last.sequence;
        }
        for frame in frames {
            let _ = self.output_tx.send(frame);
        }
    }

    fn answer_cursor_position_queries(&self, count: usize) {
        if count == 0 {
            return;
        }
        if let Ok(mut writer) = self.writer.lock()
            && let Some(writer) = writer.as_mut()
        {
            for _ in 0..count {
                if writer.write_all(b"\x1b[1;1R").is_err() {
                    break;
                }
            }
            let _ = writer.flush();
        }
    }

    pub fn output_after(&self, after_sequence: u64, max_frames: usize) -> OutputSnapshot {
        self.output
            .lock()
            .expect("output buffer lock poisoned")
            .after(after_sequence, max_frames)
    }

    pub fn subscribe_output(&self) -> broadcast::Receiver<OutputFrame> {
        self.output_tx.subscribe()
    }

    pub fn write_input(&self, request_id: Uuid, bytes: &[u8]) -> Result<(usize, bool)> {
        if bytes.len() > 64 * 1024 {
            bail!("one input frame exceeds 64 KiB");
        }
        let digest: [u8; 32] = Sha256::digest(bytes).into();
        let mut dedup = self.input_dedup.lock().expect("input dedup lock poisoned");
        if let Some(accepted) = dedup.find(request_id, digest)? {
            return Ok((accepted, true));
        }
        let mut writer = self.writer.lock().expect("PTY writer lock poisoned");
        let writer = writer.as_mut().context("PTY writer is already closed")?;
        writer.write_all(bytes).context("PTY input write failed")?;
        writer.flush().context("PTY input flush failed")?;
        dedup.remember(request_id, digest, bytes.len());
        Ok((bytes.len(), false))
    }

    pub fn resize(&self, cols: u16, rows: u16) -> Result<()> {
        let mut master = self.master.lock().expect("PTY master lock poisoned");
        master
            .as_mut()
            .context("PTY master is already closed")?
            .resize(PtySize {
                rows: rows.clamp(1, 500),
                cols: cols.clamp(1, 500),
                pixel_width: 0,
                pixel_height: 0,
            })
            .context("PTY resize failed")
    }

    fn release_pty_handles_and_join_reader(&self) -> Result<()> {
        self.writer.lock().expect("PTY writer lock poisoned").take();
        self.master.lock().expect("PTY master lock poisoned").take();
        let reader = self
            .reader_thread
            .lock()
            .expect("PTY reader-thread lock poisoned")
            .take();
        if let Some(reader) = reader {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while !reader.is_finished() && std::time::Instant::now() < deadline {
                thread::sleep(std::time::Duration::from_millis(10));
            }
            if !reader.is_finished() {
                drop(reader);
                bail!("PTY output reader did not stop after its handles were closed");
            }
            reader
                .join()
                .map_err(|_| anyhow!("PTY output reader thread panicked"))?;
        }
        Ok(())
    }

    pub fn refresh_status(&self) -> Result<TerminalInfo> {
        let child_status = self
            .child
            .lock()
            .expect("PTY child lock poisoned")
            .try_wait();
        match child_status {
            Ok(Some(_)) => {
                let mut info = self.info.lock().expect("terminal info lock poisoned");
                if info.status == TerminalStatus::Running {
                    info.status = TerminalStatus::Exited;
                }
                drop(info);
                self.release_pty_handles_and_join_reader()?;
            }
            Ok(None) => {}
            Err(error) => {
                let mut info = self.info.lock().expect("terminal info lock poisoned");
                if info.status == TerminalStatus::Running {
                    info.status = TerminalStatus::Failed;
                }
                drop(info);
                self.release_pty_handles_and_join_reader()?;
                return Err(anyhow!(error).context("could not inspect terminal process status"));
            }
        }
        Ok(self.info())
    }

    pub fn close(&self) -> Result<()> {
        let process_result = {
            let mut child = self.child.lock().expect("PTY child lock poisoned");
            match child.try_wait() {
                Ok(Some(_)) => Ok(()),
                Ok(None) => {
                    let kill_error = child.kill().err().map(anyhow::Error::from);
                    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                    loop {
                        match child.try_wait() {
                            Ok(Some(_)) => break Ok(()),
                            Ok(None) if std::time::Instant::now() >= deadline => {
                                break Err(kill_error.unwrap_or_else(|| {
                                    anyhow!("terminal process did not exit within five seconds")
                                }));
                            }
                            Ok(None) => thread::sleep(std::time::Duration::from_millis(10)),
                            Err(error) => {
                                break Err(
                                    anyhow!(error).context("could not reap terminal process")
                                );
                            }
                        }
                    }
                }
                Err(error) => Err(anyhow!(error).context("could not inspect terminal process")),
            }
        };
        self.info
            .lock()
            .expect("terminal info lock poisoned")
            .status = TerminalStatus::Closed;
        let io_result = self.release_pty_handles_and_join_reader();
        process_result.and(io_result)
    }
}

fn spawn_terminal(
    runtime_instance_id: Uuid,
    name: String,
    shell: String,
    cwd: PathBuf,
    size: PtySize,
    max_output_bytes: usize,
) -> Result<Arc<TerminalSession>> {
    let pty_system = native_pty_system();
    let pair = pty_system.openpty(size).context("could not open PTY")?;

    let mut command = CommandBuilder::new(&shell);
    command.cwd(&cwd);
    if cfg!(windows) {
        let shell_name = shell.to_ascii_lowercase();
        if shell_name.contains("powershell") {
            command.arg("-NoLogo");
            command.arg("-NoExit");
        } else if shell_name.ends_with("cmd.exe") || shell_name == "cmd" {
            command.arg("/Q");
            command.arg("/K");
        }
    } else {
        command.arg("-l");
    }

    let child = pair
        .slave
        .spawn_command(command)
        .with_context(|| format!("could not start shell: {shell}"))?;
    drop(pair.slave);

    let mut reader = pair
        .master
        .try_clone_reader()
        .context("could not clone PTY reader")?;
    let writer = pair
        .master
        .take_writer()
        .context("could not take PTY writer")?;
    let terminal_id = Uuid::now_v7();
    let (output_tx, _) = broadcast::channel(256);
    let session = Arc::new(TerminalSession {
        info: Mutex::new(TerminalInfo {
            terminal_id,
            runtime_instance_id,
            name,
            shell,
            cwd: cwd.display().to_string(),
            status: TerminalStatus::Running,
            created_at_unix_ms: unix_time_ms(),
            last_output_seq: 0,
        }),
        master: Mutex::new(Some(pair.master)),
        writer: Mutex::new(Some(writer)),
        child: Mutex::new(child),
        reader_thread: Mutex::new(None),
        output: Mutex::new(OutputBuffer::new(max_output_bytes)),
        output_tx,
        input_dedup: Mutex::new(InputDedup::new()),
    });

    let output_session: Weak<TerminalSession> = Arc::downgrade(&session);
    let output_reader = thread::Builder::new()
        .name(format!("rterm-pty-read-{terminal_id}"))
        .spawn(move || {
            let mut buffer = vec![0_u8; 8192];
            let mut query_tail = Vec::with_capacity(3);
            loop {
                match reader.read(&mut buffer) {
                    Ok(0) => break,
                    Ok(count) => {
                        let Some(session) = output_session.upgrade() else {
                            break;
                        };
                        let mut probe = std::mem::take(&mut query_tail);
                        probe.extend_from_slice(&buffer[..count]);
                        let query_count = probe
                            .windows(4)
                            .filter(|window| *window == b"\x1b[6n")
                            .count();
                        session.answer_cursor_position_queries(query_count);
                        query_tail.extend_from_slice(&probe[probe.len().saturating_sub(3)..]);
                        session.publish_output(&buffer[..count]);
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(_) => break,
                }
            }
            if let Some(session) = output_session.upgrade() {
                let mut info = session.info.lock().expect("terminal info lock poisoned");
                if info.status == TerminalStatus::Running {
                    info.status = TerminalStatus::Exited;
                }
            }
        })
        .context("could not start PTY output reader")?;
    *session
        .reader_thread
        .lock()
        .expect("PTY reader-thread lock poisoned") = Some(output_reader);

    Ok(session)
}

fn validate_name(name: &str) -> Result<()> {
    let trimmed = name.trim();
    if trimmed.is_empty() || trimmed.len() > 80 || trimmed.chars().any(|c| c.is_control()) {
        bail!("terminal name must be 1-80 printable characters");
    }
    Ok(())
}

fn default_shell() -> String {
    if cfg!(windows) {
        std::env::var("COMSPEC").unwrap_or_else(|_| "powershell.exe".to_owned())
    } else {
        std::env::var("SHELL").unwrap_or_else(|_| "/bin/bash".to_owned())
    }
}

fn default_cwd() -> PathBuf {
    std::env::current_dir()
        .unwrap_or_else(|_| PathBuf::from(if cfg!(windows) { "C:\\" } else { "/" }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn output_ring_reports_gap_when_old_frames_are_evicted() {
        let mut ring = OutputBuffer::new(6);
        ring.push(b"abc");
        ring.push(b"def");
        ring.push(b"ghi");

        let snapshot = ring.after(0, 100);
        assert!(snapshot.gap);
        assert_eq!(snapshot.oldest_sequence, 2);
        assert_eq!(
            snapshot
                .frames
                .iter()
                .map(|f| f.sequence)
                .collect::<Vec<_>>(),
            vec![2, 3]
        );
    }

    #[test]
    fn output_ring_preserves_sequence_and_cursor() {
        let mut ring = OutputBuffer::new(100);
        let _ = ring.push(b"one");
        let _ = ring.push(b"two");
        let snapshot = ring.after(1, 100);
        assert!(!snapshot.gap);
        assert_eq!(snapshot.frames.len(), 1);
        assert_eq!(snapshot.frames[0].sequence, 2);
        assert_eq!(snapshot.next_sequence, 3);
    }

    #[test]
    fn oversized_pty_read_is_split_without_silent_intra_frame_truncation() {
        let mut ring = OutputBuffer::new(4);
        let emitted = ring.push(b"abcdefghijkl");
        assert_eq!(emitted.len(), 3);
        assert_eq!(
            emitted.iter().map(|f| f.sequence).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );

        let snapshot = ring.after(0, 100);
        assert!(snapshot.gap);
        assert_eq!(snapshot.oldest_sequence, 3);
        assert_eq!(snapshot.frames.len(), 1);
        assert_eq!(B64.decode(&snapshot.frames[0].data_b64).unwrap(), b"ijkl");
    }

    #[test]
    fn output_budget_partition_is_within_total_and_handles_small_values() {
        let legacy = TerminalManager::new(
            "legacy-budget-test".into(),
            "linux".into(),
            "x86_64".into(),
            1,
            4,
        );
        assert_eq!(legacy.output_budget_limits(), (1024, 4096));

        let manager = TerminalManager::with_output_budget(
            "budget-test".into(),
            "linux".into(),
            "x86_64".into(),
            64 * 1024,
            16 * 1024,
            4,
        );
        assert_eq!(manager.output_budget_limits(), (4 * 1024, 16 * 1024));
        assert!(
            manager.inner.max_output_bytes * manager.inner.max_sessions
                <= manager.inner.max_total_output_bytes
        );

        let tiny = TerminalManager::with_output_budget(
            "budget-tiny".into(),
            "linux".into(),
            "x86_64".into(),
            64 * 1024,
            1,
            4,
        );
        // Normalize a total below the number of slots to one byte per slot;
        // division must never produce a zero-sized OutputBuffer.
        assert_eq!(tiny.output_budget_limits(), (1, 4));
    }

    #[tokio::test]
    async fn concurrent_terminal_output_stays_within_runtime_total_budget() {
        let manager = TerminalManager::with_output_budget(
            "budget-concurrency-test".into(),
            std::env::consts::OS.into(),
            std::env::consts::ARCH.into(),
            64 * 1024,
            16 * 1024,
            4,
        );
        let shell = if cfg!(windows) {
            std::env::var("COMSPEC").unwrap_or_else(|_| "cmd.exe".into())
        } else {
            "/bin/sh".into()
        };

        let mut terminal_ids = Vec::new();
        for index in 0..4 {
            let terminal = manager
                .create_terminal(
                    format!("budget-session-{index}"),
                    Some(shell.clone()),
                    None,
                    80,
                    24,
                )
                .await
                .expect("create budget session");
            terminal_ids.push(terminal.terminal_id);
        }

        let mut writers = Vec::new();
        for terminal_id in &terminal_ids {
            let session = manager
                .get_terminal(*terminal_id)
                .await
                .expect("get budget session");
            writers.push(tokio::task::spawn_blocking(move || {
                // Exercise the same bounded publish path used by PTY reader threads.
                session.publish_output(&vec![b'x'; 8 * 1024]);
            }));
        }
        for writer in writers {
            writer.await.expect("output publisher joined");
        }

        let (per_terminal_budget, total_budget) = manager.output_budget_limits();
        let mut aggregate_retained = 0usize;
        for terminal_id in &terminal_ids {
            let session = manager
                .get_terminal(*terminal_id)
                .await
                .expect("inspect budget session");
            let used = session.output.lock().expect("output lock").used_bytes;
            assert!(used <= per_terminal_budget);
            aggregate_retained = aggregate_retained.saturating_add(used);

            let replay = session.output_after(0, usize::MAX);
            assert!(
                replay.gap,
                "evicted PTY output must remain visible as a sequence gap"
            );
        }

        assert!(aggregate_retained > 0);
        assert!(aggregate_retained <= total_budget);
        for terminal_id in terminal_ids {
            manager
                .close_terminal(terminal_id)
                .await
                .expect("close budget session");
        }
    }

    #[tokio::test]
    async fn manager_shutdown_terminates_every_owned_pty() {
        let manager = TerminalManager::new(
            "shutdown-test".into(),
            std::env::consts::OS.into(),
            std::env::consts::ARCH.into(),
            1024 * 1024,
            4,
        );
        let shell = if cfg!(windows) {
            std::env::var("COMSPEC").unwrap_or_else(|_| "cmd.exe".into())
        } else {
            "/bin/sh".into()
        };
        let first = manager
            .create_terminal("shutdown-one".into(), Some(shell.clone()), None, 80, 24)
            .await
            .expect("create first shutdown PTY");
        let second = manager
            .create_terminal("shutdown-two".into(), Some(shell), None, 80, 24)
            .await
            .expect("create second shutdown PTY");
        let first_session = manager.get_terminal(first.terminal_id).await.unwrap();
        let second_session = manager.get_terminal(second.terminal_id).await.unwrap();

        assert_eq!(manager.shutdown().await, 2);
        assert!(manager.list_terminals().await.is_empty());
        assert_eq!(first_session.info().status, TerminalStatus::Closed);
        assert_eq!(second_session.info().status, TerminalStatus::Closed);
    }

    #[tokio::test]
    async fn creates_multiple_independent_terminals_with_unique_names_and_ids() {
        let manager = TerminalManager::new(
            "test-host".into(),
            std::env::consts::OS.into(),
            std::env::consts::ARCH.into(),
            1024 * 1024,
            2,
        );
        let shell = if cfg!(windows) {
            std::env::var("COMSPEC").unwrap_or_else(|_| "cmd.exe".into())
        } else {
            "/bin/sh".into()
        };
        let first = manager
            .create_terminal("first".into(), Some(shell.clone()), None, 80, 24)
            .await
            .expect("first terminal");
        assert!(
            manager
                .create_terminal("FIRST".into(), None, None, 80, 24)
                .await
                .is_err()
        );
        let second = manager
            .create_terminal("second".into(), Some(shell.clone()), None, 80, 24)
            .await
            .expect("second terminal");
        assert_ne!(first.terminal_id, second.terminal_id);
        assert_eq!(manager.list_terminals().await.len(), 2);
        assert!(
            manager
                .create_terminal("third".into(), Some(shell), None, 80, 24)
                .await
                .is_err()
        );
        let _ = manager.close_terminal(first.terminal_id).await;
        let _ = manager.close_terminal(second.terminal_id).await;
    }
}

#[cfg(test)]
mod viewer_reconnect_tests {
    use super::*;
    use rterm_protocol::{AgentEvent, AgentRequest};

    #[tokio::test]
    async fn viewer_disconnect_keeps_pty_alive_and_output_replays_on_reattach() {
        use futures_util::{SinkExt, StreamExt};
        use http::{HeaderValue, header::AUTHORIZATION};
        use tokio_tungstenite::{connect_async, tungstenite::client::IntoClientRequest};

        let token = "rterm-local-test-token-0123456789abcdef";
        let manager = TerminalManager::new(
            "test-host".into(),
            std::env::consts::OS.into(),
            std::env::consts::ARCH.into(),
            1024 * 1024,
            4,
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind local agent");
        let endpoint = format!("ws://{}/ws", listener.local_addr().unwrap());
        let server_manager = manager.clone();
        let server_token = token.to_owned();
        let server =
            tokio::spawn(async move { serve(listener, server_token, server_manager).await });

        let mut request = endpoint.as_str().into_client_request().unwrap();
        request.headers_mut().insert(
            AUTHORIZATION,
            HeaderValue::from_static("Bearer rterm-local-test-token-0123456789abcdef"),
        );
        let (mut first_view, _) = connect_async(request).await.expect("first viewer connects");
        let hello = first_view.next().await.unwrap().unwrap();
        let AgentEvent::Hello { runtime } = serde_json::from_str(hello.to_text().unwrap()).unwrap()
        else {
            panic!("expected agent hello");
        };

        let shell = if cfg!(windows) {
            std::env::var("COMSPEC").unwrap_or_else(|_| "cmd.exe".into())
        } else {
            "/bin/sh".into()
        };
        let create = AgentRequest::CreateTerminal {
            request_id: Uuid::now_v7(),
            name: "reattach-test".into(),
            ephemeral: false,
            shell: Some(shell),
            cwd: None,
            cols: 100,
            rows: 24,
        };
        first_view
            .send(tokio_tungstenite::tungstenite::Message::Text(
                serde_json::to_string(&create).unwrap().into(),
            ))
            .await
            .unwrap();
        let created = first_view.next().await.unwrap().unwrap();
        let AgentEvent::TerminalCreated { terminal } =
            serde_json::from_str(created.to_text().unwrap()).unwrap()
        else {
            panic!("expected terminal-created event");
        };
        assert_eq!(terminal.runtime_instance_id, runtime.runtime_instance_id);

        // Closing the viewer must not close the shell owned by the agent.
        first_view.close(None).await.unwrap();
        drop(first_view);
        let session = manager
            .get_terminal(terminal.terminal_id)
            .await
            .expect("same PTY remains registered");
        assert_eq!(session.info().status, TerminalStatus::Running);
        session
            .write_input(Uuid::now_v7(), b"echo RTERM_REATTACH_MARKER\r\n")
            .expect("write to detached PTY");

        let mut output_ready = false;
        let mut captured_output = String::new();
        for _ in 0..60 {
            let snapshot = session.output_after(0, 128);
            captured_output.clear();
            for frame in &snapshot.frames {
                if let Ok(bytes) = B64.decode(&frame.data_b64) {
                    captured_output.push_str(&String::from_utf8_lossy(&bytes));
                }
            }
            if captured_output.contains("RTERM_REATTACH_MARKER") {
                output_ready = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert!(
            output_ready,
            "detached shell did not produce expected marker; status={:?}; captured={:?}",
            session.info().status,
            captured_output
        );

        let mut request = endpoint.as_str().into_client_request().unwrap();
        request.headers_mut().insert(
            AUTHORIZATION,
            HeaderValue::from_static("Bearer rterm-local-test-token-0123456789abcdef"),
        );
        let (mut second_view, _) = connect_async(request)
            .await
            .expect("second viewer connects");
        let _hello = second_view.next().await.unwrap().unwrap();
        let attach = AgentRequest::Attach {
            terminal_id: terminal.terminal_id,
            after_seq: 0,
        };
        second_view
            .send(tokio_tungstenite::tungstenite::Message::Text(
                serde_json::to_string(&attach).unwrap().into(),
            ))
            .await
            .unwrap();

        let mut reattached = false;
        for _ in 0..20 {
            let message =
                tokio::time::timeout(std::time::Duration::from_secs(2), second_view.next())
                    .await
                    .expect("reattach response timeout")
                    .expect("agent stream closed")
                    .expect("agent frame failed");
            if let tokio_tungstenite::tungstenite::Message::Text(text) = message {
                let event: AgentEvent = serde_json::from_str(&text).unwrap();
                match event {
                    AgentEvent::Attached { terminal_id, .. } => {
                        assert_eq!(terminal_id, terminal.terminal_id);
                    }
                    AgentEvent::Output { terminal_id, frame }
                        if terminal_id == terminal.terminal_id =>
                    {
                        let bytes = B64.decode(frame.data_b64).unwrap();
                        if String::from_utf8_lossy(&bytes).contains("RTERM_REATTACH_MARKER") {
                            reattached = true;
                            break;
                        }
                    }
                    AgentEvent::OutputGap { .. } => {}
                    other => panic!("unexpected event during reattach: {other:?}"),
                }
            }
        }
        assert!(
            reattached,
            "buffered output did not replay for the same TerminalId"
        );

        second_view.close(None).await.unwrap();
        manager.close_terminal(terminal.terminal_id).await.unwrap();
        server.abort();
    }
}
