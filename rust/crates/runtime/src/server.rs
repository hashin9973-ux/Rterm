use crate::{
    DownloadSession, MAX_FILE_CHUNK_BYTES, OutputSnapshot, TerminalManager, UploadSession,
};
use anyhow::{Context, Result, bail};
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use futures_util::{SinkExt, StreamExt};
use rterm_protocol::{AgentEvent, AgentRequest};
use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    sync::{Arc, Mutex as StdMutex},
};
use subtle::ConstantTimeEq;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore, broadcast, mpsc},
    task::JoinHandle,
};
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async,
    tungstenite::{
        Message,
        handshake::server::{Request, Response},
        http::{StatusCode, header::AUTHORIZATION},
    },
};
use tracing::{debug, info, warn};
use uuid::Uuid;

const EVENT_CHANNEL_CAPACITY: usize = 256;
const DEFAULT_MAX_CONNECTIONS: usize = 16;
const DEFAULT_OUTBOUND_BYTES_PER_CONNECTION: usize = 2 * 1024 * 1024;
const DEFAULT_MAX_TOTAL_OUTBOUND_BYTES: usize = 32 * 1024 * 1024;
const MIN_OUTBOUND_BYTES_PER_CONNECTION: usize = 16 * 1024;
const MAX_OUTBOUND_BYTES_PER_CONNECTION: usize = 64 * 1024 * 1024;
const MAX_TOTAL_OUTBOUND_BYTES: usize = 256 * 1024 * 1024;
const MAX_OUTPUT_SNAPSHOT_FRAMES: usize = 64;
const UPLOAD_STAGING_UNIT_BYTES: u64 = 1024 * 1024;
const MAX_UPLOAD_STAGING_UNITS: usize = 2 * 1024;

#[derive(Debug, Clone, Copy)]
pub struct ServerLimits {
    max_connections: usize,
    max_outbound_bytes_per_connection: usize,
    max_total_outbound_bytes: usize,
}

impl ServerLimits {
    pub fn new(max_connections: usize, max_outbound_bytes_per_connection: usize) -> Self {
        Self::with_total_outbound_bytes(
            max_connections,
            max_outbound_bytes_per_connection,
            DEFAULT_MAX_TOTAL_OUTBOUND_BYTES,
        )
    }

    pub fn with_total_outbound_bytes(
        max_connections: usize,
        requested_per_connection: usize,
        requested_total: usize,
    ) -> Self {
        let max_connections = max_connections.clamp(1, 256);
        let minimum_total = max_connections.saturating_mul(MIN_OUTBOUND_BYTES_PER_CONNECTION);
        let max_total_outbound_bytes =
            requested_total.clamp(minimum_total, MAX_TOTAL_OUTBOUND_BYTES);
        let requested_per_connection = requested_per_connection.clamp(
            MIN_OUTBOUND_BYTES_PER_CONNECTION,
            MAX_OUTBOUND_BYTES_PER_CONNECTION,
        );

        // Static reservations make the aggregate serialized-event queue ceiling
        // deterministic: idle connection shares are not borrowed by other clients.
        let max_outbound_bytes_per_connection =
            requested_per_connection.min(max_total_outbound_bytes / max_connections);

        Self {
            max_connections,
            max_outbound_bytes_per_connection,
            max_total_outbound_bytes,
        }
    }

    pub fn max_connections(self) -> usize {
        self.max_connections
    }

    pub fn max_outbound_bytes_per_connection(self) -> usize {
        self.max_outbound_bytes_per_connection
    }

    pub fn max_total_outbound_bytes(self) -> usize {
        self.max_total_outbound_bytes
    }
}

impl Default for ServerLimits {
    fn default() -> Self {
        Self::new(
            DEFAULT_MAX_CONNECTIONS,
            DEFAULT_OUTBOUND_BYTES_PER_CONNECTION,
        )
    }
}

struct QueuedEvent {
    message: Message,
    _permit: OwnedSemaphorePermit,
}

#[derive(Default)]
struct ByteCounter(usize);

impl std::io::Write for ByteCounter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(bytes.len());
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[derive(Clone)]
struct EventSender {
    tx: mpsc::Sender<QueuedEvent>,
    budget: Arc<Semaphore>,
    max_bytes: usize,
}

impl EventSender {
    fn new(tx: mpsc::Sender<QueuedEvent>, max_bytes: usize) -> Self {
        Self {
            tx,
            budget: Arc::new(Semaphore::new(max_bytes)),
            max_bytes,
        }
    }

    async fn send(&self, event: AgentEvent) -> Result<()> {
        // Count the exact JSON UTF-8 size without allocating the serialized
        // string. Acquire the byte reservation before materializing that string.
        let mut counter = ByteCounter::default();
        serde_json::to_writer(&mut counter, &event)
            .context("could not measure serialized agent event")?;
        let bytes = counter.0;
        if bytes > self.max_bytes {
            bail!(
                "outbound event size {bytes} exceeds per-connection byte budget {}",
                self.max_bytes
            );
        }
        let permits = u32::try_from(bytes.max(1))
            .context("outbound event byte count exceeds semaphore permit range")?;
        let permit = self
            .budget
            .clone()
            .acquire_many_owned(permits)
            .await
            .context("outbound byte budget closed")?;
        let text = serde_json::to_string(&event).context("could not serialize agent event")?;
        debug_assert_eq!(text.len(), bytes);
        drop(event);
        self.tx
            .send(QueuedEvent {
                message: Message::Text(text.into()),
                _permit: permit,
            })
            .await
            .context("client writer has closed")
    }

    async fn send_binary(&self, bytes: Vec<u8>) -> Result<()> {
        if bytes.is_empty() {
            return Ok(());
        }
        if bytes.len() > self.max_bytes {
            bail!(
                "binary transfer chunk size {} exceeds per-connection byte budget {}",
                bytes.len(),
                self.max_bytes
            );
        }
        let permits = u32::try_from(bytes.len())
            .context("binary transfer chunk exceeds semaphore permit range")?;
        let permit = self
            .budget
            .clone()
            .acquire_many_owned(permits)
            .await
            .context("outbound byte budget closed")?;
        self.tx
            .send(QueuedEvent {
                message: Message::Binary(bytes.into()),
                _permit: permit,
            })
            .await
            .context("client writer has closed")
    }

    fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    #[cfg(test)]
    fn available_bytes(&self) -> usize {
        self.budget.available_permits()
    }
}

fn try_connection_permit(slots: &Arc<Semaphore>) -> Option<OwnedSemaphorePermit> {
    slots.clone().try_acquire_owned().ok()
}

fn try_upload_staging_permit(
    budget: &Arc<Semaphore>,
    total_bytes: u64,
) -> Result<Option<OwnedSemaphorePermit>> {
    let units = total_bytes.div_ceil(UPLOAD_STAGING_UNIT_BYTES);
    if units == 0 {
        return Ok(None);
    }
    let units = u32::try_from(units).context("upload staging reservation exceeds permit range")?;
    budget
        .clone()
        .try_acquire_many_owned(units)
        .map(Some)
        .map_err(|_| {
            anyhow::anyhow!(
                "agent-wide upload staging budget is full; retry after another upload completes or disconnects"
            )
        })
}

struct AbortOnDrop<T> {
    handle: Option<JoinHandle<T>>,
}

impl<T> AbortOnDrop<T> {
    fn new(handle: JoinHandle<T>) -> Self {
        Self {
            handle: Some(handle),
        }
    }

    fn abort(&self) {
        if let Some(handle) = &self.handle {
            handle.abort();
        }
    }

    fn wait(&mut self) -> &mut JoinHandle<T> {
        self.handle
            .as_mut()
            .expect("task handle is present until joined")
    }

    async fn join(mut self) -> std::result::Result<T, tokio::task::JoinError> {
        self.handle
            .take()
            .expect("task handle is present until joined")
            .await
    }
}

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        if let Some(handle) = &self.handle {
            handle.abort();
        }
    }
}

async fn writer_loop<S, E>(mut sink: S, mut event_rx: mpsc::Receiver<QueuedEvent>) -> Result<()>
where
    S: futures_util::Sink<Message, Error = E> + Unpin,
    E: std::fmt::Display,
{
    while let Some(queued) = event_rx.recv().await {
        let QueuedEvent {
            message,
            _permit: permit,
        } = queued;
        let result = sink.send(message).await;
        // This local permit remains alive across the pending write and is also
        // released if the send errors or the writer task is cancelled.
        drop(permit);
        if let Err(error) = result {
            bail!("WebSocket writer failed while sending an outbound event: {error}");
        }
    }
    Ok(())
}

async fn replay_output_until(
    terminal_id: Uuid,
    terminal: &crate::TerminalSession,
    tx: &EventSender,
    mut after_seq: u64,
    through_seq: u64,
) -> Result<u64> {
    while after_seq < through_seq {
        let snapshot = terminal.output_after(after_seq, MAX_OUTPUT_SNAPSHOT_FRAMES);
        if snapshot.gap {
            tx.send(AgentEvent::OutputGap {
                terminal_id,
                requested_after_seq: after_seq,
                oldest_available_seq: snapshot.oldest_sequence,
            })
            .await?;
            after_seq = snapshot.oldest_sequence.saturating_sub(1);
        }

        let mut advanced = false;
        for frame in snapshot.frames {
            if frame.sequence > through_seq {
                break;
            }
            after_seq = frame.sequence;
            tx.send(AgentEvent::Output { terminal_id, frame }).await?;
            advanced = true;
        }

        if !advanced {
            break;
        }
    }

    Ok(after_seq)
}

fn fit_output_snapshot_event(
    terminal_id: Uuid,
    after_seq: u64,
    snapshot: OutputSnapshot,
    requested_max_frames: usize,
    max_serialized_bytes: usize,
) -> Result<AgentEvent> {
    let snapshot_next_sequence = snapshot.next_sequence;
    let mut frames: Vec<_> = snapshot
        .frames
        .into_iter()
        .filter(|frame| frame.sequence > after_seq)
        .collect();
    frames.truncate(requested_max_frames.clamp(1, MAX_OUTPUT_SNAPSHOT_FRAMES));

    // Serialized page size grows monotonically with its frame prefix. Binary
    // search avoids repeatedly serializing and cloning every descending prefix.
    let mut low = 0usize;
    let mut high = frames.len();
    let mut best_count = None;
    while low <= high {
        let count = low + (high - low) / 2;
        let next_seq = count
            .checked_sub(1)
            .and_then(|index| frames.get(index))
            .map(|frame| frame.sequence.saturating_add(1))
            .unwrap_or(snapshot_next_sequence);
        let candidate = AgentEvent::OutputSnapshot {
            terminal_id,
            frames: frames[..count].to_vec(),
            next_seq,
            oldest_seq: snapshot.oldest_sequence,
            gap: snapshot.gap,
        };

        let mut counter = ByteCounter::default();
        serde_json::to_writer(&mut counter, &candidate)
            .context("could not measure serialized output snapshot")?;
        if counter.0 <= max_serialized_bytes {
            best_count = Some(count);
            low = count.saturating_add(1);
        } else if count == 0 {
            break;
        } else {
            high = count - 1;
        }
    }

    let count =
        best_count.context("output snapshot envelope exceeds the per-connection byte budget")?;
    if count == 0 && !frames.is_empty() {
        bail!(
            "one output frame exceeds the per-connection serialized event budget of {max_serialized_bytes} bytes"
        );
    }
    let next_seq = count
        .checked_sub(1)
        .and_then(|index| frames.get(index))
        .map(|frame| frame.sequence.saturating_add(1))
        .unwrap_or(snapshot_next_sequence);
    Ok(AgentEvent::OutputSnapshot {
        terminal_id,
        frames: frames.into_iter().take(count).collect(),
        next_seq,
        oldest_seq: snapshot.oldest_sequence,
        gap: snapshot.gap,
    })
}

pub async fn serve(listener: TcpListener, token: String, manager: TerminalManager) -> Result<()> {
    serve_with_limits(listener, token, manager, ServerLimits::default()).await
}

pub async fn serve_with_limits(
    listener: TcpListener,
    token: String,
    manager: TerminalManager,
    limits: ServerLimits,
) -> Result<()> {
    serve_inner(listener, Some(token), manager, limits).await
}

/// Serve an explicitly public, unauthenticated room. The caller must opt in
/// only for an isolated runtime such as the disposable Colab VM.
pub async fn serve_anonymous_with_limits(
    listener: TcpListener,
    manager: TerminalManager,
    limits: ServerLimits,
) -> Result<()> {
    serve_inner(listener, None, manager, limits).await
}

async fn serve_inner(
    listener: TcpListener,
    token: Option<String>,
    manager: TerminalManager,
    limits: ServerLimits,
) -> Result<()> {
    let authentication = if token.is_some() {
        "bearer"
    } else {
        "anonymous"
    };
    let connection_slots = Arc::new(Semaphore::new(limits.max_connections));
    // One MiB reservations enforce a 2 GiB aggregate temporary-upload ceiling
    // across all accepted connections, independent of the per-file limit.
    let upload_staging_budget = Arc::new(Semaphore::new(MAX_UPLOAD_STAGING_UNITS));
    info!(
        "rterm agent listening on {} (authentication={}, max_connections={}, outbound_bytes_per_connection={}, upload_staging_bytes={})",
        listener.local_addr()?,
        authentication,
        limits.max_connections,
        limits.max_outbound_bytes_per_connection,
        MAX_UPLOAD_STAGING_UNITS as u64 * UPLOAD_STAGING_UNIT_BYTES
    );
    loop {
        let (stream, peer) = listener.accept().await.context("agent accept failed")?;
        let permit = match try_connection_permit(&connection_slots) {
            Some(permit) => permit,
            None => {
                warn!(%peer, max_connections = limits.max_connections, "connection limit reached; dropping client");
                drop(stream);
                continue;
            }
        };
        let token = token.clone();
        let manager = manager.clone();
        let upload_staging_budget = upload_staging_budget.clone();
        tokio::spawn(async move {
            let _connection_permit = permit;
            if let Err(error) =
                handle_connection(stream, peer, token, manager, limits, upload_staging_budget).await
            {
                debug!(%peer, %error, "agent connection ended");
            }
        });
    }
}

async fn handle_connection(
    stream: TcpStream,
    peer: SocketAddr,
    token: Option<String>,
    manager: TerminalManager,
    limits: ServerLimits,
    upload_staging_budget: Arc<Semaphore>,
) -> Result<()> {
    let authentication = if token.is_some() {
        "bearer"
    } else {
        "anonymous"
    };
    let handshake = accept_hdr_async(stream, move |request: &Request, response: Response| {
        let route_allowed = token.is_some() || request.uri().path() == "/ws";
        if route_allowed && authorize_request(request.headers(), token.as_deref()) {
            Ok(response)
        } else {
            let status = if route_allowed {
                StatusCode::UNAUTHORIZED
            } else {
                StatusCode::NOT_FOUND
            };
            let rejected = http::Response::builder()
                .status(status)
                .body(Some("WebSocket route rejected".to_owned()))
                .expect("static rejection response is valid");
            Err(rejected)
        }
    });
    let websocket = tokio::time::timeout(std::time::Duration::from_secs(10), handshake)
        .await
        .context("WebSocket handshake timed out")?
        .context("WebSocket authentication/handshake failed")?;

    info!(%peer, authentication, "terminal client connected");
    run_protocol(websocket, manager, limits, upload_staging_budget).await
}

fn authorize_request(headers: &http::HeaderMap, token: Option<&str>) -> bool {
    let Some(expected) = token else {
        return true;
    };
    let supplied = headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .unwrap_or_default();
    let expected = expected.as_bytes();
    let actual = supplied.as_bytes();
    expected.len() == actual.len() && bool::from(expected.ct_eq(actual))
}

struct ConnectionOwnedTerminalCleanup {
    manager: TerminalManager,
    terminal_ids: Arc<StdMutex<HashSet<Uuid>>>,
}

impl ConnectionOwnedTerminalCleanup {
    async fn close_all(&mut self) {
        // Keep every ID registered until its manager session is actually gone.
        // If this future is cancelled while a blocking child kill/reap is in
        // flight, Drop can still retry the remaining IDs.
        let terminal_ids = self
            .terminal_ids
            .lock()
            .map(|ids| ids.iter().copied().collect::<Vec<_>>())
            .unwrap_or_default();
        for terminal_id in terminal_ids {
            if let Err(error) = self.manager.close_terminal(terminal_id).await {
                debug!(%terminal_id, %error, "could not clean up connection-owned shell");
            }
            if self.manager.get_terminal(terminal_id).await.is_err()
                && let Ok(mut ids) = self.terminal_ids.lock()
            {
                ids.remove(&terminal_id);
            }
        }
    }
}

impl Drop for ConnectionOwnedTerminalCleanup {
    fn drop(&mut self) {
        let terminal_ids = self
            .terminal_ids
            .lock()
            .map(|mut ids| ids.drain().collect::<Vec<_>>())
            .unwrap_or_default();
        if terminal_ids.is_empty() {
            return;
        }

        let manager = self.manager.clone();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                for terminal_id in terminal_ids {
                    if let Err(error) = manager.close_terminal(terminal_id).await {
                        debug!(%terminal_id, %error, "could not clean up connection-owned shell");
                    }
                }
            });
        }
    }
}

async fn run_protocol<S>(
    websocket: WebSocketStream<S>,
    manager: TerminalManager,
    limits: ServerLimits,
    upload_staging_budget: Arc<Semaphore>,
) -> Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let (sink, mut stream) = websocket.split();
    let (queued_tx, event_rx) = mpsc::channel::<QueuedEvent>(EVENT_CHANNEL_CAPACITY);
    let event_tx = EventSender::new(queued_tx, limits.max_outbound_bytes_per_connection);
    let mut send_task = AbortOnDrop::new(tokio::spawn(writer_loop(sink, event_rx)));

    let mut attachments: HashMap<Uuid, AbortOnDrop<()>> = HashMap::new();
    let connection_owned_ids = Arc::new(StdMutex::new(HashSet::new()));
    let mut connection_owned_cleanup = ConnectionOwnedTerminalCleanup {
        manager: manager.clone(),
        terminal_ids: Arc::clone(&connection_owned_ids),
    };

    // Capture all protocol-loop failures so teardown remains awaited even when
    // a send, attachment pump or WebSocket operation returns early.
    let protocol_result: Result<()> = async {
    send_event(
        &event_tx,
        AgentEvent::Hello {
            runtime: manager.runtime_info(),
        },
    )
    .await?;
    let mut upload: Option<(Uuid, UploadSession, Option<OwnedSemaphorePermit>)> = None;
    let (attachment_failure_tx, mut attachment_failure_rx) =
        tokio::sync::watch::channel::<Option<String>>(None);

    loop {
        let message = tokio::select! {
            incoming = stream.next() => {
                match incoming {
                    Some(Ok(message)) => message,
                    Some(Err(error)) => {
                        warn!(%error, "WebSocket stream read failed");
                        break;
                    }
                    None => break,
                }
            }
            changed = attachment_failure_rx.changed() => {
                if changed.is_ok()
                    && let Some(error) = attachment_failure_rx.borrow().as_ref()
                {
                    bail!("attachment output pump failed; closing connection: {error}");
                }
                continue;
            }
            writer = send_task.wait() => {
                match writer {
                    Ok(Ok(())) => bail!("WebSocket writer stopped before connection teardown"),
                    Ok(Err(error)) => {
                        bail!("WebSocket writer failed; closing connection: {error}");
                    }
                    Err(error) => {
                        bail!("WebSocket writer task failed; closing connection: {error}");
                    }
                }
            }
        };

        match message {
            Message::Text(text) => {
                let request: AgentRequest = match serde_json::from_str(&text) {
                    Ok(request) => request,
                    Err(error) => {
                        send_event(
                            &event_tx,
                            AgentEvent::Error {
                                request_id: None,
                                code: "invalid_request".into(),
                                message: format!("invalid protocol message: {error}"),
                            },
                        )
                        .await?;
                        continue;
                    }
                };

                if upload.is_some() && !matches!(&request, AgentRequest::FileUploadCommit { .. }) {
                    upload.take();
                    send_event(
                        &event_tx,
                        AgentEvent::Error {
                            request_id: None,
                            code: "upload_interrupted".into(),
                            message: "active upload was cancelled by an unrelated protocol request"
                                .into(),
                        },
                    )
                    .await?;
                    continue;
                }

                match request {
                    AgentRequest::Ping => {
                        send_event(&event_tx, AgentEvent::Pong).await?;
                    }
                    AgentRequest::RuntimeInfo => {
                        send_event(
                            &event_tx,
                            AgentEvent::Runtime {
                                runtime: manager.runtime_info(),
                            },
                        )
                        .await?;
                    }
                    AgentRequest::ListTerminals => {
                        send_event(
                            &event_tx,
                            AgentEvent::TerminalList {
                                terminals: manager.list_terminals().await,
                            },
                        )
                        .await?;
                    }
                    AgentRequest::CreateTerminal {
                        request_id,
                        name,
                        ephemeral,
                        shell,
                        cwd,
                        cols,
                        rows,
                    } => match manager.create_terminal(name, shell, cwd, cols, rows).await {
                        Ok(terminal) => {
                            if ephemeral {
                                connection_owned_ids
                                    .lock()
                                    .expect("connection-owned terminal set poisoned")
                                    .insert(terminal.terminal_id);
                            }
                            send_event(&event_tx, AgentEvent::TerminalCreated { terminal }).await?;
                        }
                        Err(error) => {
                            send_event(
                                &event_tx,
                                AgentEvent::Error {
                                    request_id: Some(request_id),
                                    code: "create_failed".into(),
                                    message: error.to_string(),
                                },
                            )
                            .await?;
                        }
                    },
                    AgentRequest::Attach {
                        terminal_id,
                        after_seq,
                    } => {
                        let terminal = match manager.get_terminal(terminal_id).await {
                            Ok(terminal) => terminal,
                            Err(error) => {
                                send_event(
                                    &event_tx,
                                    AgentEvent::Error {
                                        request_id: None,
                                        code: "terminal_not_found".into(),
                                        message: error.to_string(),
                                    },
                                )
                                .await?;
                                continue;
                            }
                        };

                        if let Some(previous) = attachments.remove(&terminal_id) {
                            previous.abort();
                        }

                        // Subscribe before taking the snapshot so writes during snapshot creation
                        // are either in the snapshot or in the broadcast receiver (or both).
                        let mut output_rx = terminal.subscribe_output();
                        let initial_snapshot =
                            terminal.output_after(after_seq, MAX_OUTPUT_SNAPSHOT_FRAMES);
                        let replay_through = initial_snapshot.next_sequence.saturating_sub(1);
                        // Clamp an ahead-of-head client cursor to the snapshot head so
                        // future broadcast frames are not silently ignored.
                        let replay_after_seq = after_seq.min(replay_through);
                        send_event(
                            &event_tx,
                            AgentEvent::Attached {
                                terminal_id,
                                next_seq: initial_snapshot.next_sequence,
                                oldest_seq: initial_snapshot.oldest_sequence,
                                gap: initial_snapshot.gap,
                            },
                        )
                        .await?;
                        let mut last_sequence = replay_output_until(
                            terminal_id,
                            &terminal,
                            &event_tx,
                            replay_after_seq,
                            replay_through,
                        )
                        .await?;

                        let tx = event_tx.clone();
                        let pump_failure_tx = attachment_failure_tx.clone();
                        let pump = AbortOnDrop::new(tokio::spawn(async move {
                            loop {
                                match output_rx.recv().await {
                                    Ok(frame) if frame.sequence > last_sequence => {
                                        if let Err(error) = tx
                                            .send(AgentEvent::Output {
                                                terminal_id,
                                                frame: frame.clone(),
                                            })
                                            .await
                                        {
                                            warn!(
                                                terminal_id = %terminal_id,
                                                %error,
                                                "attachment output exceeded its queue or the writer closed; closing connection"
                                            );
                                            pump_failure_tx.send_replace(Some(error.to_string()));
                                            break;
                                        }
                                        last_sequence = frame.sequence;
                                    }
                                    Ok(_) => {}
                                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                                        warn!(
                                            terminal_id = %terminal_id,
                                            skipped_frames = skipped,
                                            last_sequence,
                                            "viewer output broadcast lagged; replaying from ring"
                                        );
                                        let snapshot = terminal.output_after(
                                            last_sequence,
                                            MAX_OUTPUT_SNAPSHOT_FRAMES,
                                        );
                                        let replay_through =
                                            snapshot.next_sequence.saturating_sub(1);
                                        match replay_output_until(
                                            terminal_id,
                                            &terminal,
                                            &tx,
                                            last_sequence,
                                            replay_through,
                                        )
                                        .await
                                        {
                                            Ok(cursor) => last_sequence = cursor,
                                            Err(error) => {
                                                warn!(
                                                    terminal_id = %terminal_id,
                                                    %error,
                                                    "attachment replay failed; closing connection"
                                                );
                                                pump_failure_tx
                                                    .send_replace(Some(error.to_string()));
                                                break;
                                            }
                                        }
                                    }
                                    Err(broadcast::error::RecvError::Closed) => break,
                                }
                            }
                        }));
                        attachments.insert(terminal_id, pump);
                    }
                    AgentRequest::Detach { terminal_id } => {
                        if let Some(task) = attachments.remove(&terminal_id) {
                            task.abort();
                        }
                        send_event(&event_tx, AgentEvent::Detached { terminal_id }).await?;
                    }
                    AgentRequest::ReadOutput {
                        terminal_id,
                        after_seq,
                        max_frames,
                    } => match manager.get_terminal(terminal_id).await {
                        Ok(terminal) => {
                            let snapshot =
                                terminal.output_after(after_seq, MAX_OUTPUT_SNAPSHOT_FRAMES);
                            let event = fit_output_snapshot_event(
                                terminal_id,
                                after_seq,
                                snapshot,
                                max_frames,
                                limits.max_outbound_bytes_per_connection,
                            )?;
                            send_event(&event_tx, event).await?;
                        }
                        Err(error) => {
                            send_event(
                                &event_tx,
                                AgentEvent::Error {
                                    request_id: None,
                                    code: "terminal_not_found".into(),
                                    message: error.to_string(),
                                },
                            )
                            .await?;
                        }
                    },
                    AgentRequest::Input {
                        terminal_id,
                        request_id,
                        data_b64,
                    } => {
                        let result = manager
                            .get_terminal(terminal_id)
                            .await
                            .and_then(|terminal| {
                                let bytes = B64
                                    .decode(data_b64)
                                    .context("input payload is not valid base64")?;
                                terminal.write_input(request_id, &bytes)
                            });
                        match result {
                            Ok((accepted_bytes, duplicate)) => {
                                send_event(
                                    &event_tx,
                                    AgentEvent::InputAck {
                                        terminal_id,
                                        request_id,
                                        accepted_bytes,
                                        duplicate,
                                    },
                                )
                                .await?;
                            }
                            Err(error) => {
                                send_event(
                                    &event_tx,
                                    AgentEvent::Error {
                                        request_id: Some(request_id),
                                        code: "input_failed".into(),
                                        message: error.to_string(),
                                    },
                                )
                                .await?;
                            }
                        }
                    }
                    AgentRequest::Resize {
                        terminal_id,
                        cols,
                        rows,
                    } => match manager.get_terminal(terminal_id).await {
                        Ok(terminal) => match terminal.resize(cols, rows) {
                            Ok(()) => {
                                send_event(
                                    &event_tx,
                                    AgentEvent::Resized {
                                        terminal_id,
                                        cols: cols.clamp(1, 500),
                                        rows: rows.clamp(1, 500),
                                    },
                                )
                                .await?;
                            }
                            Err(error) => {
                                send_event(
                                    &event_tx,
                                    AgentEvent::Error {
                                        request_id: None,
                                        code: "resize_failed".into(),
                                        message: error.to_string(),
                                    },
                                )
                                .await?;
                            }
                        },
                        Err(error) => {
                            send_event(
                                &event_tx,
                                AgentEvent::Error {
                                    request_id: None,
                                    code: "terminal_not_found".into(),
                                    message: error.to_string(),
                                },
                            )
                            .await?;
                        }
                    },
                    AgentRequest::Close { terminal_id } => {
                        match manager.close_terminal(terminal_id).await {
                            Ok(()) => {
                                connection_owned_ids
                                    .lock()
                                    .expect("connection-owned terminal set poisoned")
                                    .remove(&terminal_id);
                                send_event(&event_tx, AgentEvent::Closed { terminal_id }).await?
                            }
                            Err(error) => {
                                send_event(
                                    &event_tx,
                                    AgentEvent::Error {
                                        request_id: None,
                                        code: "close_failed".into(),
                                        message: error.to_string(),
                                    },
                                )
                                .await?
                            }
                        }
                    }
                    AgentRequest::Status { terminal_id } => {
                        match manager.get_terminal(terminal_id).await {
                            Ok(terminal) => {
                                let status =
                                    tokio::task::spawn_blocking(move || terminal.refresh_status())
                                        .await
                                        .context("terminal status worker failed")?;
                                match status {
                                    Ok(terminal) => {
                                        send_event(
                                            &event_tx,
                                            AgentEvent::TerminalStatus { terminal },
                                        )
                                        .await?
                                    }
                                    Err(error) => {
                                        send_event(
                                            &event_tx,
                                            AgentEvent::Error {
                                                request_id: None,
                                                code: "status_failed".into(),
                                                message: error.to_string(),
                                            },
                                        )
                                        .await?
                                    }
                                }
                            }
                            Err(error) => {
                                send_event(
                                    &event_tx,
                                    AgentEvent::Error {
                                        request_id: None,
                                        code: "terminal_not_found".into(),
                                        message: error.to_string(),
                                    },
                                )
                                .await?
                            }
                        }
                    }
                    AgentRequest::FileUploadStart {
                        request_id,
                        path,
                        total_bytes,
                        mode,
                        chunk_bytes,
                    } => {
                        if !attachments.is_empty() {
                            send_event(
                                &event_tx,
                                AgentEvent::Error {
                                    request_id: Some(request_id),
                                    code: "file_transfer_requires_dedicated_connection".into(),
                                    message: "file transfers require a WebSocket with no attached terminal streams".into(),
                                },
                            )
                            .await?;
                        } else if total_bytes > crate::MAX_FILE_BYTES {
                            send_event(
                                &event_tx,
                                AgentEvent::Error {
                                    request_id: Some(request_id),
                                    code: "file_upload_rejected".into(),
                                    message: format!(
                                        "file size {total_bytes} exceeds the {}-byte transfer limit",
                                        crate::MAX_FILE_BYTES
                                    ),
                                },
                            )
                            .await?;
                        } else {
                            match try_upload_staging_permit(&upload_staging_budget, total_bytes) {
                                Err(error) => {
                                    send_event(
                                        &event_tx,
                                        AgentEvent::Error {
                                            request_id: Some(request_id),
                                            code: "file_upload_staging_budget_exceeded".into(),
                                            message: error.to_string(),
                                        },
                                    )
                                    .await?;
                                }
                                Ok(staging_permit) => {
                                    match UploadSession::begin(
                                        &path,
                                        total_bytes,
                                        chunk_bytes,
                                        mode,
                                    ) {
                                        Ok(session) => {
                                            let ready = session.ready().clone();
                                            send_event(
                                                &event_tx,
                                                AgentEvent::FileTransferReady {
                                                    request_id,
                                                    transfer_id: ready.transfer_id,
                                                    total_bytes: ready.total_bytes,
                                                    chunk_bytes: ready.chunk_bytes,
                                                    mode: ready.mode,
                                                    snapshot: ready.snapshot,
                                                },
                                            )
                                            .await?;
                                            upload = Some((request_id, session, staging_permit));
                                        }
                                        Err(error) => {
                                            send_event(
                                                &event_tx,
                                                AgentEvent::Error {
                                                    request_id: Some(request_id),
                                                    code: "file_upload_rejected".into(),
                                                    message: error.to_string(),
                                                },
                                            )
                                            .await?;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    AgentRequest::FileUploadCommit {
                        request_id,
                        transfer_id,
                        sha256,
                    } => {
                        let Some((active_request_id, session, _staging_permit)) = upload.take()
                        else {
                            send_event(
                                &event_tx,
                                AgentEvent::Error {
                                    request_id: Some(request_id),
                                    code: "no_active_upload".into(),
                                    message: "there is no active upload to commit".into(),
                                },
                            )
                            .await?;
                            continue;
                        };
                        if active_request_id != request_id {
                            drop(session);
                            send_event(
                                &event_tx,
                                AgentEvent::Error {
                                    request_id: Some(request_id),
                                    code: "upload_request_mismatch".into(),
                                    message: "upload request ID does not match the active transfer"
                                        .into(),
                                },
                            )
                            .await?;
                            continue;
                        }
                        match session.commit(transfer_id, &sha256) {
                            Ok(complete) => {
                                send_event(
                                    &event_tx,
                                    AgentEvent::FileTransferComplete {
                                        request_id,
                                        transfer_id: complete.transfer_id,
                                        total_bytes: complete.total_bytes,
                                        sha256: complete.sha256,
                                        mode: complete.mode,
                                        snapshot: complete.snapshot,
                                    },
                                )
                                .await?;
                            }
                            Err(error) => {
                                send_event(
                                    &event_tx,
                                    AgentEvent::Error {
                                        request_id: Some(request_id),
                                        code: "file_upload_failed".into(),
                                        message: error.to_string(),
                                    },
                                )
                                .await?;
                            }
                        }
                    }
                    AgentRequest::FileDownloadStart {
                        request_id,
                        path,
                        chunk_bytes,
                    } => {
                        if !attachments.is_empty() {
                            send_event(
                                &event_tx,
                                AgentEvent::Error {
                                    request_id: Some(request_id),
                                    code: "file_transfer_requires_dedicated_connection".into(),
                                    message: "file transfers require a WebSocket with no attached terminal streams".into(),
                                },
                            )
                            .await?;
                        } else {
                            let outbound_chunk_limit =
                                event_tx.max_bytes().saturating_sub(1024).max(1);
                            let chunk_bytes = chunk_bytes
                                .clamp(1, MAX_FILE_CHUNK_BYTES)
                                .min(outbound_chunk_limit);
                            match DownloadSession::begin(&path, chunk_bytes) {
                                Ok(mut download) => {
                                    let ready = download.ready().clone();
                                    send_event(
                                        &event_tx,
                                        AgentEvent::FileTransferReady {
                                            request_id,
                                            transfer_id: ready.transfer_id,
                                            total_bytes: ready.total_bytes,
                                            chunk_bytes: ready.chunk_bytes,
                                            mode: ready.mode,
                                            snapshot: ready.snapshot,
                                        },
                                    )
                                    .await?;
                                    while let Some(bytes) = download.next_chunk()? {
                                        event_tx.send_binary(bytes).await?;
                                    }
                                    let complete = download.finish()?;
                                    send_event(
                                        &event_tx,
                                        AgentEvent::FileTransferComplete {
                                            request_id,
                                            transfer_id: complete.transfer_id,
                                            total_bytes: complete.total_bytes,
                                            sha256: complete.sha256,
                                            mode: complete.mode,
                                            snapshot: complete.snapshot,
                                        },
                                    )
                                    .await?;
                                }
                                Err(error) => {
                                    send_event(
                                        &event_tx,
                                        AgentEvent::Error {
                                            request_id: Some(request_id),
                                            code: "file_download_rejected".into(),
                                            message: error.to_string(),
                                        },
                                    )
                                    .await?;
                                }
                            }
                        }
                    }
                }
            }
            // tungstenite queues the protocol Pong when a Ping is read; the next sink write flushes it.
            Message::Ping(_) => {}
            Message::Close(_) => break,
            Message::Binary(bytes) => {
                let write_result = match upload.as_mut() {
                    Some((_, session, _)) => session.write_chunk(&bytes),
                    None => Err(anyhow::anyhow!(
                        "unexpected binary WebSocket frame outside an upload"
                    )),
                };
                if let Err(error) = write_result {
                    let request_id = upload.as_ref().map(|(id, _, _)| *id);
                    upload.take();
                    send_event(
                        &event_tx,
                        AgentEvent::Error {
                            request_id,
                            code: "file_upload_chunk_failed".into(),
                            message: error.to_string(),
                        },
                    )
                    .await?;
                }
            }
            Message::Pong(_) | Message::Frame(_) => {}
        }
    }

        Ok(())
    }
    .await;

    for (_, task) in attachments {
        task.abort();
        let _ = task.join().await;
    }
    drop(event_tx);
    if send_task.wait().is_finished() {
        send_task.abort();
    } else {
        let _ = send_task.join().await;
    }
    connection_owned_cleanup.close_all().await;
    protocol_result
}

async fn send_event(tx: &EventSender, event: AgentEvent) -> Result<()> {
    tx.send(event).await
}

#[cfg(test)]
mod outbound_queue_tests {
    use super::*;
    use std::{future::Future, time::Duration};

    fn output_event(encoded_payload_bytes: usize) -> AgentEvent {
        AgentEvent::Output {
            terminal_id: Uuid::now_v7(),
            frame: rterm_protocol::OutputFrame {
                sequence: 1,
                data_b64: "x".repeat(encoded_payload_bytes),
            },
        }
    }

    #[tokio::test]
    async fn abort_on_drop_cancels_task_and_runs_its_drop_cleanup() {
        struct DropSignal(Option<tokio::sync::oneshot::Sender<()>>);

        impl Drop for DropSignal {
            fn drop(&mut self) {
                if let Some(signal) = self.0.take() {
                    let _ = signal.send(());
                }
            }
        }

        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();
        let handle = tokio::spawn(async move {
            let _cleanup = DropSignal(Some(dropped_tx));
            let _ = started_tx.send(());
            std::future::pending::<()>().await;
        });
        let guarded = AbortOnDrop::new(handle);

        tokio::time::timeout(Duration::from_secs(1), started_rx)
            .await
            .expect("task started")
            .expect("task start signal");
        drop(guarded);
        tokio::time::timeout(Duration::from_secs(1), dropped_rx)
            .await
            .expect("abort-on-drop should cancel task")
            .expect("task cleanup signal");
    }

    #[test]
    fn upload_staging_budget_is_aggregate_rounded_and_released() {
        let budget = Arc::new(Semaphore::new(2));
        let first = try_upload_staging_permit(&budget, 1).unwrap().unwrap();
        assert_eq!(budget.available_permits(), 1);

        let error = try_upload_staging_permit(&budget, UPLOAD_STAGING_UNIT_BYTES + 1)
            .expect_err("two rounded units cannot fit beside the first reservation");
        assert!(error.to_string().contains("budget is full"));
        assert_eq!(budget.available_permits(), 1);

        drop(first);
        let second = try_upload_staging_permit(&budget, UPLOAD_STAGING_UNIT_BYTES + 1)
            .unwrap()
            .unwrap();
        assert_eq!(budget.available_permits(), 0);
        drop(second);
        assert_eq!(budget.available_permits(), 2);

        assert!(try_upload_staging_permit(&budget, 0).unwrap().is_none());
        assert_eq!(budget.available_permits(), 2);
    }

    #[test]
    fn server_limits_normalize_connection_and_outbound_bounds() {
        let limits = ServerLimits::new(0, 1);
        assert_eq!(limits.max_connections(), 1);
        assert_eq!(
            limits.max_outbound_bytes_per_connection(),
            MIN_OUTBOUND_BYTES_PER_CONNECTION
        );

        let upper = ServerLimits::with_total_outbound_bytes(usize::MAX, usize::MAX, usize::MAX);
        assert_eq!(upper.max_connections(), 256);
        assert_eq!(upper.max_total_outbound_bytes(), MAX_TOTAL_OUTBOUND_BYTES);
        assert_eq!(
            upper.max_outbound_bytes_per_connection(),
            MAX_TOTAL_OUTBOUND_BYTES / 256
        );
        let configured = ServerLimits::with_total_outbound_bytes(4, 64 * 1024 * 1024, 1024 * 1024);
        assert_eq!(configured.max_outbound_bytes_per_connection(), 256 * 1024);
    }

    #[test]
    fn maximum_pty_output_frame_fits_minimum_outbound_event_budget() {
        let encoded_payload_bytes = B64.encode(vec![0_u8; crate::MAX_OUTPUT_FRAME_BYTES]).len();
        let event = output_event(encoded_payload_bytes);
        let mut counter = ByteCounter::default();
        serde_json::to_writer(&mut counter, &event).expect("serialize maximum output event");
        assert!(
            counter.0 <= MIN_OUTBOUND_BYTES_PER_CONNECTION,
            "8 KiB PTY frame serialized to {} bytes, exceeding the {} byte minimum",
            counter.0,
            MIN_OUTBOUND_BYTES_PER_CONNECTION
        );
    }

    #[test]
    fn output_snapshot_paginates_maximum_pty_frames_at_minimum_budget() {
        let terminal_id = Uuid::now_v7();
        let frames: Vec<_> = (1..=3)
            .map(|sequence| rterm_protocol::OutputFrame {
                sequence,
                data_b64: B64.encode(vec![0_u8; crate::MAX_OUTPUT_FRAME_BYTES]),
            })
            .collect();
        let snapshot = || OutputSnapshot {
            frames: frames.clone(),
            next_sequence: 4,
            oldest_sequence: 1,
            gap: false,
        };

        let first = fit_output_snapshot_event(
            terminal_id,
            0,
            snapshot(),
            MAX_OUTPUT_SNAPSHOT_FRAMES,
            MIN_OUTBOUND_BYTES_PER_CONNECTION,
        )
        .expect("maximum frame page fits minimum connection budget");
        let AgentEvent::OutputSnapshot {
            frames: first_frames,
            next_seq: first_next,
            ..
        } = first
        else {
            panic!("expected output snapshot");
        };
        assert_eq!(first_frames.len(), 1);
        assert_eq!(first_frames[0].sequence, 1);
        assert_eq!(first_next, 2);

        let second = fit_output_snapshot_event(
            terminal_id,
            first_next.saturating_sub(1),
            snapshot(),
            MAX_OUTPUT_SNAPSHOT_FRAMES,
            MIN_OUTBOUND_BYTES_PER_CONNECTION,
        )
        .expect("second maximum frame page fits");
        let AgentEvent::OutputSnapshot {
            frames: second_frames,
            next_seq: second_next,
            ..
        } = second
        else {
            panic!("expected second output snapshot");
        };
        assert_eq!(second_frames.len(), 1);
        assert_eq!(second_frames[0].sequence, 2);
        assert_eq!(second_next, 3);

        let third = fit_output_snapshot_event(
            terminal_id,
            second_next.saturating_sub(1),
            snapshot(),
            MAX_OUTPUT_SNAPSHOT_FRAMES,
            MIN_OUTBOUND_BYTES_PER_CONNECTION,
        )
        .expect("third maximum frame page fits");
        let AgentEvent::OutputSnapshot {
            frames: third_frames,
            next_seq: third_next,
            ..
        } = third
        else {
            panic!("expected third output snapshot");
        };
        assert_eq!(third_frames.len(), 1);
        assert_eq!(third_frames[0].sequence, 3);
        assert_eq!(third_next, 4);
    }

    #[test]
    fn output_snapshot_pages_fit_byte_budget_and_advance_without_gaps() {
        let terminal_id = Uuid::now_v7();
        let snapshot = OutputSnapshot {
            frames: (1..=6)
                .map(|sequence| rterm_protocol::OutputFrame {
                    sequence,
                    data_b64: "x".repeat(900),
                })
                .collect(),
            next_sequence: 7,
            oldest_sequence: 1,
            gap: false,
        };
        let budget = 2_500;
        let mut cursor = 0;
        let mut observed = Vec::new();
        loop {
            let page = fit_output_snapshot_event(terminal_id, cursor, snapshot.clone(), 64, budget)
                .expect("a single frame fits");
            let AgentEvent::OutputSnapshot {
                frames, next_seq, ..
            } = page
            else {
                panic!("expected output snapshot");
            };
            let mut counter = ByteCounter::default();
            serde_json::to_writer(
                &mut counter,
                &AgentEvent::OutputSnapshot {
                    terminal_id,
                    frames: frames.clone(),
                    next_seq,
                    oldest_seq: 1,
                    gap: false,
                },
            )
            .unwrap();
            assert!(counter.0 <= budget);
            if frames.is_empty() {
                break;
            }
            assert_eq!(next_seq, frames.last().unwrap().sequence + 1);
            observed.extend(frames.iter().map(|frame| frame.sequence));
            cursor = next_seq - 1;
            if cursor == 6 {
                break;
            }
        }
        assert_eq!(observed, vec![1, 2, 3, 4, 5, 6]);
    }

    #[test]
    fn empty_snapshot_page_tracks_current_head_for_an_ahead_of_head_cursor() {
        let terminal_id = Uuid::now_v7();
        let empty = fit_output_snapshot_event(
            terminal_id,
            100,
            OutputSnapshot {
                frames: Vec::new(),
                next_sequence: 6,
                oldest_sequence: 6,
                gap: false,
            },
            64,
            MIN_OUTBOUND_BYTES_PER_CONNECTION,
        )
        .expect("empty snapshot page fits");

        let AgentEvent::OutputSnapshot {
            frames, next_seq, ..
        } = empty
        else {
            panic!("expected empty output snapshot");
        };
        assert!(frames.is_empty());
        assert_eq!(next_seq, 6, "empty page must report the current head");

        let future = fit_output_snapshot_event(
            terminal_id,
            next_seq.saturating_sub(1),
            OutputSnapshot {
                frames: vec![rterm_protocol::OutputFrame {
                    sequence: 6,
                    data_b64: "future-output".into(),
                }],
                next_sequence: 7,
                oldest_sequence: 6,
                gap: false,
            },
            64,
            MIN_OUTBOUND_BYTES_PER_CONNECTION,
        )
        .expect("future output page fits");
        let AgentEvent::OutputSnapshot {
            frames, next_seq, ..
        } = future
        else {
            panic!("expected future output snapshot");
        };
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].sequence, 6);
        assert_eq!(next_seq, 7);
    }

    #[test]
    fn output_snapshot_rejects_a_single_frame_that_cannot_fit() {
        let error = fit_output_snapshot_event(
            Uuid::now_v7(),
            0,
            OutputSnapshot {
                frames: vec![rterm_protocol::OutputFrame {
                    sequence: 1,
                    data_b64: "x".repeat(4_000),
                }],
                next_sequence: 2,
                oldest_sequence: 1,
                gap: false,
            },
            64,
            1_024,
        )
        .expect_err("oversized single frame rejected");
        assert!(error.to_string().contains("one output frame exceeds"));
    }

    #[test]
    fn connection_admission_permits_cap_live_handlers() {
        let limits = ServerLimits::new(2, DEFAULT_OUTBOUND_BYTES_PER_CONNECTION);
        let slots = Arc::new(Semaphore::new(limits.max_connections()));
        let first = try_connection_permit(&slots).expect("first connection admitted");
        let second = try_connection_permit(&slots).expect("second connection admitted");
        assert!(try_connection_permit(&slots).is_none());
        drop(first);
        assert!(try_connection_permit(&slots).is_some());
        drop(second);
    }

    #[tokio::test]
    async fn slow_broadcast_reader_replays_from_ring_while_healthy_reader_progresses() {
        let manager = TerminalManager::new(
            "slow-viewer-test".into(),
            std::env::consts::OS.into(),
            std::env::consts::ARCH.into(),
            8 * 1024 * 1024,
            1,
        );
        let shell = if cfg!(windows) {
            std::env::var("COMSPEC").unwrap_or_else(|_| "cmd.exe".into())
        } else {
            "/bin/sh".into()
        };
        let info = manager
            .create_terminal("slow-viewer".into(), Some(shell), None, 100, 24)
            .await
            .expect("create PTY for slow-viewer test");
        let terminal = manager
            .get_terminal(info.terminal_id)
            .await
            .expect("get test PTY");
        tokio::time::sleep(Duration::from_millis(100)).await;

        let after_seq = terminal.info().last_output_seq;
        let mut slow_reader = terminal.subscribe_output();
        let mut healthy_reader = terminal.subscribe_output();
        let payload = vec![b'R'; crate::MAX_OUTPUT_FRAME_BYTES];
        let encoded_payload = B64.encode(&payload);
        let mut injected_sequences = Vec::with_capacity(300);

        for _ in 0..300 {
            terminal.publish_output(&payload);
            loop {
                match healthy_reader.try_recv() {
                    Ok(frame) if frame.data_b64 == encoded_payload => {
                        injected_sequences.push(frame.sequence);
                        break;
                    }
                    Ok(_) => {}
                    Err(broadcast::error::TryRecvError::Empty) => {
                        panic!("healthy output observer did not receive published frame");
                    }
                    Err(broadcast::error::TryRecvError::Lagged(skipped)) => {
                        panic!("healthy output observer unexpectedly lagged by {skipped}");
                    }
                    Err(broadcast::error::TryRecvError::Closed) => {
                        panic!("healthy output broadcast channel closed unexpectedly");
                    }
                }
            }
        }

        assert_eq!(injected_sequences.len(), 300);
        assert!(
            matches!(
                slow_reader.recv().await,
                Err(broadcast::error::RecvError::Lagged(skipped)) if skipped > 0
            ),
            "the stalled reader must fall behind the bounded broadcast channel"
        );

        let through_seq = terminal.info().last_output_seq;
        let (raw_tx, mut event_rx) = mpsc::channel::<QueuedEvent>(512);
        let event_tx = EventSender::new(raw_tx, MIN_OUTBOUND_BYTES_PER_CONNECTION);
        let drain_task = tokio::spawn(async move {
            let mut replayed_sequences = Vec::new();
            let mut gap_seen = false;
            while let Some(queued) = event_rx.recv().await {
                let Message::Text(ref text) = queued.message else {
                    panic!("expected a text replay event");
                };
                match serde_json::from_str::<AgentEvent>(text).expect("valid replay event") {
                    AgentEvent::Output { frame, .. } => {
                        replayed_sequences.push(frame.sequence);
                    }
                    AgentEvent::OutputGap { .. } => gap_seen = true,
                    other => panic!("unexpected replay event: {other:?}"),
                }
                drop(queued);
            }
            (replayed_sequences, gap_seen)
        });

        let replayed_through = replay_output_until(
            info.terminal_id,
            &terminal,
            &event_tx,
            after_seq,
            through_seq,
        )
        .await
        .expect("slow observer replays from the retained ring");
        drop(event_tx);
        let (replayed_sequences, gap_seen) = drain_task.await.expect("replay drain task");
        assert_eq!(replayed_through, through_seq);
        assert!(!gap_seen, "retained output should cover this replay window");
        for sequence in injected_sequences {
            assert!(
                replayed_sequences.contains(&sequence),
                "slow observer replay omitted frame {sequence}"
            );
        }

        manager
            .close_terminal(info.terminal_id)
            .await
            .expect("close slow-viewer test PTY");
    }

    struct GateSink {
        entered: Option<tokio::sync::oneshot::Sender<()>>,
        release: tokio::sync::oneshot::Receiver<()>,
        fail: bool,
    }

    impl futures_util::Sink<Message> for GateSink {
        type Error = std::io::Error;

        fn poll_ready(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            if let Some(entered) = self.entered.take() {
                let _ = entered.send(());
            }
            match std::pin::Pin::new(&mut self.release).poll(cx) {
                std::task::Poll::Pending => std::task::Poll::Pending,
                std::task::Poll::Ready(Ok(())) if self.fail => std::task::Poll::Ready(Err(
                    std::io::Error::new(std::io::ErrorKind::BrokenPipe, "injected sink failure"),
                )),
                std::task::Poll::Ready(Ok(())) => std::task::Poll::Ready(Ok(())),
                std::task::Poll::Ready(Err(_)) => std::task::Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "sink gate dropped",
                ))),
            }
        }

        fn start_send(self: std::pin::Pin<&mut Self>, _item: Message) -> std::io::Result<()> {
            Ok(())
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn poll_close(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn writer_keeps_byte_permit_during_pending_sink_and_releases_on_all_exits() {
        for outcome in ["success", "error", "cancel"] {
            let (raw_tx, rx) = mpsc::channel::<QueuedEvent>(2);
            let tx = EventSender::new(raw_tx, 1024);
            let budget = tx.available_bytes();
            tx.send(output_event(600)).await.expect("queue event");

            let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = tokio::sync::oneshot::channel();
            let sink = GateSink {
                entered: Some(entered_tx),
                release: release_rx,
                fail: outcome == "error",
            };
            let writer = tokio::spawn(writer_loop(sink, rx));

            tokio::time::timeout(Duration::from_secs(1), entered_rx)
                .await
                .expect("writer reached pending sink")
                .expect("sink entry signal");
            assert!(
                tx.available_bytes() < budget,
                "queued event permit must remain held while sink is pending ({outcome})"
            );

            if outcome == "cancel" {
                writer.abort();
                let _ = writer.await;
            } else {
                let _ = release_tx.send(());
                if outcome == "error" {
                    let writer_result = tokio::time::timeout(Duration::from_secs(1), writer)
                        .await
                        .expect("writer exits after sink error")
                        .expect("writer task joins");
                    assert!(
                        writer_result.is_err(),
                        "sink failure must propagate out of the writer task"
                    );
                } else {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    writer.abort();
                    let _ = writer.await;
                }
            }
            assert_eq!(
                tx.available_bytes(),
                budget,
                "queued event permit released after {outcome}"
            );
        }
    }

    #[tokio::test]
    async fn outbound_event_permits_are_held_until_writer_consumes_the_event() {
        let (raw_tx, mut rx) = mpsc::channel::<QueuedEvent>(8);
        let tx = EventSender::new(raw_tx, 1024);
        let budget = tx.available_bytes();

        tx.send(output_event(600)).await.expect("queue first event");
        let after_first = tx.available_bytes();
        assert!(after_first < budget);

        let pending_sender = tx.clone();
        let pending = tokio::spawn(async move { pending_sender.send(output_event(600)).await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            !pending.is_finished(),
            "second event must wait for byte permits"
        );

        let first_queued = rx.recv().await.expect("first queued event");
        drop(first_queued);
        tokio::time::timeout(Duration::from_secs(1), pending)
            .await
            .expect("second send unblocked after first write")
            .expect("second sender task joined")
            .expect("second event queued");

        let second_queued = rx.recv().await.expect("second queued event");
        drop(second_queued);
        assert_eq!(tx.available_bytes(), budget);
    }

    #[tokio::test]
    async fn oversized_outbound_event_is_rejected_explicitly() {
        let (raw_tx, _rx) = mpsc::channel::<QueuedEvent>(4);
        let tx = EventSender::new(raw_tx, 1024);
        let error = tx
            .send(output_event(2048))
            .await
            .expect_err("single event exceeds configured byte budget");
        assert!(
            error
                .to_string()
                .contains("exceeds per-connection byte budget")
        );
        assert_eq!(tx.available_bytes(), 1024);
    }
}

#[cfg(test)]
mod integration_tests {
    use super::*;
    use crate::TerminalManager;
    use base64::engine::general_purpose::STANDARD as B64;
    use http::{HeaderValue, header::AUTHORIZATION};
    use rterm_protocol::AgentRequest;
    use tokio_tungstenite::{connect_async, tungstenite::client::IntoClientRequest};
    use uuid::Uuid;

    async fn next_json<S>(socket: &mut WebSocketStream<S>) -> AgentEvent
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        loop {
            let message = tokio::time::timeout(std::time::Duration::from_secs(10), socket.next())
                .await
                .expect("agent event timeout")
                .expect("agent closed")
                .expect("WebSocket read");
            if let Message::Text(text) = message {
                return serde_json::from_str(&text).expect("valid agent JSON event");
            }
        }
    }

    async fn assert_websocket_closed<S>(socket: &mut WebSocketStream<S>)
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            assert!(
                !remaining.is_zero(),
                "server should close oversized-event connection"
            );
            let next = tokio::time::timeout(remaining, socket.next())
                .await
                .expect("server should close oversized-event connection");
            match next {
                None | Some(Err(_)) | Some(Ok(Message::Close(_))) => return,
                Some(Ok(Message::Ping(payload))) => {
                    socket
                        .send(Message::Pong(payload))
                        .await
                        .expect("pong before close");
                }
                Some(Ok(_)) => {
                    // Already-queued events may arrive before the server tears
                    // down the failed connection. Keep reading until close.
                }
            }
        }
    }

    #[tokio::test]
    async fn oversized_read_output_and_attachment_events_close_the_connection() {
        let manager = TerminalManager::new(
            "outbound-overflow-test".into(),
            std::env::consts::OS.into(),
            std::env::consts::ARCH.into(),
            64 * 1024,
            1,
        );
        let shell = if cfg!(windows) {
            std::env::var("COMSPEC").unwrap_or_else(|_| "cmd.exe".into())
        } else {
            "/bin/sh".into()
        };
        let info = manager
            .create_terminal("outbound-overflow".into(), Some(shell), None, 100, 24)
            .await
            .expect("create overflow-test PTY");
        let terminal = manager
            .get_terminal(info.terminal_id)
            .await
            .expect("get overflow-test PTY");
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind overflow-test agent");
        let address = listener.local_addr().expect("overflow-test address");
        let endpoint = format!("ws://{address}/ws");
        let token = "overflow-test-token-0123456789abcdef";
        let limits = ServerLimits {
            max_connections: 2,
            max_outbound_bytes_per_connection: 2 * 1024,
            max_total_outbound_bytes: 4 * 1024,
        };
        let server_manager = manager.clone();
        let server = tokio::spawn(async move {
            let _ = serve_with_limits(listener, token.into(), server_manager, limits).await;
        });

        let first_cursor = terminal.info().last_output_seq;
        terminal.publish_output(&vec![b'R'; crate::MAX_OUTPUT_FRAME_BYTES]);
        let mut read_request = endpoint.as_str().into_client_request().expect("request");
        read_request.headers_mut().insert(
            AUTHORIZATION,
            HeaderValue::from_static("Bearer overflow-test-token-0123456789abcdef"),
        );
        let (mut read_client, _) = connect_async(read_request)
            .await
            .expect("read-output client connects");
        assert!(matches!(
            next_json(&mut read_client).await,
            AgentEvent::Hello { .. }
        ));
        read_client
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::ReadOutput {
                    terminal_id: info.terminal_id,
                    after_seq: first_cursor,
                    max_frames: MAX_OUTPUT_SNAPSHOT_FRAMES,
                })
                .expect("serialize read-output request")
                .into(),
            ))
            .await
            .expect("send read-output request");
        assert_websocket_closed(&mut read_client).await;

        let attach_cursor = terminal.info().last_output_seq;
        let mut attach_request = endpoint.as_str().into_client_request().expect("request");
        attach_request.headers_mut().insert(
            AUTHORIZATION,
            HeaderValue::from_static("Bearer overflow-test-token-0123456789abcdef"),
        );
        let (mut attach_client, _) = connect_async(attach_request)
            .await
            .expect("attachment client connects");
        assert!(matches!(
            next_json(&mut attach_client).await,
            AgentEvent::Hello { .. }
        ));
        attach_client
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::Attach {
                    terminal_id: info.terminal_id,
                    after_seq: attach_cursor,
                })
                .expect("serialize attach request")
                .into(),
            ))
            .await
            .expect("send attach request");
        assert!(matches!(
            next_json(&mut attach_client).await,
            AgentEvent::Attached { terminal_id, .. } if terminal_id == info.terminal_id
        ));

        terminal.publish_output(&vec![b'S'; crate::MAX_OUTPUT_FRAME_BYTES]);
        assert_websocket_closed(&mut attach_client).await;

        manager
            .close_terminal(info.terminal_id)
            .await
            .expect("close overflow-test PTY");
        server.abort();
    }

    #[tokio::test]
    async fn authenticated_protocol_creates_attaches_detaches_and_keeps_pty_alive() {
        let manager = TerminalManager::new(
            "integration-test".into(),
            std::env::consts::OS.into(),
            std::env::consts::ARCH.into(),
            64 * 1024,
            16,
        );
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test agent");
        let address = listener.local_addr().expect("test agent address");
        let token = "integration-test-token-0123456789abcdef".to_owned();
        let server_manager = manager.clone();
        let server_token = token.clone();
        let server_task = tokio::spawn(async move {
            let _ = serve(listener, server_token, server_manager).await;
        });

        let endpoint = format!("ws://{address}/ws");
        let mut request = endpoint.into_client_request().expect("WebSocket request");
        request.headers_mut().insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}")).expect("valid auth header"),
        );
        let (mut socket, _) = connect_async(request)
            .await
            .expect("authenticated connection");

        match next_json(&mut socket).await {
            AgentEvent::Hello { runtime } => {
                assert_eq!(
                    runtime.runtime_instance_id,
                    manager.runtime_info().runtime_instance_id
                );
            }
            other => panic!("expected hello, got {other:?}"),
        }

        let create_id = Uuid::now_v7();
        socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::CreateTerminal {
                    request_id: create_id,
                    name: "integration-shell".into(),
                    ephemeral: false,
                    shell: None,
                    cwd: None,
                    cols: 100,
                    rows: 30,
                })
                .expect("serialize create")
                .into(),
            ))
            .await
            .expect("send create");

        let terminal = match next_json(&mut socket).await {
            AgentEvent::TerminalCreated { terminal } => terminal,
            AgentEvent::Error { code, message, .. } => {
                panic!("create failed ({code}): {message}")
            }
            other => panic!("unexpected create event: {other:?}"),
        };
        assert_eq!(
            terminal.runtime_instance_id,
            manager.runtime_info().runtime_instance_id
        );

        socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::Attach {
                    terminal_id: terminal.terminal_id,
                    after_seq: u64::MAX,
                })
                .expect("serialize attach")
                .into(),
            ))
            .await
            .expect("send attach");

        let attach_next_seq = match next_json(&mut socket).await {
            AgentEvent::Attached {
                terminal_id,
                next_seq,
                ..
            } => {
                assert_eq!(terminal_id, terminal.terminal_id);
                next_seq
            }
            other => panic!("expected attach acknowledgment, got {other:?}"),
        };

        let input_id = Uuid::now_v7();
        let command = if cfg!(windows) {
            b"Write-Output RTERM_PROTOCOL_E2E_OK\r\n".as_slice()
        } else {
            b"printf 'RTERM_PROTOCOL_E2E_OK\\n'\n".as_slice()
        };
        socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::Input {
                    terminal_id: terminal.terminal_id,
                    request_id: input_id,
                    data_b64: B64.encode(command),
                })
                .expect("serialize input")
                .into(),
            ))
            .await
            .expect("send input");

        let mut acknowledged = false;
        let mut output_seen = false;
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !(acknowledged && output_seen) {
                match next_json(&mut socket).await {
                    AgentEvent::InputAck {
                        terminal_id,
                        request_id,
                        accepted_bytes,
                        ..
                    } => {
                        assert_eq!(terminal_id, terminal.terminal_id);
                        assert_eq!(request_id, input_id);
                        assert_eq!(accepted_bytes, command.len());
                        acknowledged = true;
                    }
                    AgentEvent::Output { terminal_id, frame }
                        if terminal_id == terminal.terminal_id =>
                    {
                        assert!(
                            frame.sequence >= attach_next_seq,
                            "attach must resume at or after its advertised sequence cursor"
                        );
                        let bytes = B64.decode(frame.data_b64).expect("base64 output");
                        if String::from_utf8_lossy(&bytes).contains("RTERM_PROTOCOL_E2E_OK") {
                            output_seen = true;
                        }
                    }
                    AgentEvent::OutputGap { .. } => {}
                    other => panic!("unexpected event while waiting for PTY output: {other:?}"),
                }
            }
        })
        .await
        .expect("command output and input acknowledgment timeout");

        socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::Detach {
                    terminal_id: terminal.terminal_id,
                })
                .expect("serialize detach")
                .into(),
            ))
            .await
            .expect("send detach");
        let detached_terminal_id = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                match next_json(&mut socket).await {
                    AgentEvent::Detached { terminal_id } => break terminal_id,
                    AgentEvent::Output { terminal_id, .. }
                        if terminal_id == terminal.terminal_id =>
                    {
                        // PTY output already queued by the writer may
                        // precede the control acknowledgement on this
                        // multiplexed event stream.
                    }
                    AgentEvent::OutputGap { .. } => {}
                    other => panic!("unexpected event while waiting for detach: {other:?}"),
                }
            }
        })
        .await
        .expect("detach acknowledgement timeout");
        assert_eq!(detached_terminal_id, terminal.terminal_id);

        let still_alive = manager
            .get_terminal(terminal.terminal_id)
            .await
            .expect("PTY survives detach");
        assert_eq!(
            still_alive.info().status,
            rterm_protocol::TerminalStatus::Running
        );

        manager
            .close_terminal(terminal.terminal_id)
            .await
            .expect("close PTY");
        let _ = socket.close(None).await;
        server_task.abort();
    }

    #[tokio::test]
    async fn live_connection_limit_rejects_extra_client_and_releases_slot() {
        let manager = TerminalManager::new(
            "connection-cap-test".into(),
            std::env::consts::OS.into(),
            std::env::consts::ARCH.into(),
            64 * 1024,
            4,
        );
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test agent");
        let address = listener.local_addr().expect("test agent address");
        let endpoint = format!("ws://{address}/ws");
        let token = "connection-cap-test-token-0123456789abcdef";
        let server_manager = manager.clone();
        let server = tokio::spawn(async move {
            let limits = ServerLimits::with_total_outbound_bytes(
                1,
                DEFAULT_OUTBOUND_BYTES_PER_CONNECTION,
                DEFAULT_MAX_TOTAL_OUTBOUND_BYTES,
            );
            let _ = serve_with_limits(listener, token.into(), server_manager, limits).await;
        });

        let mut rejected_request = endpoint.as_str().into_client_request().expect("request");
        rejected_request.headers_mut().insert(
            AUTHORIZATION,
            HeaderValue::from_static("Bearer rejected-connection-cap-token"),
        );
        assert!(
            connect_async(rejected_request).await.is_err(),
            "unauthorized handshake must be rejected"
        );

        let mut first_request = endpoint.as_str().into_client_request().expect("request");
        first_request.headers_mut().insert(
            AUTHORIZATION,
            HeaderValue::from_static("Bearer connection-cap-test-token-0123456789abcdef"),
        );
        let (mut first, _) = connect_async(first_request)
            .await
            .expect("first client admitted");
        assert!(matches!(
            next_json(&mut first).await,
            AgentEvent::Hello { .. }
        ));

        let mut excess_request = endpoint.as_str().into_client_request().expect("request");
        excess_request.headers_mut().insert(
            AUTHORIZATION,
            HeaderValue::from_static("Bearer connection-cap-test-token-0123456789abcdef"),
        );
        assert!(
            connect_async(excess_request).await.is_err(),
            "second simultaneous client must be rejected by the live connection cap"
        );

        drop(first);
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        let mut replacement_request = endpoint.as_str().into_client_request().expect("request");
        replacement_request.headers_mut().insert(
            AUTHORIZATION,
            HeaderValue::from_static("Bearer connection-cap-test-token-0123456789abcdef"),
        );
        let (mut replacement, _) = connect_async(replacement_request)
            .await
            .expect("connection slot released after disconnect");
        assert!(matches!(
            next_json(&mut replacement).await,
            AgentEvent::Hello { .. }
        ));

        drop(replacement);
        server.abort();
    }

    #[tokio::test]
    async fn agent_rejects_wrong_bearer_token() {
        let manager = TerminalManager::new(
            "auth-test".into(),
            std::env::consts::OS.into(),
            std::env::consts::ARCH.into(),
            1024,
            16,
        );
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test agent");
        let address = listener.local_addr().expect("test agent address");
        let server_task = tokio::spawn(async move {
            let _ = serve(
                listener,
                "correct-test-token-0123456789abcdef".into(),
                manager,
            )
            .await;
        });

        let endpoint = format!("ws://{address}/ws");
        let mut request = endpoint.into_client_request().expect("WebSocket request");
        request.headers_mut().insert(
            AUTHORIZATION,
            HeaderValue::from_static("Bearer wrong-test-token"),
        );
        assert!(connect_async(request).await.is_err());
        server_task.abort();
    }

    #[tokio::test]
    async fn file_transfer_protocol_uploads_and_downloads_bounded_binary_chunks() {
        use sha2::{Digest, Sha256};
        use std::fs;

        fn digest_hex(bytes: &[u8]) -> String {
            let digest = Sha256::digest(bytes);
            digest.iter().map(|byte| format!("{byte:02x}")).collect()
        }

        let root = std::env::temp_dir().join(format!("rterm-protocol-files-{}", Uuid::now_v7()));
        fs::create_dir_all(&root).expect("create transfer test directory");
        let remote_path = root.join("artifact.bin");
        let payload: Vec<u8> = (0..(173 * 1024 + 19))
            .map(|index| ((index * 31 + 7) % 251) as u8)
            .collect();
        let expected_sha256 = digest_hex(&payload);

        let manager = TerminalManager::new(
            "file-transfer-integration".into(),
            std::env::consts::OS.into(),
            std::env::consts::ARCH.into(),
            64 * 1024,
            4,
        );
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind file-transfer test agent");
        let address = listener.local_addr().expect("file-transfer agent address");
        let token = "file-transfer-integration-token-0123456789abcdef".to_owned();
        let server_manager = manager.clone();
        let server_token = token.clone();
        let server = tokio::spawn(async move {
            let _ = serve(listener, server_token, server_manager).await;
        });

        let endpoint = format!("ws://{address}/ws");
        let mut request = endpoint.into_client_request().expect("WebSocket request");
        request.headers_mut().insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}")).expect("auth header"),
        );
        let (mut socket, _) = connect_async(request)
            .await
            .expect("authenticated transfer connection");
        assert!(matches!(
            next_json(&mut socket).await,
            AgentEvent::Hello { .. }
        ));

        let upload_request_id = Uuid::now_v7();
        socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::FileUploadStart {
                    request_id: upload_request_id,
                    path: remote_path.to_string_lossy().into_owned(),
                    total_bytes: payload.len() as u64,
                    mode: Some(0o640),
                    chunk_bytes: 32 * 1024,
                })
                .expect("serialize upload start")
                .into(),
            ))
            .await
            .expect("send upload start");
        let upload_transfer_id = match next_json(&mut socket).await {
            AgentEvent::FileTransferReady {
                request_id,
                transfer_id,
                total_bytes,
                chunk_bytes,
                ..
            } => {
                assert_eq!(request_id, upload_request_id);
                assert_eq!(total_bytes, payload.len() as u64);
                assert_eq!(chunk_bytes, 32 * 1024);
                transfer_id
            }
            other => panic!("unexpected upload-ready event: {other:?}"),
        };

        let upload_chunk_count = payload.chunks(32 * 1024).count();
        for chunk in payload.chunks(32 * 1024) {
            socket
                .send(Message::Binary(chunk.to_vec().into()))
                .await
                .expect("send binary upload chunk");
        }
        assert!(upload_chunk_count > 1);

        socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::FileUploadCommit {
                    request_id: upload_request_id,
                    transfer_id: upload_transfer_id,
                    sha256: expected_sha256.clone(),
                })
                .expect("serialize upload commit")
                .into(),
            ))
            .await
            .expect("send upload commit");
        match next_json(&mut socket).await {
            AgentEvent::FileTransferComplete {
                request_id,
                transfer_id,
                total_bytes,
                sha256,
                ..
            } => {
                assert_eq!(request_id, upload_request_id);
                assert_eq!(transfer_id, upload_transfer_id);
                assert_eq!(total_bytes, payload.len() as u64);
                assert_eq!(sha256, expected_sha256);
            }
            other => panic!("unexpected upload-complete event: {other:?}"),
        }
        assert_eq!(fs::read(&remote_path).expect("read uploaded file"), payload);

        let download_request_id = Uuid::now_v7();
        socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::FileDownloadStart {
                    request_id: download_request_id,
                    path: remote_path.to_string_lossy().into_owned(),
                    chunk_bytes: 24 * 1024,
                })
                .expect("serialize download start")
                .into(),
            ))
            .await
            .expect("send download start");
        let (download_transfer_id, total_bytes, chunk_bytes, snapshot) =
            match next_json(&mut socket).await {
                AgentEvent::FileTransferReady {
                    request_id,
                    transfer_id,
                    total_bytes,
                    chunk_bytes,
                    snapshot,
                    ..
                } => {
                    assert_eq!(request_id, download_request_id);
                    assert_eq!(total_bytes, payload.len() as u64);
                    assert_eq!(chunk_bytes, 24 * 1024);
                    (transfer_id, total_bytes, chunk_bytes, snapshot)
                }
                other => panic!("unexpected download-ready event: {other:?}"),
            };

        let mut received = Vec::with_capacity(total_bytes as usize);
        let mut download_chunks = 0usize;
        while (received.len() as u64) < total_bytes {
            let message = tokio::time::timeout(std::time::Duration::from_secs(10), socket.next())
                .await
                .expect("download chunk timeout")
                .expect("agent disconnected during download")
                .expect("read download frame");
            match message {
                Message::Binary(bytes) => {
                    assert!(!bytes.is_empty());
                    assert!(bytes.len() <= chunk_bytes);
                    received.extend_from_slice(bytes.as_ref());
                    download_chunks += 1;
                }
                Message::Ping(payload) => {
                    socket.send(Message::Pong(payload)).await.expect("pong");
                }
                Message::Text(text) => {
                    let event: AgentEvent =
                        serde_json::from_str(&text).expect("valid event during download");
                    panic!("unexpected control event during binary download: {event:?}");
                }
                other => panic!("unexpected WebSocket frame during download: {other:?}"),
            }
        }
        assert!(download_chunks > 1);
        assert_eq!(received, payload);

        match next_json(&mut socket).await {
            AgentEvent::FileTransferComplete {
                request_id,
                transfer_id,
                total_bytes: completed_bytes,
                sha256,
                snapshot: completed_snapshot,
                ..
            } => {
                assert_eq!(request_id, download_request_id);
                assert_eq!(transfer_id, download_transfer_id);
                assert_eq!(completed_bytes, total_bytes);
                assert_eq!(sha256, expected_sha256);
                assert_eq!(completed_snapshot, snapshot);
            }
            other => panic!("unexpected download-complete event: {other:?}"),
        }

        let _ = socket.close(None).await;
        server.abort();
        fs::remove_dir_all(root).expect("remove transfer test directory");
    }

    #[tokio::test]
    async fn file_transfers_require_a_dedicated_connection_without_terminal_attachments() {
        let manager = TerminalManager::new(
            "dedicated-file-transfer".into(),
            std::env::consts::OS.into(),
            std::env::consts::ARCH.into(),
            64 * 1024,
            4,
        );
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind dedicated transfer test agent");
        let address = listener.local_addr().expect("agent address");
        let token = "dedicated-file-transfer-token-0123456789abcdef".to_owned();
        let server_manager = manager.clone();
        let server_token = token.clone();
        let server = tokio::spawn(async move {
            let _ = serve(listener, server_token, server_manager).await;
        });

        let endpoint = format!("ws://{address}/ws");
        let mut request = endpoint.into_client_request().expect("WebSocket request");
        request.headers_mut().insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}")).expect("auth header"),
        );
        let (mut socket, _) = connect_async(request)
            .await
            .expect("authenticated connection");
        assert!(matches!(
            next_json(&mut socket).await,
            AgentEvent::Hello { .. }
        ));

        let create_id = Uuid::now_v7();
        socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::CreateTerminal {
                    request_id: create_id,
                    name: "attached-shell".into(),
                    ephemeral: false,
                    shell: None,
                    cwd: None,
                    cols: 100,
                    rows: 30,
                })
                .expect("serialize create")
                .into(),
            ))
            .await
            .expect("send create");
        let terminal = match next_json(&mut socket).await {
            AgentEvent::TerminalCreated { terminal } => terminal,
            other => panic!("unexpected create result: {other:?}"),
        };

        socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::Attach {
                    terminal_id: terminal.terminal_id,
                    after_seq: 0,
                })
                .expect("serialize attach")
                .into(),
            ))
            .await
            .expect("send attach");
        let mut attached = false;
        while !attached {
            attached = matches!(
                next_json(&mut socket).await,
                AgentEvent::Attached { terminal_id, .. } if terminal_id == terminal.terminal_id
            );
        }

        let download_id = Uuid::now_v7();
        socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::FileDownloadStart {
                    request_id: download_id,
                    path: "/missing-but-must-not-be-opened".into(),
                    chunk_bytes: 1024,
                })
                .expect("serialize download")
                .into(),
            ))
            .await
            .expect("send download");
        let mut download_rejected = false;
        while !download_rejected {
            match next_json(&mut socket).await {
                AgentEvent::Error {
                    request_id: Some(id),
                    code,
                    ..
                } if id == download_id => {
                    assert_eq!(code, "file_transfer_requires_dedicated_connection");
                    download_rejected = true;
                }
                _ => {}
            }
        }

        let upload_id = Uuid::now_v7();
        socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::FileUploadStart {
                    request_id: upload_id,
                    path: "/tmp/not-created-by-test.bin".into(),
                    total_bytes: 0,
                    mode: None,
                    chunk_bytes: 1024,
                })
                .expect("serialize upload")
                .into(),
            ))
            .await
            .expect("send upload");
        let mut upload_rejected = false;
        while !upload_rejected {
            match next_json(&mut socket).await {
                AgentEvent::Error {
                    request_id: Some(id),
                    code,
                    ..
                } if id == upload_id => {
                    assert_eq!(code, "file_transfer_requires_dedicated_connection");
                    upload_rejected = true;
                }
                _ => {}
            }
        }

        socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::Close {
                    terminal_id: terminal.terminal_id,
                })
                .expect("serialize close")
                .into(),
            ))
            .await
            .expect("send close");
        let mut closed = false;
        while !closed {
            closed = matches!(
                next_json(&mut socket).await,
                AgentEvent::Closed { terminal_id } if terminal_id == terminal.terminal_id
            );
        }
        let _ = socket.close(None).await;
        server.abort();
    }
}

#[cfg(test)]
mod anonymous_auth_tests {
    use super::*;
    use http::{HeaderMap, HeaderValue, header::AUTHORIZATION};

    #[test]
    fn anonymous_policy_accepts_connections_without_authorization() {
        assert!(authorize_request(&HeaderMap::new(), None));
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, HeaderValue::from_static("Bearer irrelevant"));
        assert!(authorize_request(&headers, None));
    }

    #[test]
    fn bearer_policy_still_requires_exact_token() {
        let expected = Some("right-token-0123456789abcdef");
        assert!(!authorize_request(&HeaderMap::new(), expected));
        let mut wrong = HeaderMap::new();
        wrong.insert(AUTHORIZATION, HeaderValue::from_static("Bearer wrong"));
        assert!(!authorize_request(&wrong, expected));
        let mut correct = HeaderMap::new();
        correct.insert(
            AUTHORIZATION,
            HeaderValue::from_static("Bearer right-token-0123456789abcdef"),
        );
        assert!(authorize_request(&correct, expected));
    }
}

#[cfg(test)]
mod anonymous_colab_integration_tests {
    use super::*;
    use crate::TerminalManager;
    use rterm_protocol::AgentRequest;
    use sha2::{Digest, Sha256};
    use std::fs;
    use tokio_tungstenite::{connect_async, tungstenite::client::IntoClientRequest};

    async fn next_event<S>(socket: &mut WebSocketStream<S>) -> AgentEvent
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        loop {
            let message = tokio::time::timeout(std::time::Duration::from_secs(10), socket.next())
                .await
                .expect("anonymous agent event timeout")
                .expect("anonymous agent closed")
                .expect("read anonymous agent event");
            if let Message::Text(text) = message {
                return serde_json::from_str(&text).expect("valid anonymous agent event");
            }
        }
    }

    fn digest_hex(bytes: &[u8]) -> String {
        Sha256::digest(bytes)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }

    #[tokio::test]
    async fn anonymous_mode_allows_shared_shell_and_binary_file_transfer_without_auth() {
        let root = std::env::temp_dir().join(format!("rterm-anonymous-colab-{}", Uuid::now_v7()));
        fs::create_dir_all(&root).expect("create anonymous transfer test directory");
        let remote_path = root.join("anonymous-upload.bin");
        let payload = b"anonymous public Colab file-transfer round-trip".to_vec();
        let sha256 = digest_hex(&payload);

        let manager = TerminalManager::new(
            "anonymous-colab-integration".into(),
            std::env::consts::OS.into(),
            std::env::consts::ARCH.into(),
            64 * 1024,
            4,
        );
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind anonymous Colab test agent");
        let address = listener.local_addr().expect("anonymous test address");
        let server = tokio::spawn(async move {
            let _ = serve_anonymous_with_limits(listener, manager, ServerLimits::default()).await;
        });
        let endpoint = format!("ws://{address}/ws");
        let invalid_route = format!("ws://{address}/not-the-agent-route");
        assert!(
            connect_async(invalid_route).await.is_err(),
            "anonymous mode must not expose arbitrary WebSocket paths"
        );

        // First public client creates and closes a PTY. No Authorization header is sent.
        let request = endpoint
            .as_str()
            .into_client_request()
            .expect("shell WebSocket request");
        assert!(!request.headers().contains_key(AUTHORIZATION));
        let (mut shell_socket, _) = connect_async(request)
            .await
            .expect("anonymous shell connection");
        assert!(matches!(
            next_event(&mut shell_socket).await,
            AgentEvent::Hello { .. }
        ));
        let create_id = Uuid::now_v7();
        shell_socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::CreateTerminal {
                    request_id: create_id,
                    name: "public-room-shell".into(),
                    ephemeral: false,
                    shell: None,
                    cwd: None,
                    cols: 80,
                    rows: 24,
                })
                .expect("serialize anonymous terminal create")
                .into(),
            ))
            .await
            .expect("send anonymous terminal create");
        let terminal = match next_event(&mut shell_socket).await {
            AgentEvent::TerminalCreated { terminal } => terminal,
            other => panic!("unexpected anonymous terminal result: {other:?}"),
        };

        // A second unauthenticated visitor sees the same room and exact PTY ID.
        let observer_request = endpoint
            .as_str()
            .into_client_request()
            .expect("observer WebSocket request");
        let (mut observer_socket, _) = connect_async(observer_request)
            .await
            .expect("second anonymous visitor connects");
        assert!(matches!(
            next_event(&mut observer_socket).await,
            AgentEvent::Hello { .. }
        ));
        observer_socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::ListTerminals)
                    .expect("serialize shared-room listing")
                    .into(),
            ))
            .await
            .expect("request shared-room terminals");
        assert!(matches!(
            next_event(&mut observer_socket).await,
            AgentEvent::TerminalList { terminals }
                if terminals.iter().any(|item| item.terminal_id == terminal.terminal_id)
        ));
        let _ = observer_socket.close(None).await;

        shell_socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::Close {
                    terminal_id: terminal.terminal_id,
                })
                .expect("serialize anonymous close")
                .into(),
            ))
            .await
            .expect("send anonymous close");
        assert!(matches!(
            next_event(&mut shell_socket).await,
            AgentEvent::Closed { terminal_id } if terminal_id == terminal.terminal_id
        ));
        let _ = shell_socket.close(None).await;

        // A separate public WebSocket uses the same anonymous admission policy for files.
        let request = endpoint
            .into_client_request()
            .expect("file WebSocket request");
        assert!(!request.headers().contains_key(AUTHORIZATION));
        let (mut file_socket, _) = connect_async(request)
            .await
            .expect("anonymous file-transfer connection");
        assert!(matches!(
            next_event(&mut file_socket).await,
            AgentEvent::Hello { .. }
        ));

        let upload_id = Uuid::now_v7();
        file_socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::FileUploadStart {
                    request_id: upload_id,
                    path: remote_path.to_string_lossy().into_owned(),
                    total_bytes: payload.len() as u64,
                    mode: Some(0o600),
                    chunk_bytes: 1024,
                })
                .expect("serialize anonymous upload start")
                .into(),
            ))
            .await
            .expect("send anonymous upload start");
        let transfer_id = match next_event(&mut file_socket).await {
            AgentEvent::FileTransferReady {
                request_id,
                transfer_id,
                total_bytes,
                ..
            } => {
                assert_eq!(request_id, upload_id);
                assert_eq!(total_bytes, payload.len() as u64);
                transfer_id
            }
            other => panic!("unexpected anonymous upload-ready event: {other:?}"),
        };
        file_socket
            .send(Message::Binary(payload.clone().into()))
            .await
            .expect("send anonymous binary chunk");
        file_socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::FileUploadCommit {
                    request_id: upload_id,
                    transfer_id,
                    sha256: sha256.clone(),
                })
                .expect("serialize anonymous upload commit")
                .into(),
            ))
            .await
            .expect("send anonymous upload commit");
        assert!(matches!(
            next_event(&mut file_socket).await,
            AgentEvent::FileTransferComplete { request_id, total_bytes, sha256: actual, .. }
                if request_id == upload_id && total_bytes == payload.len() as u64 && actual == sha256
        ));
        assert_eq!(
            fs::read(&remote_path).expect("read uploaded anonymous file"),
            payload
        );

        let download_id = Uuid::now_v7();
        file_socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::FileDownloadStart {
                    request_id: download_id,
                    path: remote_path.to_string_lossy().into_owned(),
                    chunk_bytes: 1024,
                })
                .expect("serialize anonymous download start")
                .into(),
            ))
            .await
            .expect("send anonymous download start");
        let download_transfer_id = match next_event(&mut file_socket).await {
            AgentEvent::FileTransferReady {
                request_id,
                transfer_id,
                total_bytes,
                ..
            } => {
                assert_eq!(request_id, download_id);
                assert_eq!(total_bytes, payload.len() as u64);
                transfer_id
            }
            other => panic!("unexpected anonymous download-ready event: {other:?}"),
        };
        let binary = tokio::time::timeout(std::time::Duration::from_secs(10), file_socket.next())
            .await
            .expect("anonymous download data timeout")
            .expect("anonymous download connection closed")
            .expect("read anonymous download data");
        let downloaded = match binary {
            Message::Binary(bytes) => bytes,
            other => panic!("expected binary download frame, got {other:?}"),
        };
        assert_eq!(downloaded.as_ref(), payload);
        assert!(matches!(
            next_event(&mut file_socket).await,
            AgentEvent::FileTransferComplete { request_id, transfer_id, sha256: actual, .. }
                if request_id == download_id && transfer_id == download_transfer_id && actual == sha256
        ));

        let _ = file_socket.close(None).await;
        server.abort();
        fs::remove_dir_all(root).expect("remove anonymous transfer test directory");
    }

    #[tokio::test]
    async fn websocket_disconnect_closes_only_connection_owned_pty_and_reaps_child() {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;

        let manager = TerminalManager::new(
            "cleanup-test".into(),
            std::env::consts::OS.into(),
            std::env::consts::ARCH.into(),
            1024 * 1024,
            4,
        );
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind cleanup test agent");
        let address = listener.local_addr().expect("cleanup test address");
        let server_manager = manager.clone();
        let server = tokio::spawn(async move {
            let _ = serve_anonymous_with_limits(listener, server_manager, ServerLimits::default())
                .await;
        });
        let endpoint = format!("ws://{address}/ws");
        let request = endpoint
            .as_str()
            .into_client_request()
            .expect("cleanup test WebSocket request");
        let (mut socket, _) = tokio_tungstenite::connect_async(request)
            .await
            .expect("connect cleanup test client");
        assert!(matches!(
            next_event(&mut socket).await,
            AgentEvent::Hello { .. }
        ));

        let persistent_request_id = Uuid::now_v7();
        socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::CreateTerminal {
                    request_id: persistent_request_id,
                    name: "legacy-persistent-shell".into(),
                    ephemeral: false,
                    shell: None,
                    cwd: None,
                    cols: 80,
                    rows: 24,
                })
                .expect("serialize persistent PTY create")
                .into(),
            ))
            .await
            .expect("send persistent PTY create");
        let persistent = match next_event(&mut socket).await {
            AgentEvent::TerminalCreated { terminal } => terminal,
            other => panic!("unexpected persistent PTY result: {other:?}"),
        };

        let ephemeral_request_id = Uuid::now_v7();
        socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::CreateTerminal {
                    request_id: ephemeral_request_id,
                    name: "connection-owned-shell".into(),
                    ephemeral: true,
                    shell: None,
                    cwd: None,
                    cols: 80,
                    rows: 24,
                })
                .expect("serialize connection-owned PTY create")
                .into(),
            ))
            .await
            .expect("send connection-owned PTY create");
        let ephemeral = match next_event(&mut socket).await {
            AgentEvent::TerminalCreated { terminal } => terminal,
            other => panic!("unexpected connection-owned PTY result: {other:?}"),
        };

        let ephemeral_session = manager
            .get_terminal(ephemeral.terminal_id)
            .await
            .expect("retain PTY session to inspect child termination");
        socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::Attach {
                    terminal_id: ephemeral.terminal_id,
                    after_seq: 0,
                })
                .expect("serialize attach request")
                .into(),
            ))
            .await
            .expect("send attach request");
        assert!(matches!(
            next_event(&mut socket).await,
            AgentEvent::Attached { terminal_id, .. } if terminal_id == ephemeral.terminal_id
        ));

        // Drop the live WebSocket without sending Close or Detach.
        drop(socket);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if manager.get_terminal(ephemeral.terminal_id).await.is_err() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("server disconnect path must remove connection-owned PTY");
        assert!(
            manager.get_terminal(persistent.terminal_id).await.is_ok(),
            "legacy persistent PTY must survive client disconnect"
        );
        assert_eq!(
            ephemeral_session.info().status,
            rterm_protocol::TerminalStatus::Closed
        );
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let exited = ephemeral_session
                    .child
                    .lock()
                    .expect("lock exited child")
                    .try_wait()
                    .expect("inspect child process")
                    .is_some();
                if exited {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("connection-owned child process should exit after disconnect");

        server.abort();
        let _ = server.await;
        manager.shutdown().await;
    }

    #[tokio::test]
    async fn connection_owned_shell_exit_closes_and_reaps_child() {
        let manager = TerminalManager::new(
            "shell-exit-test".into(),
            std::env::consts::OS.into(),
            std::env::consts::ARCH.into(),
            1024 * 1024,
            4,
        );
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind shell-exit test agent");
        let address = listener.local_addr().expect("shell-exit test address");
        let server_manager = manager.clone();
        let server = tokio::spawn(async move {
            let _ = serve_anonymous_with_limits(listener, server_manager, ServerLimits::default())
                .await;
        });
        let endpoint = format!("ws://{address}/ws");
        let request = endpoint
            .as_str()
            .into_client_request()
            .expect("shell-exit WS request");
        let (mut socket, _) = tokio_tungstenite::connect_async(request)
            .await
            .expect("connect shell-exit client");
        assert!(matches!(
            next_event(&mut socket).await,
            AgentEvent::Hello { .. }
        ));

        let request_id = Uuid::now_v7();
        socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::CreateTerminal {
                    request_id,
                    name: "connection-owned-exit".into(),
                    ephemeral: true,
                    shell: None,
                    cwd: None,
                    cols: 80,
                    rows: 24,
                })
                .expect("serialize shell-exit PTY create")
                .into(),
            ))
            .await
            .expect("send shell-exit PTY create");
        let terminal = match next_event(&mut socket).await {
            AgentEvent::TerminalCreated { terminal } => terminal,
            other => panic!("unexpected shell-exit PTY result: {other:?}"),
        };
        let session = manager
            .get_terminal(terminal.terminal_id)
            .await
            .expect("retain exited child session");

        socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::Attach {
                    terminal_id: terminal.terminal_id,
                    after_seq: 0,
                })
                .expect("serialize shell-exit attach")
                .into(),
            ))
            .await
            .expect("send shell-exit attach");
        assert!(matches!(
            next_event(&mut socket).await,
            AgentEvent::Attached { terminal_id, .. } if terminal_id == terminal.terminal_id
        ));

        let exit_command: &[u8] = if cfg!(windows) {
            b"exit\r\n"
        } else {
            b"exit\n"
        };
        socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::Input {
                    terminal_id: terminal.terminal_id,
                    request_id: Uuid::now_v7(),
                    data_b64: B64.encode(exit_command),
                })
                .expect("serialize shell exit input")
                .into(),
            ))
            .await
            .expect("send shell exit input");

        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let exited = session
                    .child
                    .lock()
                    .expect("lock shell-exit child")
                    .try_wait()
                    .expect("inspect shell-exit child")
                    .is_some();
                if exited {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("default shell process should exit after receiving exit input");
        let exit_status = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                socket
                    .send(Message::Text(
                        serde_json::to_string(&AgentRequest::Status {
                            terminal_id: terminal.terminal_id,
                        })
                        .expect("serialize shell-exit status")
                        .into(),
                    ))
                    .await
                    .expect("request shell-exit status");
                match next_event(&mut socket).await {
                    AgentEvent::TerminalStatus { terminal: status }
                        if status.terminal_id == terminal.terminal_id =>
                    {
                        if matches!(
                            status.status,
                            rterm_protocol::TerminalStatus::Exited
                                | rterm_protocol::TerminalStatus::Closed
                        ) {
                            break status.status;
                        }
                    }
                    AgentEvent::Error { code, message, .. } => {
                        panic!("shell-exit error ({code}): {message}")
                    }
                    _ => {}
                }
            }
        })
        .await
        .expect("remote shell should report process exit");
        assert!(matches!(
            exit_status,
            rterm_protocol::TerminalStatus::Exited | rterm_protocol::TerminalStatus::Closed
        ));

        socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::Close {
                    terminal_id: terminal.terminal_id,
                })
                .expect("serialize exited shell close")
                .into(),
            ))
            .await
            .expect("close exited shell");
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                match next_event(&mut socket).await {
                    AgentEvent::Closed { terminal_id } if terminal_id == terminal.terminal_id => {
                        break;
                    }
                    AgentEvent::Error { code, message, .. } => {
                        panic!("shell close error ({code}): {message}");
                    }
                    _ => {} // Drain any final PTY output queued before the close acknowledgement.
                }
            }
        })
        .await
        .expect("agent should acknowledge close after forwarding remaining PTY output");
        assert!(manager.get_terminal(terminal.terminal_id).await.is_err());
        assert!(
            session
                .child
                .lock()
                .expect("lock exited child")
                .try_wait()
                .expect("inspect exited child")
                .is_some(),
            "remote exit must leave the child reaped"
        );

        drop(socket);
        server.abort();
        let _ = server.await;
        manager.shutdown().await;
    }

    #[tokio::test]
    async fn connection_owned_shell_creation_failure_leaves_no_session() {
        let manager = TerminalManager::new(
            "shell-create-failure-test".into(),
            std::env::consts::OS.into(),
            std::env::consts::ARCH.into(),
            1024 * 1024,
            4,
        );
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind create-failure agent");
        let address = listener.local_addr().expect("create-failure address");
        let server_manager = manager.clone();
        let server = tokio::spawn(async move {
            let _ = serve_anonymous_with_limits(listener, server_manager, ServerLimits::default())
                .await;
        });
        let endpoint = format!("ws://{address}/ws");
        let request = endpoint
            .as_str()
            .into_client_request()
            .expect("create-failure WS request");
        let (mut socket, _) = tokio_tungstenite::connect_async(request)
            .await
            .expect("connect create-failure client");
        assert!(matches!(
            next_event(&mut socket).await,
            AgentEvent::Hello { .. }
        ));

        let request_id = Uuid::now_v7();
        socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::CreateTerminal {
                    request_id,
                    name: "failed-connection-owned-shell".into(),
                    ephemeral: true,
                    shell: Some(format!("rterm-missing-shell-{}", Uuid::now_v7())),
                    cwd: None,
                    cols: 80,
                    rows: 24,
                })
                .expect("serialize failing shell create")
                .into(),
            ))
            .await
            .expect("send failing shell create");
        match next_event(&mut socket).await {
            AgentEvent::Error {
                request_id: Some(actual_id),
                code,
                ..
            } => {
                assert_eq!(actual_id, request_id);
                assert_eq!(code, "create_failed");
            }
            other => panic!("expected shell create failure, got {other:?}"),
        }
        assert!(
            manager.list_terminals().await.is_empty(),
            "failed PTY creation must not leave a registered session"
        );

        drop(socket);
        server.abort();
        let _ = server.await;
        manager.shutdown().await;
    }

    #[tokio::test]
    async fn websocket_explicit_close_reaps_connection_owned_pty() {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;

        let manager = TerminalManager::new(
            "explicit-close-test".into(),
            std::env::consts::OS.into(),
            std::env::consts::ARCH.into(),
            1024 * 1024,
            4,
        );
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind explicit-close test agent");
        let address = listener.local_addr().expect("explicit-close test address");
        let server_manager = manager.clone();
        let server = tokio::spawn(async move {
            let _ = serve_anonymous_with_limits(listener, server_manager, ServerLimits::default())
                .await;
        });
        let endpoint = format!("ws://{address}/ws");
        let request = endpoint
            .as_str()
            .into_client_request()
            .expect("explicit-close WebSocket request");
        let (mut socket, _) = tokio_tungstenite::connect_async(request)
            .await
            .expect("connect explicit-close client");
        assert!(matches!(
            next_event(&mut socket).await,
            AgentEvent::Hello { .. }
        ));

        let request_id = Uuid::now_v7();
        socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::CreateTerminal {
                    request_id,
                    name: "explicit-close-shell".into(),
                    ephemeral: true,
                    shell: None,
                    cwd: None,
                    cols: 80,
                    rows: 24,
                })
                .expect("serialize connection-owned PTY create")
                .into(),
            ))
            .await
            .expect("send connection-owned PTY create");
        let terminal = match next_event(&mut socket).await {
            AgentEvent::TerminalCreated { terminal } => terminal,
            other => panic!("unexpected PTY create response: {other:?}"),
        };
        let session = manager
            .get_terminal(terminal.terminal_id)
            .await
            .expect("retain PTY to observe child exit");

        socket
            .send(Message::Text(
                serde_json::to_string(&AgentRequest::Close {
                    terminal_id: terminal.terminal_id,
                })
                .expect("serialize close")
                .into(),
            ))
            .await
            .expect("send explicit close");
        assert!(matches!(
            next_event(&mut socket).await,
            AgentEvent::Closed { terminal_id } if terminal_id == terminal.terminal_id
        ));
        assert!(
            manager.get_terminal(terminal.terminal_id).await.is_err(),
            "explicit Close must remove the session from the manager"
        );
        assert_eq!(
            session.info().status,
            rterm_protocol::TerminalStatus::Closed
        );
        assert!(
            session
                .child
                .lock()
                .expect("lock child")
                .try_wait()
                .expect("inspect child")
                .is_some(),
            "explicit Close must reap the PTY child before acknowledging"
        );

        drop(socket);
        server.abort();
        let _ = server.await;
        manager.shutdown().await;
    }

    #[tokio::test]
    async fn cancellation_during_owned_shell_cleanup_retains_id_for_drop_fallback() {
        let manager = TerminalManager::new(
            "cleanup-cancel-test".into(),
            std::env::consts::OS.into(),
            std::env::consts::ARCH.into(),
            1024 * 1024,
            4,
        );
        let terminal = manager
            .create_terminal("cancelled-cleanup-shell".into(), None, None, 80, 24)
            .await
            .expect("create connection-owned cleanup test PTY");
        let session = manager
            .get_terminal(terminal.terminal_id)
            .await
            .expect("retain PTY session");
        let ids = Arc::new(StdMutex::new(HashSet::from([terminal.terminal_id])));
        let cleanup = ConnectionOwnedTerminalCleanup {
            manager: manager.clone(),
            terminal_ids: Arc::clone(&ids),
        };

        // Hold the child lock on a dedicated blocking thread so the async
        // cleanup is suspended in its termination worker without holding a
        // synchronous MutexGuard across an await in this test task.
        let (lock_acquired_tx, lock_acquired_rx) = tokio::sync::oneshot::channel();
        let (release_lock_tx, release_lock_rx) = std::sync::mpsc::channel();
        let lock_session = Arc::clone(&session);
        let child_lock_thread = std::thread::Builder::new()
            .name("rterm-test-child-lock".into())
            .spawn(move || {
                let _child_lock = lock_session.child.lock().expect("hold PTY child lock");
                let _ = lock_acquired_tx.send(());
                let _ = release_lock_rx.recv();
            })
            .expect("start PTY child-lock thread");
        lock_acquired_rx
            .await
            .expect("child lock acquired before cleanup starts");

        let cleanup_task = tokio::spawn(async move {
            let mut cleanup = cleanup;
            cleanup.close_all().await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        cleanup_task.abort();
        let _ = cleanup_task.await;
        // Dropping the cancelled cleanup guard transfers its IDs to the
        // fallback task. Releasing the lock lets that retry finish.
        release_lock_tx.send(()).expect("release PTY child lock");
        child_lock_thread
            .join()
            .expect("join PTY child-lock thread");
        assert!(
            ids.lock().expect("inspect owned terminal set").is_empty(),
            "Drop fallback must take ownership of the pending TerminalId"
        );

        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if manager.get_terminal(terminal.terminal_id).await.is_err() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("Drop fallback must finish the cancelled PTY cleanup");
        assert_eq!(
            session.info().status,
            rterm_protocol::TerminalStatus::Closed
        );
        assert!(
            session
                .child
                .lock()
                .expect("inspect child")
                .try_wait()
                .expect("reap child")
                .is_some(),
            "cancelled cleanup fallback must reap the child"
        );
        assert!(
            ids.lock().expect("inspect remaining IDs").is_empty(),
            "successfully cleaned PTY ID must be removed"
        );
        manager.shutdown().await;
    }
}
