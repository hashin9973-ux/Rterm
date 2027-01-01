use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const PROTOCOL_VERSION: u16 = 1;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RuntimeInfo {
    pub runtime_instance_id: Uuid,
    pub agent_version: String,
    pub protocol_version: u16,
    pub hostname: String,
    pub os: String,
    pub architecture: String,
    pub capabilities: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TerminalStatus {
    Creating,
    Running,
    Detached,
    Exited,
    Failed,
    Lost,
    Closed,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TerminalInfo {
    pub terminal_id: Uuid,
    pub runtime_instance_id: Uuid,
    pub name: String,
    pub shell: String,
    pub cwd: String,
    pub status: TerminalStatus,
    pub created_at_unix_ms: u64,
    pub last_output_seq: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OutputFrame {
    pub sequence: u64,
    pub data_b64: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AgentRequest {
    Ping,
    RuntimeInfo,
    ListTerminals,
    CreateTerminal {
        request_id: Uuid,
        name: String,
        /// The agent owns this shell for the lifetime of this WebSocket connection.
        #[serde(default)]
        ephemeral: bool,
        shell: Option<String>,
        cwd: Option<String>,
        cols: u16,
        rows: u16,
    },
    Attach {
        terminal_id: Uuid,
        after_seq: u64,
    },
    Detach {
        terminal_id: Uuid,
    },
    ReadOutput {
        terminal_id: Uuid,
        after_seq: u64,
        max_frames: usize,
    },
    Input {
        terminal_id: Uuid,
        request_id: Uuid,
        data_b64: String,
    },
    Resize {
        terminal_id: Uuid,
        cols: u16,
        rows: u16,
    },
    Close {
        terminal_id: Uuid,
    },
    Status {
        terminal_id: Uuid,
    },
    /// Begin a streamed upload. Subsequent WebSocket binary frames are file chunks.
    FileUploadStart {
        request_id: Uuid,
        path: String,
        total_bytes: u64,
        mode: Option<u32>,
        chunk_bytes: usize,
    },
    /// Atomically commit the upload after all binary chunks have arrived.
    FileUploadCommit {
        request_id: Uuid,
        transfer_id: Uuid,
        sha256: String,
    },
    /// Stream a remote regular file as independent binary WebSocket frames.
    FileDownloadStart {
        request_id: Uuid,
        path: String,
        chunk_bytes: usize,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AgentEvent {
    Hello {
        runtime: RuntimeInfo,
    },
    Pong,
    Runtime {
        runtime: RuntimeInfo,
    },
    TerminalList {
        terminals: Vec<TerminalInfo>,
    },
    TerminalCreated {
        terminal: TerminalInfo,
    },
    Attached {
        terminal_id: Uuid,
        next_seq: u64,
        oldest_seq: u64,
        gap: bool,
    },
    Detached {
        terminal_id: Uuid,
    },
    Output {
        terminal_id: Uuid,
        frame: OutputFrame,
    },
    OutputSnapshot {
        terminal_id: Uuid,
        frames: Vec<OutputFrame>,
        next_seq: u64,
        oldest_seq: u64,
        gap: bool,
    },
    OutputGap {
        terminal_id: Uuid,
        requested_after_seq: u64,
        oldest_available_seq: u64,
    },
    InputAck {
        terminal_id: Uuid,
        request_id: Uuid,
        accepted_bytes: usize,
        duplicate: bool,
    },
    Resized {
        terminal_id: Uuid,
        cols: u16,
        rows: u16,
    },
    TerminalStatus {
        terminal: TerminalInfo,
    },
    Closed {
        terminal_id: Uuid,
    },
    /// Metadata for the following binary file chunks.
    FileTransferReady {
        request_id: Uuid,
        transfer_id: Uuid,
        total_bytes: u64,
        chunk_bytes: usize,
        mode: u32,
        snapshot: String,
    },
    /// Completion is sent only after integrity and snapshot checks pass.
    FileTransferComplete {
        request_id: Uuid,
        transfer_id: Uuid,
        total_bytes: u64,
        sha256: String,
        mode: u32,
        snapshot: String,
    },
    Error {
        request_id: Option<Uuid>,
        code: String,
        message: String,
    },
}

pub fn unix_time_ms() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn protocol_round_trips_tagged_messages() {
        let request = AgentRequest::CreateTerminal {
            request_id: Uuid::now_v7(),
            name: "build-linux".to_owned(),
            ephemeral: false,
            shell: Some("/bin/bash".to_owned()),
            cwd: Some("/tmp".to_owned()),
            cols: 120,
            rows: 40,
        };
        let json = serde_json::to_string(&request).expect("serialize");
        let decoded: AgentRequest = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(request, decoded);
    }

    #[test]
    fn file_transfer_control_messages_round_trip_without_embedding_payloads() {
        let request = AgentRequest::FileDownloadStart {
            request_id: Uuid::now_v7(),
            path: "/content/output.bin".into(),
            chunk_bytes: 1024 * 1024,
        };
        let json = serde_json::to_string(&request).expect("serialize request");
        assert!(!json.contains("data_b64"));
        assert_eq!(
            serde_json::from_str::<AgentRequest>(&json).unwrap(),
            request
        );

        let event = AgentEvent::FileTransferReady {
            request_id: Uuid::now_v7(),
            transfer_id: Uuid::now_v7(),
            total_bytes: 2 * 1024 * 1024 * 1024,
            chunk_bytes: 1024 * 1024,
            mode: 0o644,
            snapshot: "identity:size:modified".into(),
        };
        let json = serde_json::to_string(&event).expect("serialize metadata");
        assert!(json.contains("file_transfer_ready"));
        assert_eq!(serde_json::from_str::<AgentEvent>(&json).unwrap(), event);
    }

    #[test]
    fn terminal_ids_are_distinct_uuid_v7_values() {
        let first = Uuid::now_v7();
        let second = Uuid::now_v7();
        assert_ne!(first, second);
        assert_eq!(first.get_version_num(), 7);
        assert_eq!(second.get_version_num(), 7);
    }
}
