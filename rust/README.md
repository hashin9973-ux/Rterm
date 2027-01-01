# Rterm: multi-runtime terminal client and Linux PTY agent

Rterm is a Rust-native Windows control application and Linux PTY agent. It is a standalone terminal manager, not a protocol-specific AI integration.

## Core design

- One remote agent can own multiple independent PTY sessions.
- Every terminal has an immutable UUIDv7 TerminalId and a unique human-readable terminal name.
- A viewer can detach and reconnect without closing the remote PTY, while the same agent/runtime remains alive.
- PTY output is drained independently into bounded per-terminal rings and replayed by sequence cursor.
- Cursor underrun returns an explicit output-gap event.
- Input writes carry request IDs and acknowledgements; the client never automatically replays uncertain input.
- The Windows CLI persists runtime profiles and terminal metadata in SQLite.
- Runtime credentials are stored through the operating-system credential manager.
- The versioned JSON-over-WebSocket protocol accepts exact TerminalIds and can be used by other programs without requiring MCP or a specific agent framework.

The legacy Python client remains maintained separately. The native Windows client installer is the root-level install.ps1 script.

## Build

Install stable Rust and a C/C++ build toolchain.

From PowerShell in this directory:

    cargo fmt --all -- --check
    cargo test --workspace --locked
    cargo build --locked --release --workspace

Windows executables:

    target\release\rterm.exe
    target\release\rterm-agent.exe

Build the Linux agent on a Linux host or in WSL against the same source tree:

    cargo build --locked --release -p rterm-runtime --bin rterm-agent

## Start a Linux agent

Authenticated mode is the default for generic and SSH runtimes:

    rterm-agent --listen 127.0.0.1:7447 --token-file ~/.config/rterm/agent.token

For the disposable Linux runtime only, explicitly start the public shared-room mode:

    rterm-agent --listen 127.0.0.1:7447 --anonymous

Anonymous mode does not read or create the agent token file. The listener remains bound to loopback; cloudflared exposes it through the temporary tunnel. Every visitor to that public URL shares the same terminals and file-transfer access. Do not use this flag for an ACER/host-account agent or a multi-tenant server.

The agent creates a random token file if it does not exist in authenticated mode. On Unix it is mode 0600. It defaults to at most 32 terminals, 1 MiB maximum retained output per terminal and a 32 MiB runtime-wide retained PTY payload budget (`--max-sessions`, `--max-output-bytes` and `--max-total-output-bytes` adjust those limits). The total budget is divided evenly across the configured maximum session count, so the sum of all terminal replay-ring payload limits cannot exceed the runtime budget. An unused terminal share is not borrowed by another terminal.

The listener admits at most 16 concurrent TCP/WebSocket clients, including unauthenticated handshakes, with a 2 MiB requested per-connection serialized outbound-event budget and a 32 MiB runtime-wide outbound-event budget (`--max-connections`, `--max-outbound-bytes-per-connection` and `--max-total-outbound-bytes`). The runtime total is statically partitioned across the configured maximum connection count; an idle connection's unused share is not borrowed. The requested total is normalized to at least 16 KiB per configured connection, and each per-connection share is capped by the requested per-client maximum. The aggregate application-queue text ceiling is therefore bounded by the effective runtime total (default 32 MiB, maximum 256 MiB), not by the product of independently configured per-client maxima. The event count channel remains capped at 256 as a secondary limit. PTY output is split into 8 KiB frames so each individual Output event fits the minimum 16 KiB per-connection budget. OutputSnapshot responses are limited by both 64 frames and the exact serialized JSON byte budget. The response's `next_seq` is the exclusive cursor immediately after the returned page; use `next_seq - 1` as the next `after_seq` value and stop when a page contains no frames. If one serialized event is larger than the configured budget, the protocol handler rejects that event and ends the connection rather than bypassing the bound. Attach replay and broadcast-lag recovery read the terminal ring in batches of at most 64 frames, replay only through the captured high-water sequence, and emit OutputGap if the ring has evicted missed data. A slow viewer backpressures only its own bounded sender; the PTY reader and other viewers continue independently. Each connection has at most one attachment pump per TerminalId (the pump map is keyed by TerminalId), and the agent caps active terminal sessions at 256. A pump holds at most one 64-frame replay batch while awaiting sender capacity and fetches no next batch until that send step completes; the live broadcast path holds only its current frame. These pre-queue source frames and per-terminal broadcast copies are outside the serialized queue byte budget. This bounds producer count and lifetime, but the flags are not an exact process-RSS cap. Per-event byte permits remain held until the WebSocket sink write completes, errors, or is cancelled.

These limits cover retained decoded PTY payload and serialized per-connection application events, respectively. They do not claim to bound exact process RSS, Base64/frame overhead before queue admission, the per-terminal broadcast frame channel or kernel socket buffers. Those remain separate memory/backpressure boundaries. The listener must remain loopback-only. SSH forwarding retains bearer authentication. A temporary HTTPS tunnel provides WSS transport but no client authentication in anonymous mode; its public hostname is not private.

## Register a runtime

    rterm runtime add --name lab-ssh --endpoint ssh://user@linux-host:22/7447 --auth bearer
    rterm runtime add --name linux-temp --endpoint https://<temporary-host> --auth none --ttl 12h
    rterm runtime list
    rterm runtime default linux-temp

Endpoint schemes infer transport: ssh:// selects SSH forwarding; https:// and wss:// select WebSocket. HTTPS is normalized to secure WSS /ws. Plain ws:// is permitted only for loopback addresses. Use --transport websocket|ssh to override inference.

Bearer is the safe default and is stored in the OS credential manager. In interactive use, the token is requested through a hidden prompt. Scripts may supply exactly one token line through --token-stdin; tokens are never accepted in command arguments or endpoint URLs.

Transport, agent authentication and runtime lifetime are independent. No preset is required. --auth none is an explicit opt-in and creates an unauthenticated shared room. SSH currently requires Bearer agent authentication and retains strict OpenSSH host-key checking and public-key authentication.

### SSH endpoint and transport

The SSH endpoint form is ssh://[user@]host[:ssh-port][/agent-port]. The SSH port defaults to 22 and the remote agent port defaults to 7447. Rterm starts one system OpenSSH process for each active SSH-backed WebSocket operation and retains that process until the operation ends.

OpenSSH runs in stdio-forwarding mode with -W 127.0.0.1:agent-port. Its stdin/stdout carry the byte stream to the remote agent; there is no OpenSSH -L listener. Rterm creates a private loopback TCP socket pair, verifies that the accepted peer is its own client socket, and closes the temporary listening socket before sending the bearer-authenticated WebSocket handshake. The other side of the pair is bridged to the OpenSSH child pipes. This avoids relying on OpenSSH's verbose local-listener diagnostic as evidence of port ownership. Child stderr is continuously drained and discarded. Each connection owns a separate socket pair, bridge task and SSH child.

The SSH client is launched without a shell and with BatchMode, public-key-only authentication, StrictHostKeyChecking=yes, UpdateHostKeys=no, ForwardAgent=no, ExitOnForwardFailure=yes and ClearAllForwardings=yes. The Rterm-side socket pair and the remote direct-TCP destination are both loopback-only (127.0.0.1). Unknown or changed host keys are rejected; Rterm does not automatically trust ssh-keyscan output or perform trust-on-first-use. Before connecting, provision the host key in the normal user known_hosts file using a fingerprint verified through an independent trusted channel.

This initial integration disables SSH configuration loading (-F none), including both user and system ssh_config files. Host aliases, ProxyJump, ProxyCommand, custom config directives and config-specified identity files are not used. OpenSSH's built-in default identity-file locations and an already-configured local SSH authentication agent may still be used; IdentitiesOnly retains OpenSSH's default no setting. ForwardAgent=no prevents forwarding that agent to the remote host but does not disable local agent-based public-key authentication. Password and keyboard-interactive authentication are disabled; configure public-key authentication before registering the profile.

The remote rterm-agent must already be running on 127.0.0.1 under a supervisor independent of the SSH process, preferably a systemd user service. OpenSSH only carries the byte stream; it does not bootstrap or supervise the PTY agent. When the SSH transport disconnects, a surviving agent may keep PTYs alive for reattachment. If the agent process or host dies, the baseline PTYs may be lost. A tmux-backed recovery mode is not implemented or implied.

### Temporary Linux runtime notebook

The Linux Runtime notebook can run in a Linux x86-64 Jupyter environment. It starts the agent with --anonymous, exposes its loopback listener through a temporary HTTPS tunnel, and keeps the supervisor cell active until Stop runtime or interruption. Register the printed HTTPS origin with --auth none; no preset is involved. New local profiles use a renewable 12-hour TTL by default and are pruned automatically after expiry. No login, pairing code or Bearer token is used for this explicitly anonymous profile. Anyone who can reach the URL can operate every terminal and transfer files in the same runtime. Do not mount Google Drive, credentials or unrelated data into this public runtime. Stopping the supervisor cell terminates the agent and its runtime PTYs.

## Commands

    rterm                                      # interactive home menu on a TTY
    rterm --help
    rterm doctor

    rterm runtime add --name NAME --endpoint ENDPOINT [--transport websocket|ssh] [--auth bearer|none]
    rterm runtime list [--json]
    rterm runtime show NAME
    rterm runtime test NAME
    rterm runtime default [NAME]
    rterm runtime remove NAME

    rterm terminal [--runtime PROFILE]

The terminal command opens the selected runtime's default shell in the current PowerShell or Windows Terminal console. The client prints the PID and executable name of the local console-owning process first, creates the remote PTY and attaches over the same WebSocket. The remote agent chooses its default shell and working directory. No terminal name is entered or stored. Each shell is owned by its client connection and is closed on shell exit, Ctrl+] or client disconnect.

The interactive home menu exposes Open a remote shell, Runtimes, Files and transfers, Diagnostics, Settings and Help. A configured default runtime (or the only saved profile) is selected automatically. When multiple runtimes exist without a default, the user is asked to choose one.


## File transfer

File transfer is part of the native Rterm client and uses the same transport and agent-authentication policy as terminal control. File payloads travel as bounded binary WebSocket frames, not Base64 JSON or PTY keystrokes. A file transfer uses a dedicated WebSocket connection: the agent rejects upload/download requests on a connection that currently has terminal attachments, preventing file chunks from being confused with live terminal output. Each CLI file command opens its own connection. Anonymous mode does not add Authorization to these file-transfer connections.

Upload and download one file:

    rterm file upload model.zip /tmp/model.zip --runtime linux-temp
    rterm file download /tmp/output.zip output.zip --runtime linux-temp

The upload command reads the local file in 1 MiB chunks by default. The agent accepts chunks up to 8 MiB and atomically renames a sibling temporary file only after the declared byte count and SHA-256 match. The download command requests 1 MiB chunks by default (configurable with --chunk-bytes); the agent may reduce the chunk size to fit the connection's bounded outbound-byte budget. The client streams each chunk into a sibling local temporary file, verifies total size and SHA-256 against the completion event, preserves the remote POSIX mode where supported, and atomically replaces the destination only after successful verification. Interrupted, truncated, mutated or hash-mismatched transfers remove the temporary file and leave an existing destination untouched.

The current logical per-file limit is 2 GiB. Remote uploads also share a separate 2 GiB aggregate temporary-file staging budget across all connections; a new upload is rejected when its reservation would exceed that aggregate ceiling, and capacity is released on commit, abort or disconnect. The agent also caps aggregate in-flight upload staging at 2 GiB across all client connections, using 1 MiB rounded reservations; a new upload is rejected immediately while the aggregate budget is full. These limits are independent of chunk size and are not whole-file memory allocations. Relative remote paths resolve from the remote agent's working directory; absolute Linux paths are accepted. The parent directory must already exist. Only regular files are transferable; symbolic-link sources and destinations are rejected. Set the agent working directory to the directory you want relative paths to resolve from. The native transfer commands require a remote agent advertising the file_transfer capability; older agents must be updated before these commands can be used.

## Protocol for external agents

For generic and SSH agents, connect using an Authorization: Bearer header. For an agent started with `--anonymous`, connect without Authorization; anonymous mode accepts only the `/ws` route. The first event is a hello containing RuntimeInstanceId and the protocol version. Send JSON request envelopes with an exact TerminalId for terminal operations.

Example request:

    {"type":"list_terminals"}

Example attach request:

    {"type":"attach","terminal_id":"<uuid>","after_seq":0}

Example input request:

    {"type":"input","terminal_id":"<uuid>","request_id":"<uuid>","data_b64":"ZWNobw=="}

External clients must check the agent response and input acknowledgment. If a write acknowledgment is lost, report uncertain delivery; do not resend automatically. Protocol enums and typed request/event models are in crates/protocol.

## Reliability boundaries

- Shells created by Rterm's direct terminal command are connection-owned; normal WebSocket disconnect closes and reaps those PTY children. The local named-terminal catalogue UI is removed. Historical SQLite TerminalId/runtime-instance metadata is not deleted, and agent protocol operations for persistent/detached PTYs remain available to external clients.
- A baseline agent restart may lose PTYs. The application marks sessions lost; it does not fabricate a new shell under an old ID.
- Stopping the Linux notebook supervisor terminates the agent and its owned PTYs.
- Output is bounded in memory. A reader whose cursor predates the oldest retained frame receives OutputGap.
- An input write accepted by the agent but whose acknowledgment is lost is ambiguous. Rterm will not automatically resend it.

## Security

Generic and SSH agent modes require a bearer token on every WebSocket handshake. The local app stores those tokens in the OS credential manager; the agent stores its token in a restricted runtime file. The explicit `--anonymous` mode has no client authentication on shell or file-transfer WebSockets: anyone with the temporary tunnel URL gets full shared-room access. Use it only inside the disposable Linux runtime and do not mount Drive or unrelated credentials. The agent always binds to loopback; the tunnel provides WSS transport. This is public access, not private access.

The Linux runtime notebook, pinned agent download, user-local SHA-256-verified cloudflared install, temporary tunnel lifecycle and stop controls are implemented in ../notebooks/Rterm-Linux-Runtime.ipynb. SSH remote-agent bootstrap and supervision remain separate integration work. Runtime endpoints are defined by the endpoint scheme and agent-authentication setting.
