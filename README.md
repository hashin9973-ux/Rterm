# Rterm

Rterm is a native Rust terminal client for Windows and a multi-session PTY agent for Linux. It connects directly over WebSocket, preserves terminals across client disconnects while the remote agent remains alive, and includes native chunked file transfer.

## Quick start: Google Colab

1. Download **rterm.exe** from the [latest GitHub release](https://github.com/hashin9973-ux/Rterm/releases/latest).
2. Open [Rterm Colab bootstrap](https://colab.research.google.com/github/hashin9973-ux/Rterm/blob/main/notebooks/Rterm-Colab.ipynb).
3. Run the notebook's start cell. It downloads the pinned Linux agent, verifies its SHA-256, starts it on loopback, launches a Cloudflare Quick Tunnel and prints the public HTTPS URL.
4. In PowerShell, from the directory containing `rterm.exe`, register the URL:

```powershell
.\rterm.exe runtime add --name colab --provider colab --endpoint https://<your-quick-tunnel-host>
.\rterm.exe terminal create --runtime colab --name main --shell /bin/bash --cwd /content
.\rterm.exe terminal list --runtime colab
.\rterm.exe terminal attach --id <terminal-uuid>
```

The provider normalizes the URL to `wss://HOST/ws`. No login, pairing code, bearer token or client authorization header is used for this Colab profile.

## File transfer

```powershell
.\rterm.exe file upload --runtime colab .\input.zip /content/input.zip
.\rterm.exe file download --runtime colab /content/output.zip .\output.zip
```

Transfers use bounded binary WebSocket frames. Uploads and downloads verify the whole-file SHA-256; local destinations are replaced only after successful verification.

## Public-room security model

Colab mode is intentionally unauthenticated. **Anyone who has the Quick Tunnel URL can access every terminal and all file-transfer operations in that Colab runtime.** There are no individual users, session privacy or access separation. The URL is a public capability, not an account or access-control boundary.

Use only in a disposable Colab runtime. Do not mount Google Drive or attach credentials, API keys, private datasets or other sensitive files. Stop the notebook tunnel cell when finished. Starting a new Quick Tunnel creates a different hostname; the previous URL stops working when its process stops.

Cloudflare documents Quick Tunnels as temporary testing/development endpoints with no uptime guarantee: [Quick Tunnels documentation](https://developers.cloudflare.com/tunnel/get-started/quick-tunnels/).

## Windows client

The release provides:
- `rterm.exe` â€” Windows terminal client.
- `rterm-agent.exe` â€” Windows PTY agent for authenticated generic/SSH use.
- `rterm-agent-linux-x86_64` â€” pinned Linux agent used by the Colab notebook.
- `SHA256SUMS.txt` â€” SHA-256 checksums for the individual binaries.

Verify downloads with `Get-FileHash -Algorithm SHA256` and compare the results with the release checksum manifest.

## Build from source

The Rust workspace is in `rust/`. Install stable Rust and a C/C++ build toolchain, then:

```powershell
cd rust
cargo fmt --all -- --check
cargo test --workspace --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo build --workspace --locked --release
```

The Linux agent is built on Linux/WSL:

```bash
cd rust
cargo build --locked --release -p rterm-runtime --bin rterm-agent
```

The protocol and client implementation are in `rust/crates/`. Detailed architecture, connection semantics, transport limits and SSH security notes are in [rust/README.md](rust/README.md).

## Scope and limitations

This is an initial native release. A Colab runtime reset destroys its PTYs; client disconnection alone does not. Quick Tunnels are ephemeral and are not a production hosting or multi-tenant security boundary. No stable-hostname tunnel, multi-user authorization or account system is provided.

This repository is licensed under the MIT License; see [LICENSE](LICENSE).
