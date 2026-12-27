# Rterm

Rterm is a native terminal application for connecting to Linux runtimes, managing persistent PTY sessions, and transferring files. It combines a numbered interactive menu with a complete command-line interface.

## Install on Windows

Open PowerShell and run:

```powershell
$installer = Join-Path $env:TEMP "rterm-install.ps1"
Invoke-WebRequest "https://raw.githubusercontent.com/hashin9973-ux/Rterm/main/install.ps1" -OutFile $installer
& $installer
Remove-Item $installer
```

The installer downloads the latest release, verifies the SHA-256 checksums, installs the client and Windows agent under `%LOCALAPPDATA%\Programs\Rterm`, and adds that directory to your user PATH. No administrator privileges are required. Open a new terminal after installation to use `rterm` everywhere.

To install into a portable/custom directory without changing PATH:

```powershell
& .\install.ps1 -InstallRoot "$env:LOCALAPPDATA\RtermPortable" -SkipPath
```

## Start Rterm

Run:

```powershell
rterm
```

This opens the interactive home screen when stdin and stdout are connected to a terminal.

```text
RTERM

  1. Open a terminal
  2. Runtimes
  3. Terminals
  4. Files and transfers
  5. Diagnostics
  6. Settings
  7. Help and commands
  0. Quit

Select:
```

Use ↑/↓ to move through options; the current selection is shown beside the prompt. Press Enter to select, or press 1-9 as a shortcut. Esc or 0 goes back; q goes back (or exits from Home); ? shows keyboard help. The menu guides you through runtime selection, creating or attaching to terminals, and file transfers.

The command line remains available for scripts and advanced use. In an interactive terminal, incomplete commands such as `rterm runtime add`, `rterm terminal new`, `rterm file upload` and `rterm file download` guide you through missing values. Redirected and CI execution never prompts. `--help` and `--version` always print normal CLI output.

## Quick start: Google Colab

1. Install Rterm using the Windows instructions above.
2. Open the [Rterm Colab bootstrap notebook](https://colab.research.google.com/github/hashin9973-ux/Rterm/blob/main/notebooks/Rterm-Colab.ipynb).
3. Run the notebook's start cell. It downloads the pinned Linux agent, verifies its SHA-256, starts it on loopback, launches a Cloudflare Quick Tunnel and prints the public HTTPS URL.
4. Add the runtime:

```powershell
rterm runtime add --name colab --endpoint https://<your-quick-tunnel-host> --preset colab --auth none
```

This command normalizes the HTTPS origin to the WebSocket endpoint `wss://HOST/ws`. Anonymous mode is explicit: everyone who can reach the endpoint shares the same PTYs and file-transfer access.

To set it as the default runtime:

```powershell
rterm runtime default colab
```

Then type `rterm` and choose **Open a terminal**, or use direct commands:

```powershell
rterm terminal new --runtime colab --name main --shell /bin/bash --cwd /content
rterm terminal open main
rterm terminal list --runtime colab
```

The terminal's stable ID is shown after creation. Exact-ID attachment remains available:

```powershell
rterm terminal attach --id <terminal-uuid>
```

## Direct command examples

### Runtimes

```powershell
# Secure WebSocket (Bearer token prompted securely)
rterm runtime add --name server --endpoint wss://<agent-host>/ws --auth bearer

# SSH forwarding (strict host-key checking, public-key authentication)
rterm runtime add --name workstation --endpoint ssh://user@host:22/7447 --auth bearer

rterm runtime list
rterm runtime show server
rterm runtime test server
rterm runtime default server
rterm runtime remove server --yes
```

Endpoint schemes infer transport: `https://` and `wss://` select WebSocket; `ssh://` selects SSH forwarding. You can supply `--transport websocket|ssh` explicitly. Bearer is the safe default. Tokens are requested through a hidden prompt or supplied using a one-shot `--token-stdin` input line; they are never accepted as command-line arguments or stored in endpoint URLs. The old `--provider` option remains temporarily as a hidden compatibility alias.

### Terminals

```powershell
rterm terminal new --runtime colab --name main --shell /bin/bash --cwd /content
rterm terminal list --runtime colab
rterm terminal open main
rterm terminal attach --id <terminal-uuid>
rterm terminal close --id <terminal-uuid>
```

A terminal name must resolve uniquely in the local registry; all agent operations still use its immutable TerminalId. Detaching with Ctrl+] leaves the remote PTY running while its agent/runtime remains alive.

### File transfer

```powershell
rterm file upload .\input.zip /content/input.zip --runtime colab
rterm file download /content/output.zip .\output.zip --runtime colab
```

If only one runtime exists, Rterm can select it automatically. Otherwise set a default runtime or pass `--runtime NAME`. Transfers use bounded binary WebSocket frames. Uploads and downloads verify the whole-file SHA-256; local destinations are replaced only after successful verification.

## Public-room security model

Colab's anonymous mode has no per-user identity or privacy. **Anyone who can reach the Quick Tunnel endpoint can access every terminal and all file-transfer operations in that runtime.** The URL is a public locator, not a private account or authorization boundary.

Use only in a disposable Colab runtime. Do not mount Google Drive or attach credentials, API keys, private datasets or other sensitive files. Stop the notebook tunnel cell when finished. Starting a new Quick Tunnel creates a different hostname; the previous URL stops working when its process stops.

SSH and Bearer-authenticated WebSocket profiles continue to use the operating-system credential manager and Bearer authorization. The SSH adapter requires strict host-key verification and public-key authentication; it does not enable password-based SSH.

Cloudflare documents Quick Tunnels as temporary testing/development endpoints with no uptime guarantee: [Quick Tunnels documentation](https://developers.cloudflare.com/tunnel/get-started/quick-tunnels/).

## Windows release assets

- `rterm.exe` — native Windows terminal client.
- `rterm-agent.exe` — Windows PTY agent for authenticated generic/SSH use.
- `rterm-agent-linux-x86_64` — pinned Linux agent used by the Colab notebook.
- `SHA256SUMS.txt` — SHA-256 checksums for the individual binaries.

The installer checks the downloaded Windows executable hashes before installing. Manual downloads can be checked with `Get-FileHash -Algorithm SHA256`.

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

Colab runtime reset destroys its PTYs; client disconnection alone does not. Quick Tunnels are ephemeral and are not a production hosting or multi-tenant security boundary. Rterm does not provide stable-hostname tunnelling, multi-user authorization, remote directory synchronization or a background reconnect daemon.

The repository is licensed under MIT; see [LICENSE](LICENSE).
