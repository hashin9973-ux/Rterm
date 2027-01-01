# Rterm

Rterm is a native terminal client for opening an interactive Linux shell directly inside the current PowerShell or Windows Terminal window, and transferring files. It combines a numbered menu with direct commands for runtime setup.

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

  1. Open a remote shell
  2. Runtimes
  3. Files and transfers
  4. Diagnostics
  5. Settings
  6. Help and commands
  0. Quit

Select:
```

Enter the number shown beside an action. Enter 0 or q to go back. Open a remote shell uses the default runtime automatically, or asks you to select a runtime when there are multiple profiles and no default is set.

The command line remains available for scripts and advanced use. In an interactive terminal, incomplete runtime and file-transfer commands guide you through missing values. Opening a remote shell does not ask for a shell command, working directory or terminal name. Redirected and CI execution never prompts. --help and --version always print normal CLI output.

## Temporary Linux runtime

Rterm connects to Linux agents through an endpoint. The endpoint may be a stable HTTPS/WSS host or a temporary tunnel. A tunnel is network transport infrastructure, not a runtime type.

1. Install Rterm using the Windows instructions above.
2. Open the Rterm Linux Runtime notebook in a Linux x86-64 Jupyter environment:
   https://github.com/hashin9973-ux/Rterm/blob/main/notebooks/Rterm-Linux-Runtime.ipynb
3. Run its supervisor cell. The cell remains active while it owns the Linux agent and temporary HTTPS tunnel. Use the Stop runtime button (or interrupt the cell) to stop both.
4. Copy the temporary HTTPS endpoint printed by the notebook and register it:

~~~powershell
rterm runtime add --name linux-temp --endpoint https://<temporary-host> --auth none --ttl 12h
rterm terminal --runtime linux-temp
~~~

No preset is required. HTTPS is normalized to WSS /ws; transport, authentication and lifetime are independent. New runtime profiles are temporary by default with a 12-hour renewable lease. A successful connection renews the lease. Expired temporary runtime profiles are pruned automatically when Rterm next starts or lists runtimes. Existing generic and SSH profiles remain persistent. Existing profiles remain persistent. New profiles default to a renewable 12-hour lease; use --persistent for long-lived profiles. Use --persistent only for endpoints that should remain saved indefinitely, or set a different duration with --ttl 2d.

The notebook generates a unique local runtime-profile name from each tunnel session, so restarting it does not collide with the previous profile. Each new temporary profile expires after 12 hours unless an active connection renews it. It uses Cloudflare's temporary tunnel service to expose the loopback-only agent. The generated hostname is an ephemeral network address, not a runtime identifier. The notebook also installs cloudflared into the user-local bin directory when needed and verifies its release SHA-256; root/apt access is not required.

**Security:** no agent login is enabled for this temporary endpoint. Anyone holding the URL has full access to the runtime shell and file-transfer operations. Do not mount Google Drive, credentials, API keys, private datasets or sensitive files. Stop the supervisor cell when finished.

Routine runtime removal, PTY close and atomic file replacement do not ask for confirmation. File transfers verify SHA-256 and replace the destination only after a complete transfer.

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
rterm runtime remove server
```

Endpoint schemes infer transport: `https://` and `wss://` select WebSocket; `ssh://` selects SSH forwarding. You can supply `--transport websocket|ssh` explicitly. Bearer is the safe default. Tokens are requested through a hidden prompt or supplied using a one-shot `--token-stdin` input line; they are never accepted as command-line arguments or stored in endpoint URLs.

### Remote shell

~~~powershell
# Uses the default or sole configured runtime.
rterm terminal

# Or select a specific runtime.
rterm terminal --runtime linux-temp
~~~

On Windows, Rterm resolves the nearest interactive-shell ancestor that is also listed as attached to the current console, and prints its PID and executable before projecting remote output. If that relationship cannot be verified, it reports the PID as unavailable rather than guessing. The shell is created and attached over one connection. The agent chooses its configured default shell and working directory; the direct-shell workflow has no terminal-name, shell-path or working-directory prompt. Press Ctrl+] or type exit to return to Rterm. The connection-owned PTY is closed when that client connection ends. The local catalogue UI is removed; historical TerminalId and runtime-instance records are retained for compatibility.

### File transfer

```powershell
rterm file upload .\input.zip /tmp/input.zip --runtime linux-temp
rterm file download /tmp/output.zip .\output.zip --runtime linux-temp
```

If only one runtime exists, Rterm can select it automatically. Otherwise set a default runtime or pass `--runtime NAME`. Transfers use bounded binary WebSocket frames. Uploads and downloads verify the whole-file SHA-256; local destinations are replaced only after successful verification.

## Public-room security model

Anonymous mode has no per-user identity or privacy. **Anyone who can reach the temporary tunnel endpoint can access the remote shell and all file-transfer operations in that runtime.** The URL is a public locator, not a private account or authorization boundary.

Use only in a disposable Linux runtime. Do not mount Google Drive or attach credentials, API keys, private datasets or other sensitive files. Keep the notebook supervisor cell running while connected and use its Stop runtime button when finished. Starting a new temporary tunnel creates a different hostname; the previous URL stops working when its process stops.

SSH and Bearer-authenticated WebSocket profiles continue to use the operating-system credential manager and Bearer authorization. The SSH adapter requires strict host-key verification and public-key authentication; it does not enable password-based SSH.

Cloudflare documents temporary tunnels as temporary testing/development endpoints with no uptime guarantee: [temporary tunnels documentation](https://developers.cloudflare.com/tunnel/get-started/quick-tunnels/).

## Windows release assets

- rterm.exe - native Windows terminal client.
- rterm-agent.exe - Windows PTY agent for authenticated WebSocket/SSH use.
- rterm-agent-linux-x86_64 - pinned Linux agent used by the Linux Runtime notebook.
- SHA256SUMS.txt - SHA-256 checksums for the individual binaries.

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

The Linux notebook supervisor owns its tunnel and agent processes; stopping the cell terminates both and the agent-owned PTYs. Temporary runtime profiles expire and are pruned automatically. Temporary tunnels are ephemeral and are not a production hosting or multi-tenant security boundary. Rterm does not provide stable-hostname tunnelling, multi-user authorization, remote directory synchronization or a background reconnect daemon.

The repository is licensed under MIT; see [LICENSE](LICENSE).
