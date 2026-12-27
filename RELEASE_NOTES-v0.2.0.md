# Rterm v0.2.0

## Interactive client

- Running `rterm` in a real terminal opens a numbered home menu.
- Home workflows cover opening terminals, runtime profiles, terminal sessions, single-file transfers, diagnostics, settings and help/command search.
- Category-only commands such as `rterm runtime`, `rterm terminal` and `rterm file` open their matching menu when used interactively.
- Arrow-key navigation, Enter selection, numeric shortcuts, Escape/back, quit and task-based command search make the main operations discoverable.
- Direct commands remain available for scripting and advanced use. Incomplete runtime-add, terminal-create and file-transfer commands guide users through missing values only when a terminal is available.
- Redirected and CI execution is non-interactive; bare `rterm` prints help instead of blocking for input.

## Runtime connection model

- Runtime profiles now store transport (WebSocket or SSH), agent authentication (Bearer or none), preset and endpoint independently.
- Endpoint schemes infer transport: `https://` and `wss://` select WebSocket; `ssh://` selects SSH forwarding. HTTPS origins normalize to secure WSS `/ws`; plaintext WS remains loopback-only.
- Bearer is the safe default and tokens are entered through a hidden prompt or one-shot `--token-stdin`; token values are not accepted as CLI arguments.
- Anonymous agent access is an explicit `--auth none` selection with a shared-room warning. The Colab preset does not silently choose authentication policy.
- Existing v1 SQLite profiles migrate transactionally to schema v2. Profile IDs, runtime instance IDs, terminal IDs, endpoints, credential references and terminal records are preserved. Legacy authenticated Colab remains authenticated; anonymous Colab remains anonymous.
- A default runtime can be saved with `rterm runtime default NAME`. It is used when a command omits `--runtime` and the choice is unambiguous.
- The prior `--provider` command option remains as a hidden compatibility alias for v0.1 CLI usage.

## Terminal and file workflows

- Create terminals with `rterm terminal new`, open by unique local name with `rterm terminal open NAME`, or attach by immutable ID.
- The existing persistent PTY, output replay and bounded binary file-transfer protocols are retained.
- File upload/download paths are positional when supplied. Interactive commands can prompt for missing paths; replacement/termination actions still require explicit confirmation or `--yes` in non-interactive scripts.
- JSON inventory remains machine-readable and does not trigger guided prompts.

## Windows installation

- Added `install.ps1` for per-user installation under `%LOCALAPPDATA%\Programs\Rterm`.
- The installer downloads release assets, verifies Windows executable SHA-256 hashes against `SHA256SUMS.txt`, installs the client and Windows agent, and adds the install directory to the current user's PATH idempotently.
- It checks and updates PATHEXT for `.EXE`, supports `-SkipPath` and `-InstallRoot`, and requires no administrator elevation for the default per-user install.
- The executable remains `rterm.exe`; after installation users type `rterm` without `.exe` or ` .\`.

## Security and compatibility

- SSH retains strict host-key checking and public-key authentication; SSH agent access still uses Bearer authentication.
- Anonymous Colab remains an intentionally unauthenticated shared room. Every URL holder can operate all PTYs and file-transfer operations in that disposable Colab runtime.
- The v0.1.0 tag and release are unchanged.
- This release does not add remote directory browsing/sync, terminal rename, stable-hosting tunnel support or a background reconnect daemon.
