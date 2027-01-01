# Rterm v0.4.0

## Remote shell workflow

- Replace the named-terminal library with one action: open the selected runtime's default shell directly in the current PowerShell/Windows Terminal console.
- Remove terminal-name, shell-path and working-directory prompts. The remote agent chooses its configured shell and working directory.
- On Windows, resolve and print the PID/executable of an interactive shell ancestor confirmed in the current console's process list; report unavailable instead of guessing when this cannot be verified.
- Create a connection-owned PTY and attach over the same WebSocket. Shell exit, Ctrl+] or WebSocket disconnect closes and reaps the PTY child; no new local terminal catalogue entry is saved.
- Remove the local named-terminal catalogue UI without a database migration. Existing schema v3 terminal rows, TerminalIds, runtime-instance bindings, profile IDs, endpoints and credential references are preserved.
- Replace the raw-mode redraw-based menu with simple line-based numbered navigation, avoiding repeated redraws and Unicode mojibake in Windows PowerShell.
- Add agent capability negotiation for connection-owned shells; older v0.3 agents receive an actionable upgrade message.

## Compatibility and security

- Existing runtime profiles, endpoints, expiry policies, credentials and historical terminal metadata remain intact.
- The v0.3.0 tag and assets remain unchanged.
- The Linux notebook pins the intended v0.4.0 agent and prints the runtime-profile setup command plus the direct `rterm terminal --runtime NAME` shell command.
- Anonymous endpoints remain shared-room capabilities: anyone with the endpoint URL has shell and file-transfer access. Use only disposable runtimes and non-sensitive data.

## Validation and known limits

- Windows x86-64: `cargo fmt --all -- --check`, `cargo test --workspace --locked` (90 tests), strict Clippy (`-D warnings`) and the optimized locked workspace release build passed on the ACER Windows host for this candidate.
- Linux x86-64: the tagged-source GitHub Actions workflow runs formatting, workspace tests, strict Clippy, optimized release build, Linux agent startup/shutdown smoke and notebook validation. The release-publish job depends on both Windows and Linux build jobs.
- The live tunnel smoke recorded on 2027-01-01 used the installed v0.3.0 client and a v0.3.0 Linux agent. It is not v0.4.0 acceptance. Matching v0.4.0 live Jupyter shell, attach/replay, binary transfer and notebook/tunnel teardown remain unverified.
- Physical-keyboard acceptance on Windows was explicitly skipped by the owner; this release does not claim hardware-keyboard validation.
- These gaps are stated explicitly; the prior v0.3.0 release and assets are unchanged.
