# Rterm v0.3.0

## Correctness and lifecycle

- Install the Rustls ring cryptographic implementation before constructing WebSocket TLS connections. The v0.2.0 Windows client could fail before a WSS handshake because no process-level cryptographic implementation was selected.
- Remove tunnel/preset coupling; WebSocket transport and anonymous-agent authentication are configured independently. The Linux runtime notebook works in any compatible Linux Jupyter environment.
- Keep the notebook supervisor cell running while it owns the agent and temporary HTTPS tunnel. Each session receives a unique local runtime-profile name, avoiding collisions when a notebook is restarted. A Stop runtime widget and cell interruption both terminate the tunnel and agent process groups; startup failures and unexpected child exits are surfaced with log tails.
- Add schema v3 temporary runtime leases. New profiles default to a 12-hour renewable TTL, support custom --ttl durations up to 30 days, and can be made persistent with --persistent. Successful agent handshakes renew the lease. Expired profiles are pruned at startup and when listing runtimes, including keyring credentials and dependent local terminal/runtime records. Existing generic/SSH profiles migrate as persistent; legacy notebook-tunnel profiles receive a one-time 12-hour lease.
- Remove routine confirmation prompts for runtime removal, PTY close, anonymous-mode setup and atomic file replacement. Legacy confirmation switches remain hidden no-ops for compatibility.

## Compatibility

- Existing schema v1/v2 profiles, IDs, endpoints, credentials and terminal records are preserved. Existing generic/SSH profiles remain persistent; legacy notebook-tunnel profiles receive a one-time 12-hour lease.
- The v0.1.0 and v0.2.0 release tags remain unchanged.

## Security

- Anonymous endpoints remain shared-room capabilities: anyone with the endpoint URL has shell and file-transfer access. Use only with disposable runtimes and non-sensitive data.
- File upload/download integrity checks and atomic destination replacement remain enabled.
