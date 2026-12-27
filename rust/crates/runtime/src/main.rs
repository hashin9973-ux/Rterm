use anyhow::{Context, Result, bail};
use clap::Parser;
use rterm_runtime::{
    ServerLimits, TerminalManager, serve_anonymous_with_limits, serve_with_limits,
};
use std::{
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
};
use tokio::net::TcpListener;
use tracing::info;

#[derive(Debug, Parser)]
#[command(
    name = "rterm-agent",
    version,
    about = "Multi-session PTY agent; authenticated by default"
)]
struct Args {
    #[arg(long, default_value = "127.0.0.1:7447")]
    listen: SocketAddr,

    #[arg(long, default_value_os_t = default_token_path())]
    token_file: PathBuf,

    /// Disable agent authentication for an isolated, disposable shared runtime.
    /// Anyone holding the endpoint URL gets full PTY and file-transfer access.
    #[arg(long = "anonymous", alias = "anonymous-colab")]
    anonymous: bool,

    /// Maximum retained PTY payload bytes per terminal before aggregate partitioning.
    #[arg(long, default_value_t = 1024 * 1024)]
    max_output_bytes: usize,

    /// Runtime-wide retained PTY payload budget shared across max-sessions slots.
    #[arg(long, default_value_t = 32 * 1024 * 1024)]
    max_total_output_bytes: usize,

    #[arg(long, default_value_t = 32)]
    max_sessions: usize,

    /// Maximum number of concurrent WebSocket connections.
    #[arg(long, default_value_t = 16)]
    max_connections: usize,

    /// Maximum serialized outbound event bytes queued per WebSocket connection.
    #[arg(long, default_value_t = 2 * 1024 * 1024)]
    max_outbound_bytes_per_connection: usize,

    /// Runtime-wide serialized outbound-event budget partitioned across max-connections.
    #[arg(long, default_value_t = 32 * 1024 * 1024)]
    max_total_outbound_bytes: usize,
}

fn default_token_path() -> PathBuf {
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    home.join(".config").join("rterm").join("agent.token")
}

fn load_agent_token(path: &Path, anonymous: bool) -> Result<Option<String>> {
    if anonymous {
        Ok(None)
    } else {
        load_or_create_token(path).map(Some)
    }
}

#[cfg(unix)]
async fn shutdown_signal() -> Result<()> {
    use tokio::signal::unix::{SignalKind, signal};

    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    tokio::select! {
        _ = terminate.recv() => {},
        _ = interrupt.recv() => {},
    }
    Ok(())
}

#[cfg(windows)]
async fn shutdown_signal() -> Result<()> {
    tokio::signal::ctrl_c().await?;
    Ok(())
}

fn load_or_create_token(path: &Path) -> Result<String> {
    if path.exists() {
        let token = fs::read_to_string(path)
            .with_context(|| format!("could not read agent token file {}", path.display()))?
            .trim()
            .to_owned();
        if token.len() < 32 {
            bail!("agent token must contain at least 32 characters");
        }
        return Ok(token);
    }

    let parent = path
        .parent()
        .context("token file must have a parent directory")?;
    fs::create_dir_all(parent)?;
    let mut bytes = [0_u8; 32];
    getrandom::fill(&mut bytes)
        .map_err(|error| anyhow::anyhow!("secure random generator unavailable: {error}"))?;
    use base64::Engine as _;
    let token = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);

    use std::io::Write;
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options
        .open(path)
        .with_context(|| format!("could not create token file {}", path.display()))?;
    file.write_all(token.as_bytes())?;
    file.write_all(b"\n")?;
    file.sync_all()?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    }
    Ok(token)
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            std::env::var("RUST_LOG").unwrap_or_else(|_| "info,rterm_runtime=info".into()),
        )
        .init();

    let args = Args::parse();
    if !args.listen.ip().is_loopback() {
        bail!(
            "rterm-agent must bind to loopback; expose it only through a deliberately configured tunnel or SSH forward"
        );
    }

    let token = load_agent_token(&args.token_file, args.anonymous)?;
    let hostname = hostname::get()
        .ok()
        .and_then(|value| value.into_string().ok())
        .unwrap_or_else(|| "unknown-host".to_owned());
    let manager = TerminalManager::with_output_budget(
        hostname,
        std::env::consts::OS.to_owned(),
        std::env::consts::ARCH.to_owned(),
        args.max_output_bytes,
        args.max_total_output_bytes,
        args.max_sessions,
    );
    let (per_terminal_budget, total_output_budget) = manager.output_budget_limits();
    let server_limits = ServerLimits::with_total_outbound_bytes(
        args.max_connections,
        args.max_outbound_bytes_per_connection,
        args.max_total_outbound_bytes,
    );
    let listener = TcpListener::bind(args.listen).await?;
    info!(
        listen = %args.listen,
        authentication = if args.anonymous { "anonymous" } else { "bearer" },
        runtime_instance_id = %manager.runtime_info().runtime_instance_id,
        max_sessions = args.max_sessions.clamp(1, 256),
        per_terminal_output_bytes = per_terminal_budget,
        runtime_total_output_bytes = total_output_budget,
        max_connections = server_limits.max_connections(),
        outbound_bytes_per_connection = server_limits.max_outbound_bytes_per_connection(),
        runtime_total_outbound_bytes = server_limits.max_total_outbound_bytes(),
        "starting rterm agent"
    );

    let server_manager = manager.clone();
    let server = async move {
        match token {
            Some(token) => serve_with_limits(listener, token, server_manager, server_limits).await,
            None => serve_anonymous_with_limits(listener, server_manager, server_limits).await,
        }
    };
    tokio::select! {
        result = server => result,
        signal = shutdown_signal() => {
            signal?;
            info!("shutdown signal received; closing all owned PTYs");
            let closed = manager.shutdown().await;
            info!(closed_terminals = closed, "agent shutdown complete");
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn anonymous_mode_is_disabled_by_default() {
        let args = Args::try_parse_from(["rterm-agent"]).expect("parse default agent args");
        assert!(!args.anonymous);
    }

    #[test]
    fn anonymous_cli_flag_is_provider_neutral_and_legacy_alias_remains() {
        let args = Args::try_parse_from(["rterm-agent", "--anonymous"])
            .expect("parse provider-neutral anonymous flag");
        assert!(args.anonymous);
        let legacy =
            Args::try_parse_from(["rterm-agent", "--anonymous-colab"]).expect("parse legacy alias");
        assert!(legacy.anonymous);
    }

    #[test]
    fn anonymous_colab_mode_does_not_read_or_create_token_file() {
        let path =
            std::env::temp_dir().join(format!("rterm-anon-token-{}.txt", uuid::Uuid::now_v7()));
        fs::write(&path, "sentinel-token-file-content").expect("create sentinel token file");
        let token = load_agent_token(&path, true).expect("anonymous mode needs no token");
        assert!(token.is_none());
        assert_eq!(
            fs::read_to_string(&path).expect("sentinel remains readable"),
            "sentinel-token-file-content",
            "anonymous mode must not read, rotate or overwrite an existing token file"
        );
        fs::remove_file(path).expect("remove sentinel token file");
    }
}
