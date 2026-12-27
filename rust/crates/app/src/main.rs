mod client;
mod registry;
mod ssh;
mod ui;

use anyhow::{Context, Result, bail};
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use clap::{CommandFactory, Parser, Subcommand, ValueEnum};
use registry::{Registry, RuntimeProfileInput, format_runtime_lifetime};
use std::{
    io::{self, BufRead, Read, Write},
    path::PathBuf,
};
use uuid::Uuid;

#[derive(Debug, Parser)]
#[command(
    name = "rterm",
    bin_name = "rterm",
    version,
    about = "Open the interactive Rterm menu or manage Linux runtimes and PTY terminals",
    long_about = "Rterm combines a guided interactive menu with a complete scriptable command line.\n\nRun rterm to open the menu, or use direct commands such as rterm runtime list."
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Debug, Subcommand)]
enum Commands {
    Runtime {
        #[command(subcommand)]
        action: Option<RuntimeCommands>,
    },
    Terminal {
        #[command(subcommand)]
        action: Option<TerminalCommands>,
    },
    File {
        #[command(subcommand)]
        action: Option<FileCommands>,
    },
    Doctor,
    Settings,
}

#[derive(Debug, Subcommand)]
enum RuntimeCommands {
    Add {
        #[arg(long)]
        name: Option<String>,
        #[arg(long, value_enum)]
        transport: Option<Transport>,
        #[arg(long, value_enum)]
        auth: Option<AgentAuth>,
        #[arg(long, hide = true)]
        preset: Option<String>,
        #[arg(long)]
        endpoint: Option<String>,
        /// Deprecated v0.1 compatibility spelling. Prefer --transport and --auth.
        #[arg(long, value_enum, hide = true)]
        provider: Option<LegacyProvider>,
        /// Read one Bearer token line from stdin instead of prompting or using argv.
        #[arg(long)]
        token_stdin: bool,
        /// Expire this temporary profile after a duration (default: 12h; max: 30d).
        #[arg(long, conflicts_with = "persistent")]
        ttl: Option<String>,
        /// Keep this profile until explicitly removed.
        #[arg(long)]
        persistent: bool,
    },
    List {
        /// Emit stable JSON for automation instead of human-readable text.
        #[arg(long)]
        json: bool,
    },
    Show {
        name: String,
    },
    Test {
        name: String,
    },
    /// Show the default runtime, or set it when NAME is supplied.
    Default {
        name: Option<String>,
    },
    Remove {
        name: Option<String>,
        /// Deprecated v0.1 spelling retained for compatibility.
        #[arg(long = "name", hide = true, conflicts_with = "name")]
        legacy_name: Option<String>,
        /// Legacy compatibility flag; runtime removal never prompts.
        #[arg(long, hide = true)]
        yes: bool,
    },
}

#[derive(Debug, Clone, Copy, ValueEnum, PartialEq, Eq)]
enum Transport {
    Websocket,
    Ssh,
}

impl Transport {
    fn as_str(self) -> &'static str {
        match self {
            Self::Websocket => "websocket",
            Self::Ssh => "ssh",
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum, PartialEq, Eq)]
enum AgentAuth {
    Bearer,
    #[value(name = "none", alias = "anonymous")]
    NoAuth,
}

impl AgentAuth {
    fn as_str(self) -> &'static str {
        match self {
            Self::Bearer => "bearer",
            Self::NoAuth => "none",
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum LegacyProvider {
    Generic,
    Ssh,
    Colab,
}

#[derive(Debug, Subcommand)]
enum FileCommands {
    /// Stream one local file to a runtime and atomically replace its destination.
    Upload {
        #[arg(value_name = "LOCAL_PATH")]
        local: Option<PathBuf>,
        #[arg(value_name = "REMOTE_PATH")]
        remote: Option<String>,
        #[arg(long)]
        runtime: Option<String>,
        /// Optional remote POSIX mode in octal, e.g. 644 or 755.
        #[arg(long)]
        mode: Option<String>,
        /// Legacy compatibility flag; uploads never prompt and replacements are atomic.
        #[arg(long, hide = true)]
        yes: bool,
    },
    /// Download a remote file in bounded binary chunks and atomically merge it locally.
    Download {
        #[arg(value_name = "REMOTE_PATH")]
        remote: Option<String>,
        #[arg(value_name = "LOCAL_PATH")]
        local: Option<PathBuf>,
        #[arg(long)]
        runtime: Option<String>,
        #[arg(long, default_value_t = 1024 * 1024)]
        chunk_bytes: usize,
        /// Legacy compatibility flag; downloads never prompt and replacements are atomic.
        #[arg(long, hide = true)]
        yes: bool,
    },
}

#[derive(Debug, Subcommand)]
enum TerminalCommands {
    #[command(alias = "new")]
    Create {
        #[arg(long)]
        runtime: Option<String>,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        shell: Option<String>,
        #[arg(long)]
        cwd: Option<String>,
        #[arg(long, default_value_t = 120)]
        cols: u16,
        #[arg(long, default_value_t = 32)]
        rows: u16,
        /// Emit the newly created terminal record as JSON.
        #[arg(long)]
        json: bool,
    },
    List {
        #[arg(long)]
        runtime: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Attach to an exact immutable TerminalId.
    Attach {
        #[arg(long)]
        id: Uuid,
    },
    /// Attach using a unique local terminal name.
    Open { name: String },
    Read {
        #[arg(long)]
        id: Uuid,
        #[arg(long, default_value_t = 0)]
        after_seq: u64,
        #[arg(long, default_value_t = 512)]
        max_frames: usize,
    },
    /// Write bytes read from stdin to exactly one TerminalId. Input is never replayed automatically.
    Write {
        #[arg(long)]
        id: Uuid,
    },
    Close {
        #[arg(long)]
        id: Uuid,
        /// Legacy compatibility flag; closing a terminal never prompts.
        #[arg(long, hide = true)]
        yes: bool,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(std::env::var("RUST_LOG").unwrap_or_else(|_| "warn,rterm=info".into()))
        .with_writer(std::io::stderr)
        .init();

    // tokio-tungstenite uses rustls with default crypto features disabled. Install
    // one explicit provider before any TLS connection can be constructed.
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();

    let cli = Cli::parse();
    let registry = Registry::open_default()?;

    match cli.command {
        None => {
            if ui::is_interactive() {
                ui::run_home(&registry).await?;
            } else {
                let mut command = Cli::command();
                command.print_help()?;
                println!();
            }
        }
        Some(Commands::Runtime { action: None }) => {
            if ui::is_interactive() {
                ui::run_section(&registry, "runtime").await?;
            } else {
                bail!(
                    "runtime actions require a subcommand in non-interactive mode; run 'rterm runtime --help'"
                );
            }
        }
        Some(Commands::Runtime {
            action: Some(action),
        }) => match action {
            RuntimeCommands::Add {
                name,
                transport,
                auth,
                preset,
                endpoint,
                provider,
                token_stdin,
                ttl,
                persistent,
            } => {
                let ttl_ms = resolve_runtime_ttl_ms(ttl.as_deref(), persistent)?;
                add_runtime_command(
                    &registry,
                    RuntimeAddOptions {
                        name,
                        transport,
                        auth,
                        preset,
                        endpoint,
                        legacy_provider: provider,
                        token_stdin,
                        ttl_ms,
                    },
                )?;
            }
            RuntimeCommands::List { json } => {
                let profiles = registry.list_runtimes()?;
                if json {
                    let default_id = registry
                        .default_runtime()?
                        .map(|profile| profile.profile_id);
                    println!(
                        "{}",
                        serde_json::to_string_pretty(
                            &profiles
                                .iter()
                                .map(|runtime| serde_json::json!({
                                    "runtime_profile_id": runtime.profile_id,
                                    "name": runtime.name,
                                    "transport": runtime.transport,
                                    "agent_auth": runtime.auth_mode,
                                    "endpoint": runtime.endpoint,
                                    "ttl_ms": runtime.ttl_ms,
                                    "expires_at_unix_ms": runtime.expires_at_unix_ms,
                                    "is_default": Some(runtime.profile_id) == default_id,
                                }))
                                .collect::<Vec<_>>()
                        )?
                    );
                } else if profiles.is_empty() {
                    println!(
                        "No runtime profiles registered. Run 'rterm runtime add' to configure one."
                    );
                } else {
                    let default_id = registry
                        .default_runtime()?
                        .map(|profile| profile.profile_id);
                    for runtime in profiles {
                        println!(
                            "{}  [{}]  transport={}  auth={}  lifetime={}  {}{}",
                            runtime.name,
                            runtime.profile_id,
                            runtime.transport,
                            runtime.auth_mode,
                            format_runtime_lifetime(&runtime),
                            runtime.endpoint,
                            if Some(runtime.profile_id) == default_id {
                                "  [default]"
                            } else {
                                ""
                            }
                        );
                    }
                }
            }
            RuntimeCommands::Show { name } => {
                let profile = registry.runtime_by_name(&name)?;
                println!("Name: {}", profile.name);
                println!("Profile ID: {}", profile.profile_id);
                println!("Transport: {}", profile.transport);
                println!("Agent authentication: {}", profile.auth_mode);
                println!("Endpoint: {}", profile.endpoint);
                println!("Lifetime: {}", format_runtime_lifetime(&profile));
                if registry
                    .default_runtime()?
                    .is_some_and(|item| item.profile_id == profile.profile_id)
                {
                    println!("Default: yes");
                }
            }
            RuntimeCommands::Test { name } => {
                let runtime = client::test_runtime(&registry, &name).await?;
                println!("Connection successful: {name}");
                println!(
                    "Agent: {} on {} ({}/{})",
                    runtime.agent_version, runtime.hostname, runtime.os, runtime.architecture
                );
                println!("Protocol: {}", runtime.protocol_version);
                println!("Capabilities: {}", runtime.capabilities.join(", "));
            }
            RuntimeCommands::Default { name: None } => match registry.default_runtime()? {
                Some(profile) => println!("Default runtime: {}", profile.name),
                None => println!("No default runtime is set."),
            },
            RuntimeCommands::Default { name: Some(name) } => {
                registry.set_default_runtime(&name)?;
                println!("Default runtime set to {name}.");
            }
            RuntimeCommands::Remove {
                name,
                legacy_name,
                yes: _,
            } => {
                let name = name
                    .or(legacy_name)
                    .context("missing runtime name; use 'rterm runtime remove NAME'")?;
                registry.remove_runtime(&name)?;
                println!("Runtime profile removed: {name}");
            }
        },
        Some(Commands::Terminal { action: None }) => {
            if ui::is_interactive() {
                ui::run_section(&registry, "terminal").await?;
            } else {
                bail!(
                    "terminal actions require a subcommand in non-interactive mode; run 'rterm terminal --help'"
                );
            }
        }
        Some(Commands::Terminal {
            action: Some(action),
        }) => match action {
            TerminalCommands::Create {
                runtime,
                name,
                shell,
                cwd,
                cols,
                rows,
                json,
            } => {
                let runtime = resolve_runtime(&registry, runtime.as_deref(), !json)?;
                let name = match name {
                    Some(value) => value,
                    None if ui::is_interactive() && !json => {
                        ui::prompt_line("Terminal name", Some("main"))?
                    }
                    None => bail!("missing --name; use 'rterm terminal new --help'"),
                };
                let terminal =
                    client::create_terminal(&registry, &runtime, &name, shell, cwd, cols, rows)
                        .await?;
                if json {
                    println!("{}", serde_json::to_string_pretty(&terminal)?);
                } else {
                    println!("Terminal created.");
                    println!("Name: {}", terminal.name);
                    println!("Terminal ID: {}", terminal.terminal_id);
                    println!("Runtime instance ID: {}", terminal.runtime_instance_id);
                    println!("Attach with: rterm terminal open {}", terminal.name);
                }
            }
            TerminalCommands::List { runtime, json } => {
                let terminals = client::list_terminals(&registry, runtime.as_deref()).await?;
                if json {
                    let records: Vec<_> = terminals
                        .into_iter()
                        .map(|(runtime, terminal)| {
                            serde_json::json!({
                                "runtime": runtime,
                                "terminal_id": terminal.terminal_id,
                                "runtime_instance_id": terminal.runtime_instance_id,
                                "name": terminal.name,
                                "status": terminal.status,
                                "shell": terminal.shell,
                                "cwd": terminal.cwd,
                                "last_output_seq": terminal.last_output_seq,
                            })
                        })
                        .collect();
                    println!("{}", serde_json::to_string_pretty(&records)?);
                } else if terminals.is_empty() {
                    println!("No terminals discovered.");
                } else {
                    for (runtime_name, terminal) in terminals {
                        println!(
                            "{}  [{}]  runtime={}  status={:?}  cwd={}",
                            terminal.name,
                            terminal.terminal_id,
                            runtime_name,
                            terminal.status,
                            terminal.cwd
                        );
                    }
                }
            }
            TerminalCommands::Attach { id } => client::attach_terminal(&registry, id).await?,
            TerminalCommands::Open { name } => {
                let (_profile, record) = registry.find_terminal_by_name(&name)?;
                client::attach_terminal(&registry, record.terminal_id).await?;
            }
            TerminalCommands::Read {
                id,
                after_seq,
                max_frames,
            } => {
                let (frames, next_seq, oldest_seq, gap) =
                    client::read_output(&registry, id, after_seq, max_frames).await?;
                if gap {
                    eprintln!(
                        "OUTPUT_GAP terminal_id={id} requested_after={after_seq} oldest_available={oldest_seq}"
                    );
                }
                for frame in frames {
                    let bytes = B64.decode(&frame.data_b64)?;
                    io::stdout().lock().write_all(&bytes)?;
                }
                eprintln!("next_seq={next_seq} oldest_seq={oldest_seq} gap={gap}");
            }
            TerminalCommands::Write { id } => {
                let mut input = Vec::new();
                io::stdin()
                    .read_to_end(&mut input)
                    .context("could not read terminal input from stdin")?;
                let accepted = client::write_terminal(&registry, id, &input).await?;
                println!("accepted_bytes={accepted}");
            }
            TerminalCommands::Close { id, yes: _ } => {
                client::close_terminal(&registry, id).await?;
                println!("Terminal closed: {id}");
            }
        },
        Some(Commands::File { action: None }) => {
            if ui::is_interactive() {
                ui::run_section(&registry, "file").await?;
            } else {
                bail!(
                    "file actions require a subcommand in non-interactive mode; run 'rterm file --help'"
                );
            }
        }
        Some(Commands::File {
            action: Some(action),
        }) => match action {
            FileCommands::Upload {
                local,
                remote,
                runtime,
                mode,
                yes,
            } => {
                let runtime = resolve_runtime(&registry, runtime.as_deref(), true)?;
                let local = match local {
                    Some(path) => path,
                    None if ui::is_interactive() => {
                        let value = ui::prompt_line("Local file path", None)?;
                        if value.is_empty() {
                            bail!("local file path cannot be empty");
                        }
                        PathBuf::from(value)
                    }
                    None => bail!("missing LOCAL_PATH; use 'rterm file upload --help'"),
                };
                let remote = match remote {
                    Some(path) if !path.trim().is_empty() => path,
                    Some(_) => bail!("remote destination path cannot be empty"),
                    None if ui::is_interactive() => {
                        let value = ui::prompt_line("Remote destination path", None)?;
                        if value.trim().is_empty() {
                            bail!("remote destination path cannot be empty");
                        }
                        value
                    }
                    None => bail!("missing REMOTE_PATH; use 'rterm file upload --help'"),
                };
                let _ = yes; // retained as a compatibility no-op; replacement is atomic.
                let mode = mode.as_deref().map(parse_file_mode).transpose()?;
                let (bytes, sha256) =
                    client::upload_file(&registry, &runtime, &local, &remote, mode).await?;
                println!("Uploaded {bytes} bytes to {remote} on {runtime}.");
                println!("SHA-256: {sha256}");
            }
            FileCommands::Download {
                remote,
                local,
                runtime,
                chunk_bytes,
                yes,
            } => {
                let runtime = resolve_runtime(&registry, runtime.as_deref(), true)?;
                let remote = match remote {
                    Some(path) if !path.trim().is_empty() => path,
                    Some(_) => bail!("remote file path cannot be empty"),
                    None if ui::is_interactive() => {
                        let value = ui::prompt_line("Remote file path", None)?;
                        if value.trim().is_empty() {
                            bail!("remote file path cannot be empty");
                        }
                        value
                    }
                    None => bail!("missing REMOTE_PATH; use 'rterm file download --help'"),
                };
                let local = match local {
                    Some(path) => path,
                    None if ui::is_interactive() => {
                        let value = ui::prompt_line("Local destination path", None)?;
                        if value.trim().is_empty() {
                            bail!("local destination path cannot be empty");
                        }
                        PathBuf::from(value)
                    }
                    None => bail!("missing LOCAL_PATH; use 'rterm file download --help'"),
                };
                let _ = yes; // retained as a compatibility no-op; replacement is atomic.
                let (bytes, sha256) =
                    client::download_file(&registry, &runtime, &remote, &local, chunk_bytes)
                        .await?;
                println!("Downloaded {bytes} bytes from {remote} on {runtime}.");
                println!("Local file: {}", local.display());
                println!("SHA-256: {sha256}");
            }
        },
        Some(Commands::Doctor) => {
            println!("Rterm {}", env!("CARGO_PKG_VERSION"));
            println!("Saved runtimes: {}", registry.list_runtimes()?.len());
            println!(
                "Saved terminals: {}",
                registry.list_terminal_records(None)?.len()
            );
            println!(
                "Default runtime: {}",
                registry
                    .default_runtime()?
                    .map_or("not set".to_owned(), |item| item.name)
            );
            println!("Credentials are stored in the operating-system credential manager.");
        }
        Some(Commands::Settings) => {
            if ui::is_interactive() {
                ui::run_section(&registry, "settings").await?;
            } else {
                println!(
                    "Default runtime: {}",
                    registry
                        .default_runtime()?
                        .map_or("not set".to_owned(), |item| item.name)
                );
            }
        }
    }
    Ok(())
}

fn resolve_runtime(
    registry: &Registry,
    explicit: Option<&str>,
    allow_prompt: bool,
) -> Result<String> {
    if let Some(name) = explicit {
        return Ok(registry.runtime_by_name(name)?.name);
    }

    // Prefer an explicit default or the only configured runtime. Prompt only
    // when multiple choices remain ambiguous in an interactive terminal.
    match registry.resolve_runtime_name(None) {
        Ok(name) => Ok(name),
        Err(error) if allow_prompt && ui::is_interactive() => {
            if registry.list_runtimes()?.is_empty() {
                return Err(error);
            }
            match ui::choose_runtime(registry)? {
                Some(name) => Ok(name),
                None => bail!("runtime selection was cancelled"),
            }
        }
        Err(error) => Err(error),
    }
}

struct RuntimeAddOptions {
    name: Option<String>,
    transport: Option<Transport>,
    auth: Option<AgentAuth>,
    preset: Option<String>,
    endpoint: Option<String>,
    legacy_provider: Option<LegacyProvider>,
    token_stdin: bool,
    ttl_ms: Option<u64>,
}

fn add_runtime_command(registry: &Registry, options: RuntimeAddOptions) -> Result<()> {
    let RuntimeAddOptions {
        name,
        transport,
        auth,
        preset,
        endpoint,
        legacy_provider,
        token_stdin,
        ttl_ms,
    } = options;
    let mut transport = transport;
    let mut auth = auth;
    if let Some(provider) = legacy_provider {
        eprintln!(
            "Warning: --provider is deprecated; use endpoint schemes, --transport and --auth."
        );
        match provider {
            LegacyProvider::Generic => {
                transport = Some(transport.unwrap_or(Transport::Websocket));
                auth = Some(auth.unwrap_or(AgentAuth::Bearer));
            }
            LegacyProvider::Ssh => {
                transport = Some(transport.unwrap_or(Transport::Ssh));
                auth = Some(auth.unwrap_or(AgentAuth::Bearer));
            }
            LegacyProvider::Colab => {
                transport = Some(transport.unwrap_or(Transport::Websocket));
                auth = Some(auth.unwrap_or(AgentAuth::NoAuth));
                // Compatibility spelling only; it does not create a Colab provider.
            }
        }
    }

    let name = match name {
        Some(value) => value,
        None if ui::is_interactive() => ui::prompt_line("Runtime profile name", Some("runtime"))?,
        None => bail!("missing --name; use 'rterm runtime add --help'"),
    };
    let endpoint = match endpoint {
        Some(value) => value,
        None if ui::is_interactive() => {
            if transport.is_none() {
                transport = Some(loop {
                    let choice = ui::prompt_line("Transport (ws/ssh)", Some("websocket"))?;
                    match choice.to_ascii_lowercase().as_str() {
                        "ssh" => break Transport::Ssh,
                        "websocket" | "ws" => break Transport::Websocket,
                        _ => println!("Choose 'websocket' or 'ssh'."),
                    }
                });
            }
            let value = ui::prompt_line("Runtime endpoint", None)?;
            if value.trim().is_empty() {
                bail!("runtime endpoint cannot be empty");
            }
            value
        }
        None => bail!("missing --endpoint; use 'rterm runtime add --help'"),
    };
    if transport.is_none() {
        transport = Some(infer_transport(&endpoint)?);
    }
    let transport = transport.expect("transport inferred or prompted");
    let auth = match auth {
        Some(value) => value,
        None if ui::is_interactive() && legacy_provider.is_none() => loop {
            let value = ui::prompt_line("Agent authentication (bearer/none)", Some("bearer"))?;
            match value.to_ascii_lowercase().as_str() {
                "bearer" => break AgentAuth::Bearer,
                "none" | "anonymous" => break AgentAuth::NoAuth,
                _ => println!("Choose 'bearer' or 'none'."),
            }
        },
        None => AgentAuth::Bearer,
    };

    if auth == AgentAuth::NoAuth {
        eprintln!(
            "WARNING: no agent authentication. Anyone who can reach this endpoint shares all PTYs and file-transfer access."
        );
    }

    let token = if auth == AgentAuth::Bearer {
        if token_stdin {
            let mut value = String::new();
            io::stdin().lock().read_line(&mut value)?;
            Some(value.trim_end_matches(['\r', '\n']).to_owned())
        } else if ui::is_interactive() {
            Some(
                rpassword::prompt_password("Rterm agent Bearer token (input hidden): ")
                    .context("could not read agent token")?,
            )
        } else {
            bail!("Bearer authentication requires an interactive hidden prompt or --token-stdin");
        }
    } else {
        if token_stdin {
            bail!("--token-stdin cannot be combined with --auth none");
        }
        None
    };

    let profile = registry.add_runtime_profile(RuntimeProfileInput {
        name: &name,
        transport: transport.as_str(),
        auth_mode: auth.as_str(),
        preset: preset.as_deref(),
        endpoint: &endpoint,
        token: token.as_deref(),
        ttl_ms,
    })?;
    println!("Runtime registered.");
    println!("Name: {}", profile.name);
    println!("Profile ID: {}", profile.profile_id);
    println!("Transport: {}", profile.transport);
    println!("Agent authentication: {}", profile.auth_mode);
    println!("Endpoint: {}", profile.endpoint);
    println!("Lifetime: {}", format_runtime_lifetime(&profile));
    Ok(())
}

fn resolve_runtime_ttl_ms(ttl: Option<&str>, persistent: bool) -> Result<Option<u64>> {
    if persistent {
        Ok(None)
    } else {
        Ok(Some(parse_runtime_ttl_ms(ttl.unwrap_or("12h"))?))
    }
}

fn parse_runtime_ttl_ms(value: &str) -> Result<u64> {
    let value = value.trim();
    let split = value
        .find(|ch: char| !ch.is_ascii_digit())
        .ok_or_else(|| anyhow::anyhow!("runtime TTL needs a unit: use s, m, h or d"))?;
    let amount: u64 = value[..split]
        .parse()
        .context("runtime TTL amount must be an integer")?;
    let multiplier = match &value[split..].to_ascii_lowercase()[..] {
        "s" => 1_000_u64,
        "m" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        _ => anyhow::bail!("runtime TTL unit must be s, m, h or d"),
    };
    let millis = amount
        .checked_mul(multiplier)
        .ok_or_else(|| anyhow::anyhow!("runtime TTL is too large"))?;
    if millis == 0 || millis > 30 * 24 * 60 * 60 * 1_000 {
        anyhow::bail!("runtime TTL must be between 1 second and 30 days");
    }
    Ok(millis)
}

fn infer_transport(endpoint: &str) -> Result<Transport> {
    let url = url::Url::parse(endpoint).context("invalid runtime endpoint URL")?;
    match url.scheme() {
        "ssh" => Ok(Transport::Ssh),
        "http" | "https" | "ws" | "wss" => Ok(Transport::Websocket),
        other => bail!("cannot infer transport from endpoint scheme '{other}'; use --transport"),
    }
}

fn parse_file_mode(value: &str) -> anyhow::Result<u32> {
    let digits = value.strip_prefix("0o").unwrap_or(value);
    let mode = u32::from_str_radix(digits, 8)
        .with_context(|| format!("invalid octal file mode: {value}"))?;
    if mode > 0o777 {
        anyhow::bail!("file mode must be between 000 and 777");
    }
    Ok(mode)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn root_command_is_optional_for_the_interactive_launcher() {
        let cli = Cli::try_parse_from(["rterm"]).expect("empty command is valid");
        assert!(cli.command.is_none());
    }

    #[test]
    fn provider_neutral_runtime_command_parses() {
        let cli = Cli::try_parse_from([
            "rterm",
            "runtime",
            "add",
            "--name",
            "colab",
            "--endpoint",
            "https://example.trycloudflare.com",
            "--auth",
            "none",
            "--preset",
            "colab",
        ])
        .expect("provider-neutral command parses");
        assert!(matches!(
            cli.command,
            Some(Commands::Runtime {
                action: Some(RuntimeCommands::Add {
                    auth: Some(AgentAuth::NoAuth),
                    ..
                })
            })
        ));
    }

    #[test]
    fn legacy_provider_flag_remains_parseable() {
        let cli = Cli::try_parse_from([
            "rterm",
            "runtime",
            "add",
            "--name",
            "colab",
            "--provider",
            "colab",
            "--endpoint",
            "https://example.trycloudflare.com",
        ])
        .expect("legacy command parses");
        assert!(matches!(
            cli.command,
            Some(Commands::Runtime {
                action: Some(RuntimeCommands::Add {
                    provider: Some(LegacyProvider::Colab),
                    ..
                })
            })
        ));
    }
    #[test]
    fn file_transfer_uses_positional_paths_without_confirmation_flags() {
        let cli = Cli::try_parse_from([
            "rterm",
            "file",
            "upload",
            "local.zip",
            "/tmp/local.zip",
            "--runtime",
            "lab",
        ])
        .expect("upload positional path syntax parses");
        assert!(matches!(
            cli.command,
            Some(Commands::File {
                action: Some(FileCommands::Upload { yes: false, .. })
            })
        ));

        let incomplete = Cli::try_parse_from(["rterm", "file", "upload"])
            .expect("interactive mode can guide missing file paths");
        assert!(matches!(
            incomplete.command,
            Some(Commands::File {
                action: Some(FileCommands::Upload {
                    local: None,
                    remote: None,
                    ..
                })
            })
        ));

        let incomplete_download = Cli::try_parse_from(["rterm", "file", "download"])
            .expect("interactive mode can guide missing download paths");
        assert!(matches!(
            incomplete_download.command,
            Some(Commands::File {
                action: Some(FileCommands::Download {
                    remote: None,
                    local: None,
                    ..
                })
            })
        ));
    }

    #[test]
    fn runtime_lifetime_defaults_to_temporary_and_persistent_is_opt_in() {
        assert_eq!(
            resolve_runtime_ttl_ms(None, false).unwrap(),
            Some(43_200_000)
        );
        assert_eq!(
            resolve_runtime_ttl_ms(Some("2d"), false).unwrap(),
            Some(172_800_000)
        );
        assert_eq!(resolve_runtime_ttl_ms(None, true).unwrap(), None);
        assert!(resolve_runtime_ttl_ms(Some("31d"), false).is_err());
    }

    #[test]
    fn runtime_add_accepts_ttl_and_persistent_lifetime_flags() {
        let temporary = Cli::try_parse_from([
            "rterm",
            "runtime",
            "add",
            "--name",
            "tmp",
            "--endpoint",
            "https://example.com",
            "--auth",
            "none",
            "--ttl",
            "2d",
        ])
        .unwrap();
        assert!(matches!(
            temporary.command,
            Some(Commands::Runtime { action: Some(RuntimeCommands::Add {
                ttl: Some(ref value), persistent: false, ..
            }) }) if value == "2d"
        ));
        let persistent = Cli::try_parse_from([
            "rterm",
            "runtime",
            "add",
            "--name",
            "stable",
            "--endpoint",
            "https://example.com",
            "--auth",
            "none",
            "--persistent",
        ])
        .unwrap();
        assert!(matches!(
            persistent.command,
            Some(Commands::Runtime {
                action: Some(RuntimeCommands::Add {
                    ttl: None,
                    persistent: true,
                    ..
                })
            })
        ));
    }

    #[test]
    fn runtime_ttl_parser_accepts_bounded_units() {
        assert_eq!(parse_runtime_ttl_ms("12h").unwrap(), 43_200_000);
        assert_eq!(parse_runtime_ttl_ms("2d").unwrap(), 172_800_000);
        assert!(parse_runtime_ttl_ms("0h").is_err());
        assert!(parse_runtime_ttl_ms("31d").is_err());
        assert!(parse_runtime_ttl_ms("12").is_err());
    }

    #[test]
    fn runtime_remove_keeps_legacy_name_flag() {
        let cli = Cli::try_parse_from(["rterm", "runtime", "remove", "--name", "colab"])
            .expect("legacy runtime name syntax remains accepted");
        assert!(matches!(
            cli.command,
            Some(Commands::Runtime { action: Some(RuntimeCommands::Remove {
                legacy_name: Some(ref name), yes: false, ..
            }) }) if name == "colab"
        ));
    }

    #[test]
    fn terminal_open_uses_name_and_close_needs_no_confirmation() {
        let cli = Cli::try_parse_from(["rterm", "terminal", "open", "main"]).expect("open by name");
        assert!(
            matches!(cli.command, Some(Commands::Terminal { action: Some(TerminalCommands::Open { name }) }) if name=="main")
        );
        let cli = Cli::try_parse_from([
            "rterm",
            "terminal",
            "close",
            "--id",
            "00000000-0000-7000-8000-000000000001",
        ])
        .expect("close without confirmation");
        assert!(matches!(
            cli.command,
            Some(Commands::Terminal {
                action: Some(TerminalCommands::Close { yes: false, .. })
            })
        ));
    }
}
