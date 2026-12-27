mod client;
mod registry;
mod ssh;

use anyhow::{Context, Result};
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use clap::{Parser, Subcommand, ValueEnum};
use registry::Registry;
use std::{
    io::{self, Read},
    path::PathBuf,
};
use uuid::Uuid;

#[derive(Debug, Parser)]
#[command(
    name = "rterm",
    version,
    about = "Connect to Linux runtimes and manage PTY terminals"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    Runtime {
        #[command(subcommand)]
        action: RuntimeCommands,
    },
    Terminal {
        #[command(subcommand)]
        action: TerminalCommands,
    },
    File {
        #[command(subcommand)]
        action: FileCommands,
    },
}

#[derive(Debug, Subcommand)]
enum RuntimeCommands {
    Add {
        #[arg(long)]
        name: String,
        #[arg(long, value_enum, default_value_t = Provider::Generic)]
        provider: Provider,
        #[arg(long)]
        endpoint: String,
    },
    List {
        /// Emit stable JSON for automation instead of human-readable text.
        #[arg(long)]
        json: bool,
    },
    Remove {
        #[arg(long)]
        name: String,
    },
}

#[derive(Debug, Clone, ValueEnum)]
enum Provider {
    Ssh,
    Colab,
    Generic,
}

impl Provider {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Ssh => "ssh",
            Self::Colab => "colab",
            Self::Generic => "generic",
        }
    }
}

#[derive(Debug, Subcommand)]
enum FileCommands {
    /// Stream one local file to a runtime and atomically replace its destination.
    Upload {
        #[arg(long)]
        runtime: String,
        #[arg(value_name = "LOCAL_PATH")]
        local: PathBuf,
        #[arg(value_name = "REMOTE_PATH")]
        remote: String,
        /// Optional remote POSIX mode in octal, e.g. 644 or 755.
        #[arg(long)]
        mode: Option<String>,
    },
    /// Download a remote file in bounded binary chunks and atomically merge it locally.
    Download {
        #[arg(long)]
        runtime: String,
        #[arg(value_name = "REMOTE_PATH")]
        remote: String,
        #[arg(value_name = "LOCAL_PATH")]
        local: PathBuf,
        #[arg(long, default_value_t = 1024 * 1024)]
        chunk_bytes: usize,
    },
}

#[derive(Debug, Subcommand)]
enum TerminalCommands {
    Create {
        #[arg(long)]
        runtime: String,
        #[arg(long)]
        name: String,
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
        /// Emit stable JSON for automation instead of human-readable text.
        #[arg(long)]
        json: bool,
    },
    Attach {
        #[arg(long)]
        id: Uuid,
    },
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
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(std::env::var("RUST_LOG").unwrap_or_else(|_| "warn,rterm=info".into()))
        .with_writer(std::io::stderr)
        .init();

    let cli = Cli::parse();
    let registry = Registry::open_default()?;

    match cli.command {
        Commands::Runtime { action } => match action {
            RuntimeCommands::Add {
                name,
                provider,
                endpoint,
            } => {
                let profile = if matches!(&provider, Provider::Colab) {
                    registry.add_anonymous_colab_runtime(&name, &endpoint)?
                } else {
                    let token = rpassword::prompt_password("Agent token (input hidden): ")
                        .context("could not read agent token")?;
                    registry.add_runtime(&name, provider.as_str(), &endpoint, &token)?
                };
                println!("Runtime registered.");
                println!("Name: {}", profile.name);
                println!("Profile ID: {}", profile.profile_id);
                println!("Provider: {}", profile.provider);
                println!("Endpoint: {}", profile.endpoint);
                if profile.provider == "colab-anonymous" {
                    println!("Authentication: none (public shared room)");
                } else {
                    println!("Credential: stored in the operating-system credential manager");
                }
            }
            RuntimeCommands::List { json } => {
                let profiles = registry.list_runtimes()?;
                if json {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(
                            &profiles
                                .iter()
                                .map(|runtime| serde_json::json!({
                                    "runtime_profile_id": runtime.profile_id,
                                    "name": runtime.name,
                                    "provider": runtime.provider,
                                    "endpoint": runtime.endpoint,
                                }))
                                .collect::<Vec<_>>()
                        )?
                    );
                } else if profiles.is_empty() {
                    println!("No runtime profiles registered.");
                } else {
                    for runtime in profiles {
                        println!(
                            "{}  [{}]  {}  {}",
                            runtime.name, runtime.profile_id, runtime.provider, runtime.endpoint
                        );
                    }
                }
            }
            RuntimeCommands::Remove { name } => {
                registry.remove_runtime(&name)?;
                println!("Runtime profile removed: {name}");
            }
        },
        Commands::Terminal { action } => match action {
            TerminalCommands::Create {
                runtime,
                name,
                shell,
                cwd,
                cols,
                rows,
                json,
            } => {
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
                    println!(
                        "Attach with: rterm terminal attach --id {}",
                        terminal.terminal_id
                    );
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
            TerminalCommands::Attach { id } => {
                client::attach_terminal(&registry, id).await?;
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
                    use std::io::Write;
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
            TerminalCommands::Close { id } => {
                client::close_terminal(&registry, id).await?;
                println!("Terminal closed: {id}");
            }
        },
        Commands::File { action } => match action {
            FileCommands::Upload {
                runtime,
                local,
                remote,
                mode,
            } => {
                let mode = mode.as_deref().map(parse_file_mode).transpose()?;
                let (bytes, sha256) =
                    client::upload_file(&registry, &runtime, &local, &remote, mode).await?;
                println!("Uploaded {bytes} bytes to {remote} on {runtime}.");
                println!("SHA-256: {sha256}");
            }
            FileCommands::Download {
                runtime,
                remote,
                local,
                chunk_bytes,
            } => {
                let (bytes, sha256) =
                    client::download_file(&registry, &runtime, &remote, &local, chunk_bytes)
                        .await?;
                println!("Downloaded {bytes} bytes from {remote} on {runtime}.");
                println!("Local file: {}", local.display());
                println!("SHA-256: {sha256}");
            }
        },
    }
    Ok(())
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
