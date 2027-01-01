use crate::{
    client,
    registry::{Registry, RuntimeProfileInput, format_runtime_lifetime},
};
use anyhow::{Context, Result, bail};
use std::{
    io::{self, Write},
    path::Path,
};

pub fn is_interactive() -> bool {
    use std::io::IsTerminal;
    io::stdin().is_terminal() && io::stdout().is_terminal()
}

pub fn prompt_line(label: &str, default: Option<&str>) -> Result<String> {
    let mut stdout = io::stdout().lock();
    match default {
        Some(value) if !value.is_empty() => write!(stdout, "{label} [{value}]: ")?,
        _ => write!(stdout, "{label}: ")?,
    }
    stdout.flush()?;
    let mut value = String::new();
    let read = io::stdin().read_line(&mut value)?;
    if read == 0 {
        bail!("input closed");
    }
    let value = value.trim().to_owned();
    if value.is_empty() {
        return Ok(default.unwrap_or_default().to_owned());
    }
    Ok(value)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MenuChoice {
    Select(usize),
    Back,
    Invalid,
}

fn parse_menu_choice(value: &str, max: usize) -> MenuChoice {
    let value = value.trim().to_ascii_lowercase();
    if matches!(value.as_str(), "0" | "b" | "back" | "q" | "quit") {
        return MenuChoice::Back;
    }
    match value.parse::<usize>() {
        Ok(choice) if (1..=max).contains(&choice) => MenuChoice::Select(choice),
        _ => MenuChoice::Invalid,
    }
}

fn read_choice<T: AsRef<str>>(prompt: &str, options: &[T]) -> Result<Option<usize>> {
    if options.is_empty() {
        return Ok(None);
    }
    loop {
        let value = prompt_line(
            &format!("{prompt} (1-{}, 0=back, q=back)", options.len()),
            None,
        )?;
        match parse_menu_choice(&value, options.len()) {
            MenuChoice::Select(choice) => return Ok(Some(choice)),
            MenuChoice::Back => return Ok(None),
            MenuChoice::Invalid => {
                println!(
                    "Enter a number from 1 to {}, or 0 to go back.",
                    options.len()
                );
            }
        }
    }
}

fn heading(title: &str) {
    println!();
    println!("RTERM / {title}");
    println!("{}", "-".repeat(title.len().saturating_add(9).min(72)));
}

pub async fn run_home(registry: &Registry) -> Result<()> {
    loop {
        heading("Home");
        println!("  1. Open a remote shell");
        println!("  2. Runtimes");
        println!("  3. Files and transfers");
        println!("  4. Diagnostics");
        println!("  5. Settings");
        println!("  6. Help and commands");
        println!("  0. Quit");
        match read_choice(
            "Select",
            &[
                "Open a remote shell",
                "Runtimes",
                "Files and transfers",
                "Diagnostics",
                "Settings",
                "Help and commands",
            ],
        )? {
            Some(1) => open_terminal_flow(registry).await?,
            Some(2) => runtimes_menu(registry).await?,
            Some(3) => files_menu(registry).await?,
            Some(4) => diagnostics_menu(registry).await?,
            Some(5) => settings_menu(registry)?,
            Some(6) => help_menu()?,
            Some(_) | None => break,
        }
    }
    Ok(())
}

pub async fn run_section(registry: &Registry, section: &str) -> Result<()> {
    match section {
        "runtime" => runtimes_menu(registry).await,
        "terminal" => open_terminal_flow(registry).await,
        "file" => files_menu(registry).await,
        "settings" => settings_menu(registry),
        "help" => help_menu(),
        "diagnostics" | "doctor" => diagnostics_menu(registry).await,
        _ => bail!("unknown interactive section: {section}"),
    }
}

async fn runtimes_menu(registry: &Registry) -> Result<()> {
    loop {
        heading("Runtimes");
        println!("  1. Add a runtime");
        println!("  2. List and inspect runtimes");
        println!("  3. Test a runtime connection");
        println!("  4. Set the default runtime");
        println!("  5. Remove a runtime");
        println!("  0. Back");
        match read_choice(
            "Select",
            &[
                "Add a runtime",
                "List and inspect runtimes",
                "Test a runtime connection",
                "Set the default runtime",
                "Remove a runtime",
            ],
        )? {
            Some(1) => add_runtime_wizard(registry)?,
            Some(2) => list_runtime_profiles(registry)?,
            Some(3) => test_runtime_flow(registry).await?,
            Some(4) => set_default_flow(registry)?,
            Some(5) => remove_runtime_flow(registry)?,
            Some(usize::MAX) => {}
            Some(_) | None => break,
        }
    }
    Ok(())
}

fn add_runtime_wizard(registry: &Registry) -> Result<()> {
    heading("Add runtime");
    println!("Choose the connection transport:");
    println!("  1. WebSocket (HTTPS/WSS endpoint; works with temporary tunnels)");
    println!("  2. SSH host (OpenSSH forwarding)");
    let transport = loop {
        match read_choice(
            "Transport",
            &[
                "WebSocket (HTTPS/WSS endpoint)",
                "SSH host (OpenSSH forwarding)",
            ],
        )? {
            Some(1) => break "websocket",
            Some(2) => break "ssh",
            Some(usize::MAX) => {}
            Some(_) | None => return Ok(()),
        }
    };

    let name = prompt_line("Profile name", Some("runtime"))?;
    let endpoint = if transport == "ssh" {
        prompt_line("SSH target (ssh://user@host[:port]/agent-port)", None)?
    } else {
        prompt_line("HTTPS/WSS endpoint (https://origin or wss://host/ws)", None)?
    };
    let (auth_mode, token) = if transport == "ssh" {
        println!("SSH uses strict host-key checking and public-key authentication.");
        let token = rpassword::prompt_password("Rterm agent Bearer token (input hidden): ")
            .context("could not read agent token")?;
        ("bearer", Some(token))
    } else {
        println!("Agent authentication:");
        println!("  1. Bearer token (recommended)");
        println!(
            "  2. No authentication (shared room; endpoint holders have shell and file access)"
        );
        match read_choice(
            "Agent authentication",
            &[
                "Bearer token (recommended)",
                "No authentication (shared room; all endpoint holders have shell and file access)",
            ],
        )? {
            Some(1) => {
                let token = rpassword::prompt_password("Rterm agent Bearer token (input hidden): ")
                    .context("could not read agent token")?;
                ("bearer", Some(token))
            }
            Some(2) => {
                println!(
                    "WARNING: no agent authentication; every endpoint holder shares all PTYs and files."
                );
                ("none", None)
            }
            Some(usize::MAX) => return Ok(()),
            Some(_) | None => return Ok(()),
        }
    };

    println!("Profile lifetime: temporary 12-hour renewable lease by default.");
    let profile = registry.add_runtime_profile(RuntimeProfileInput {
        name: &name,
        transport,
        auth_mode,
        preset: None,
        endpoint: &endpoint,
        token: token.as_deref(),
        ttl_ms: Some(12 * 60 * 60 * 1000),
    })?;
    println!("Runtime registered.");
    print_profile(&profile, registry)?;
    Ok(())
}

fn list_runtime_profiles(registry: &Registry) -> Result<()> {
    heading("Saved runtimes");
    let profiles = registry.list_runtimes()?;
    if profiles.is_empty() {
        println!("No runtime profiles registered.");
        return Ok(());
    }
    let default_id = registry
        .default_runtime()?
        .map(|profile| profile.profile_id);
    for (index, profile) in profiles.iter().enumerate() {
        println!(
            "  {}. {}{}",
            index + 1,
            profile.name,
            if Some(profile.profile_id) == default_id {
                "  [default]"
            } else {
                ""
            }
        );
        println!(
            "     transport={}  agent-auth={}  lifetime={}  endpoint={}",
            profile.transport,
            profile.auth_mode,
            format_runtime_lifetime(profile),
            profile.endpoint
        );
    }
    Ok(())
}

fn print_profile(profile: &crate::registry::RuntimeProfile, registry: &Registry) -> Result<()> {
    println!("Name: {}", profile.name);
    println!("Transport: {}", profile.transport);
    println!("Agent authentication: {}", profile.auth_mode);
    println!("Endpoint: {}", profile.endpoint);
    println!("Lifetime: {}", format_runtime_lifetime(profile));
    if registry
        .default_runtime()?
        .is_some_and(|default| default.profile_id == profile.profile_id)
    {
        println!("Default: yes");
    }
    Ok(())
}

async fn test_runtime_flow(registry: &Registry) -> Result<()> {
    let Some(name) = choose_runtime(registry)? else {
        return Ok(());
    };
    match client::test_runtime(registry, &name).await {
        Ok(info) => {
            println!("Connection successful.");
            println!(
                "Agent: {} on {} ({}/{})",
                info.agent_version, info.hostname, info.os, info.architecture
            );
            println!("Protocol: {}", info.protocol_version);
            println!("Capabilities: {}", info.capabilities.join(", "));
        }
        Err(error) => println!("Connection failed: {error:#}"),
    }
    Ok(())
}

fn set_default_flow(registry: &Registry) -> Result<()> {
    let Some(name) = choose_runtime(registry)? else {
        return Ok(());
    };
    registry.set_default_runtime(&name)?;
    println!("Default runtime set to {name}.");
    Ok(())
}

fn remove_runtime_flow(registry: &Registry) -> Result<()> {
    let Some(name) = choose_runtime(registry)? else {
        return Ok(());
    };
    registry.remove_runtime(&name)?;
    println!("Runtime removed: {name}");
    Ok(())
}

pub fn choose_runtime(registry: &Registry) -> Result<Option<String>> {
    let profiles = registry.list_runtimes()?;
    if let Some(default) = registry.default_runtime()? {
        return Ok(Some(default.name));
    }
    match profiles.as_slice() {
        [] => {
            println!("No runtimes are configured. Choose Runtimes > Add a runtime first.");
            Ok(None)
        }
        [only] => Ok(Some(only.name.clone())),
        _ => {
            println!("Choose a runtime:");
            let labels: Vec<String> = profiles
                .iter()
                .map(|profile| profile.name.clone())
                .collect();
            match read_choice("Runtime", &labels)? {
                Some(index) => Ok(Some(profiles[index - 1].name.clone())),
                None => Ok(None),
            }
        }
    }
}

async fn open_terminal_flow(registry: &Registry) -> Result<()> {
    let Some(runtime_name) = choose_runtime(registry)? else {
        return Ok(());
    };
    client::open_remote_shell(registry, &runtime_name).await
}

async fn files_menu(registry: &Registry) -> Result<()> {
    loop {
        heading("Files and transfers");
        println!("  1. Upload a local file");
        println!("  2. Download a remote file");
        println!("  0. Back");
        match read_choice("Select", &["Upload a local file", "Download a remote file"])? {
            Some(1) => {
                let Some(runtime) = choose_runtime(registry)? else {
                    continue;
                };
                let local = prompt_line("Local file path", None)?;
                let remote = prompt_line("Remote destination path", None)?;
                match client::upload_file(registry, &runtime, Path::new(&local), &remote, None)
                    .await
                {
                    Ok((bytes, sha)) => println!("Uploaded {bytes} bytes. SHA-256: {sha}"),
                    Err(error) => println!("Upload failed: {error:#}"),
                }
            }
            Some(2) => {
                let Some(runtime) = choose_runtime(registry)? else {
                    continue;
                };
                let remote = prompt_line("Remote file path", None)?;
                let local = prompt_line("Local destination path", None)?;
                match client::download_file(
                    registry,
                    &runtime,
                    &remote,
                    Path::new(&local),
                    1024 * 1024,
                )
                .await
                {
                    Ok((bytes, sha)) => println!("Downloaded {bytes} bytes. SHA-256: {sha}"),
                    Err(error) => println!("Download failed: {error:#}"),
                }
            }
            Some(usize::MAX) => {}
            Some(_) | None => break,
        }
    }
    Ok(())
}

async fn diagnostics_menu(registry: &Registry) -> Result<()> {
    loop {
        heading("Diagnostics");
        println!("  1. Test a runtime connection");
        println!("  2. Show local runtime configuration summary");
        println!("  0. Back");
        match read_choice(
            "Select",
            &[
                "Test a runtime connection",
                "Show local runtime configuration summary",
            ],
        )? {
            Some(1) => test_runtime_flow(registry).await?,
            Some(2) => {
                let profiles = registry.list_runtimes()?;
                println!("Rterm {}", env!("CARGO_PKG_VERSION"));
                println!("Saved runtimes: {}", profiles.len());
                println!(
                    "Default runtime: {}",
                    registry
                        .default_runtime()?
                        .map_or("none".to_owned(), |item| item.name)
                );
                println!(
                    "Credentials are stored by the operating-system credential manager and are not included here."
                );
            }
            Some(usize::MAX) => {}
            Some(_) | None => break,
        }
    }
    Ok(())
}

fn settings_menu(registry: &Registry) -> Result<()> {
    loop {
        heading("Settings");
        println!(
            "Current default runtime: {}",
            registry
                .default_runtime()?
                .map_or("not set".to_owned(), |item| item.name)
        );
        println!("  1. Set default runtime");
        println!("  2. Clear default runtime");
        println!("  0. Back");
        match read_choice("Select", &["Set default runtime", "Clear default runtime"])? {
            Some(1) => set_default_flow(registry)?,
            Some(2) => {
                registry.clear_default_runtime()?;
                println!("Default runtime cleared.");
            }
            Some(usize::MAX) => {}
            Some(_) | None => break,
        }
    }
    Ok(())
}

fn help_menu() -> Result<()> {
    loop {
        heading("Help and commands");
        println!("  1. Search commands by task");
        println!("  0. Back");
        println!();
        println!("Examples:");
        println!("  rterm runtime add --name lab --endpoint https://HOST --auth none");
        println!("  rterm terminal --runtime lab");
        println!("  rterm file upload archive.zip /tmp/archive.zip --runtime lab");
        println!();
        println!("Use --help after any command for every available option.");
        match read_choice("Select", &["Search commands by task"])? {
            Some(1) => command_search()?,
            Some(_) | None => break,
        }
    }
    Ok(())
}

fn command_search() -> Result<()> {
    let query = prompt_line(
        "Search for an action (e.g. add runtime, open shell, upload file)",
        None,
    )?
    .to_ascii_lowercase();
    let commands = [
        (
            "add runtime",
            "connect runtime websocket ssh tunnel",
            "rterm runtime add --name NAME --endpoint URL --auth bearer|none",
        ),
        (
            "list runtimes",
            "show saved connections",
            "rterm runtime list",
        ),
        (
            "test connection",
            "check agent connection protocol capabilities",
            "rterm runtime test NAME",
        ),
        (
            "set default runtime",
            "choose default connection",
            "rterm runtime default NAME",
        ),
        (
            "remove runtime",
            "delete saved profile",
            "rterm runtime remove NAME",
        ),
        (
            "open remote shell",
            "connect project linux bash shell in this powershell terminal",
            "rterm terminal [--runtime NAME]",
        ),
        (
            "upload file",
            "send copy push file to linux runtime",
            "rterm file upload LOCAL REMOTE --runtime NAME",
        ),
        (
            "download file",
            "receive copy pull file from linux runtime",
            "rterm file download REMOTE LOCAL --runtime NAME",
        ),
        (
            "diagnostics",
            "doctor inspect local configuration",
            "rterm doctor",
        ),
        ("settings", "default runtime preferences", "rterm settings"),
    ];
    let terms: Vec<_> = query.split_whitespace().collect();
    let mut matches = Vec::new();
    for (title, keywords, command) in commands {
        let searchable = format!("{title} {keywords} {command}").to_ascii_lowercase();
        if terms.iter().all(|term| searchable.contains(term)) {
            matches.push((title, command));
        }
    }
    if matches.is_empty() {
        println!(
            "No matching action. Try words such as runtime, shell, upload, download or diagnostics."
        );
    } else {
        println!("Matching actions:");
        for (title, command) in matches {
            println!("  {title}");
            println!("    {command}");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{MenuChoice, parse_menu_choice};

    #[test]
    fn numeric_menu_choices_are_bounded_and_case_insensitive_for_navigation() {
        assert_eq!(parse_menu_choice("1", 7), MenuChoice::Select(1));
        assert_eq!(parse_menu_choice("7", 7), MenuChoice::Select(7));
        assert_eq!(parse_menu_choice("8", 7), MenuChoice::Invalid);
        assert_eq!(parse_menu_choice("-1", 7), MenuChoice::Invalid);
        assert_eq!(parse_menu_choice("hello", 7), MenuChoice::Invalid);
        assert_eq!(parse_menu_choice("0", 7), MenuChoice::Back);
        assert_eq!(parse_menu_choice("B", 7), MenuChoice::Back);
        assert_eq!(parse_menu_choice("Back", 7), MenuChoice::Back);
        assert_eq!(parse_menu_choice("Q", 7), MenuChoice::Back);
    }
}
