use crate::{client, registry::Registry};
use anyhow::{Context, Result, bail};
use crossterm::{
    cursor,
    event::{self, Event, KeyCode, KeyEventKind, KeyModifiers},
    execute,
    terminal::{self, Clear, ClearType},
};
use std::{
    io::{self, Write},
    path::Path,
    time::Duration,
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

pub fn confirm(label: &str) -> Result<bool> {
    let answer = prompt_line(&format!("{label} [y/N]"), Some("n"))?;
    Ok(matches!(answer.to_ascii_lowercase().as_str(), "y" | "yes"))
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

struct MenuTerminalGuard;

impl MenuTerminalGuard {
    fn enter() -> Result<Self> {
        terminal::enable_raw_mode().context("could not enable interactive keyboard mode")?;
        if let Err(error) = execute!(io::stdout(), cursor::Hide) {
            let _ = terminal::disable_raw_mode();
            return Err(error).context("could not initialize the menu display");
        }
        Ok(Self)
    }
}

impl Drop for MenuTerminalGuard {
    fn drop(&mut self) {
        // Restore the terminal even when input handling returns an error.
        let _ = execute!(io::stdout(), cursor::Show);
        let _ = terminal::disable_raw_mode();
        let _ = writeln!(io::stdout());
    }
}

fn move_selection(current: usize, direction: i8, max: usize) -> usize {
    if max == 0 {
        return 0;
    }
    match direction {
        -1 if current <= 1 => max,
        -1 => current - 1,
        1 if current >= max => 1,
        1 => current + 1,
        _ => current.clamp(1, max),
    }
}

fn read_choice<T: AsRef<str>>(prompt: &str, options: &[T]) -> Result<Option<usize>> {
    let max = options.len();
    if max == 0 {
        return Ok(None);
    }

    let _terminal = MenuTerminalGuard::enter()?;
    let mut selected = 1;
    let mut stdout = io::stdout().lock();

    loop {
        execute!(
            stdout,
            cursor::MoveToColumn(0),
            Clear(ClearType::CurrentLine)
        )?;
        write!(
            stdout,
            "{prompt}: {}  [{selected}/{max}]  ↑/↓ move · Enter select · 1-9 shortcut · Esc back · ? help",
            options[selected - 1].as_ref()
        )?;
        stdout.flush()?;

        if !event::poll(Duration::from_millis(250))? {
            continue;
        }
        let Event::Key(key) = event::read()? else {
            continue;
        };
        if key.kind != KeyEventKind::Press {
            continue;
        }

        match key.code {
            KeyCode::Up => selected = move_selection(selected, -1, max),
            KeyCode::Down => selected = move_selection(selected, 1, max),
            KeyCode::Enter => return Ok(Some(selected)),
            KeyCode::Esc | KeyCode::Backspace => return Ok(None),
            KeyCode::Char('?') => {
                writeln!(
                    stdout,
                    "\r\nKeyboard: ↑/↓ move, Enter select, 1-9 choose directly, Esc/0 go back, q back, Ctrl+C cancel."
                )?;
            }
            KeyCode::Char('q' | 'Q') => return Ok(None),
            KeyCode::Char('c' | 'C') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                bail!("menu cancelled");
            }
            KeyCode::Char(digit @ '0'..='9') => match parse_menu_choice(&digit.to_string(), max) {
                MenuChoice::Select(choice) => return Ok(Some(choice)),
                MenuChoice::Back => return Ok(None),
                MenuChoice::Invalid => {}
            },
            _ => {}
        }
    }
}

fn heading(title: &str) {
    println!();
    println!("RTERM  /  {title}");
    println!("{}", "─".repeat(title.len().saturating_add(9).min(72)));
}

pub async fn run_home(registry: &Registry) -> Result<()> {
    loop {
        heading("Home");
        println!("Saved terminals (alphabetical; status is last known)");
        let records = registry.list_terminal_records(None)?;
        for record in records.iter().take(4) {
            let runtime = registry.runtime_by_id(record.runtime_profile_id)?;
            println!(
                "  {:<16} {:<16} {:<12} {}",
                record.name, runtime.name, record.status, record.cwd
            );
        }
        if records.is_empty() {
            println!("  No saved terminals yet. Add a runtime and open your first terminal.");
        }
        println!();
        println!("  1. Open a terminal");
        println!("  2. Runtimes");
        println!("  3. Terminals");
        println!("  4. Files and transfers");
        println!("  5. Diagnostics");
        println!("  6. Settings");
        println!("  7. Help and commands");
        println!("  0. Quit");
        println!("  ↑/↓ Navigate   Enter Select   Esc Back   ? Help   Q Quit");
        match read_choice(
            "Select",
            &[
                "Open a terminal",
                "Runtimes",
                "Terminals",
                "Files and transfers",
                "Diagnostics",
                "Settings",
                "Help and commands",
            ],
        )? {
            Some(1) => open_terminal_flow(registry).await?,
            Some(2) => runtimes_menu(registry).await?,
            Some(3) => terminals_menu(registry).await?,
            Some(4) => files_menu(registry).await?,
            Some(5) => diagnostics_menu(registry).await?,
            Some(6) => settings_menu(registry)?,
            Some(7) => help_menu()?,
            Some(usize::MAX) => {}
            Some(_) | None => break,
        }
    }
    Ok(())
}

pub async fn run_section(registry: &Registry, section: &str) -> Result<()> {
    match section {
        "runtime" => runtimes_menu(registry).await,
        "terminal" => terminals_menu(registry).await,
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
    println!("Choose how Rterm reaches the agent:");
    println!("  1. Colab Quick Tunnel (WebSocket)");
    println!("  2. Secure WebSocket endpoint");
    println!("  3. SSH host (OpenSSH forwarding)");
    let transport_choice = loop {
        match read_choice(
            "Transport",
            &[
                "Colab Quick Tunnel (WebSocket preset)",
                "Secure WebSocket endpoint",
                "SSH host (OpenSSH forwarding)",
            ],
        )? {
            Some(1) => break ("websocket", Some("colab")),
            Some(2) => break ("websocket", None),
            Some(3) => break ("ssh", None),
            Some(usize::MAX) => {}
            Some(_) | None => return Ok(()),
        }
    };

    let name = prompt_line(
        "Profile name",
        Some(if transport_choice.1 == Some("colab") {
            "colab"
        } else {
            "runtime"
        }),
    )?;
    let endpoint = if transport_choice.0 == "ssh" {
        prompt_line("SSH target (ssh://user@host[:port]/agent-port)", None)?
    } else {
        prompt_line(
            if transport_choice.1 == Some("colab") {
                "Colab Quick Tunnel HTTPS URL"
            } else {
                "WebSocket endpoint (https://origin or wss://host/ws)"
            },
            None,
        )?
    };
    let (auth_mode, token) = if transport_choice.0 == "ssh" {
        println!("SSH uses strict host-key checking and public-key authentication.");
        let token = rpassword::prompt_password("Rterm agent Bearer token (input hidden): ")
            .context("could not read agent token")?;
        ("bearer", Some(token))
    } else {
        println!("Agent authentication:");
        println!("  1. Bearer token (recommended)");
        println!(
            "  2. No authentication (shared room; anyone who can reach the endpoint has shell and file access)"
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
                println!("WARNING: this endpoint is an unauthenticated shared room.");
                if !confirm(
                    "Acknowledge that every endpoint holder can control all PTYs and files",
                )? {
                    println!("Runtime not added.");
                    return Ok(());
                }
                ("none", None)
            }
            Some(usize::MAX) => return Ok(()),
            Some(_) | None => return Ok(()),
        }
    };

    let profile = registry.add_runtime_profile(
        &name,
        transport_choice.0,
        auth_mode,
        transport_choice.1,
        &endpoint,
        token.as_deref(),
    )?;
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
            "     transport={}  agent-auth={}  preset={}  endpoint={}",
            profile.transport,
            profile.auth_mode,
            profile.preset.as_deref().unwrap_or("custom"),
            profile.endpoint
        );
    }
    Ok(())
}

fn print_profile(profile: &crate::registry::RuntimeProfile, registry: &Registry) -> Result<()> {
    println!("Name: {}", profile.name);
    println!("Transport: {}", profile.transport);
    println!("Agent authentication: {}", profile.auth_mode);
    println!("Preset: {}", profile.preset.as_deref().unwrap_or("none"));
    println!("Endpoint: {}", profile.endpoint);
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
    if !confirm(&format!(
        "Remove runtime profile '{name}' and its saved terminal records"
    ))? {
        println!("Removal cancelled.");
        return Ok(());
    }
    registry.remove_runtime(&name)?;
    println!("Runtime removed: {name}");
    Ok(())
}

pub fn choose_runtime(registry: &Registry) -> Result<Option<String>> {
    let profiles = registry.list_runtimes()?;
    if profiles.is_empty() {
        println!("No runtime profiles. Choose Runtimes > Add a runtime first.");
        return Ok(None);
    }
    let default = registry.default_runtime()?;
    println!("Choose a runtime:");
    for (i, profile) in profiles.iter().enumerate() {
        println!(
            "  {}. {}{}",
            i + 1,
            profile.name,
            if default
                .as_ref()
                .is_some_and(|item| item.profile_id == profile.profile_id)
            {
                " [default]"
            } else {
                ""
            }
        );
    }
    let labels: Vec<String> = profiles
        .iter()
        .map(|profile| {
            format!(
                "{}{}",
                profile.name,
                if default
                    .as_ref()
                    .is_some_and(|item| item.profile_id == profile.profile_id)
                {
                    " [default]"
                } else {
                    ""
                }
            )
        })
        .collect();
    match read_choice("Runtime", &labels)? {
        Some(index) => Ok(Some(profiles[index - 1].name.clone())),
        None => Ok(None),
    }
}

async fn open_terminal_flow(registry: &Registry) -> Result<()> {
    heading("Open a terminal");
    let Some(runtime_name) = choose_runtime(registry)? else {
        return Ok(());
    };
    let terminals = match client::list_terminals(registry, Some(&runtime_name)).await {
        Ok(items) => items,
        Err(error) => {
            println!("Could not list terminals on {runtime_name}: {error:#}");
            return Ok(());
        }
    };
    println!("Choose a terminal or create a new one:");
    let mut labels = vec!["Create a new terminal".to_owned()];
    labels.extend(terminals.iter().map(|(_, terminal)| {
        format!(
            "{}  [{:?}]  {}",
            terminal.name, terminal.status, terminal.cwd
        )
    }));
    match read_choice("Terminal", &labels)? {
        Some(1) => create_and_attach(registry, &runtime_name).await?,
        Some(index) => {
            if let Some((_, terminal)) = terminals.get(index - 2) {
                client::attach_terminal(registry, terminal.terminal_id).await?;
            }
        }
        None => {}
    }
    Ok(())
}

async fn create_and_attach(registry: &Registry, runtime_name: &str) -> Result<()> {
    let name = prompt_line("Terminal name", Some("main"))?;
    let shell = prompt_line("Shell", Some("/bin/bash"))?;
    let cwd = prompt_line(
        "Working directory (leave blank for the runtime default)",
        None,
    )?;
    let terminal = client::create_terminal(
        registry,
        runtime_name,
        &name,
        Some(shell),
        if cwd.is_empty() { None } else { Some(cwd) },
        120,
        32,
    )
    .await?;
    println!(
        "Created terminal {} ({})",
        terminal.name, terminal.terminal_id
    );
    client::attach_terminal(registry, terminal.terminal_id).await
}

async fn terminals_menu(registry: &Registry) -> Result<()> {
    loop {
        heading("Terminals");
        println!("  1. List terminals");
        println!("  2. Create a terminal");
        println!("  3. Open/attach a terminal");
        println!("  4. Close a terminal");
        println!("  0. Back");
        match read_choice(
            "Select",
            &[
                "List terminals",
                "Create a terminal",
                "Open or attach a terminal",
                "Close a terminal",
            ],
        )? {
            Some(1) => list_terminals_flow(registry).await?,
            Some(2) => {
                if let Some(runtime) = choose_runtime(registry)? {
                    create_and_attach(registry, &runtime).await?;
                }
            }
            Some(3) => open_terminal_flow(registry).await?,
            Some(4) => close_terminal_flow(registry).await?,
            Some(usize::MAX) => {}
            Some(_) | None => break,
        }
    }
    Ok(())
}

async fn list_terminals_flow(registry: &Registry) -> Result<()> {
    heading("Terminals");
    let runtime = choose_runtime(registry)?;
    let Some(runtime) = runtime else {
        return Ok(());
    };
    match client::list_terminals(registry, Some(&runtime)).await {
        Ok(items) if items.is_empty() => println!("No saved terminals for {runtime}."),
        Ok(items) => {
            for (_, terminal) in items {
                println!(
                    "{}  [{}]  {:?}  {}",
                    terminal.name, terminal.terminal_id, terminal.status, terminal.cwd
                );
            }
        }
        Err(error) => println!("Could not list terminals: {error:#}"),
    }
    Ok(())
}

async fn close_terminal_flow(registry: &Registry) -> Result<()> {
    let records: Vec<_> = registry
        .list_terminal_records(None)?
        .into_iter()
        .filter(|record| {
            !matches!(
                record.status.as_str(),
                "lost" | "closed" | "exited" | "failed"
            )
        })
        .collect();
    if records.is_empty() {
        println!("No closable terminals are saved.");
        return Ok(());
    }
    println!("Choose a terminal to close:");
    for (i, record) in records.iter().enumerate() {
        println!(
            "  {}. {}  [{}]  {}",
            i + 1,
            record.name,
            record.terminal_id,
            record.status
        );
    }
    let labels: Vec<String> = records
        .iter()
        .map(|record| {
            format!(
                "{}  [{}]  {}",
                record.name, record.status, record.terminal_id
            )
        })
        .collect();
    let Some(index) = read_choice("Terminal", &labels)? else {
        return Ok(());
    };
    let record = &records[index - 1];
    if !confirm(&format!(
        "Close terminal '{}'? This terminates its PTY.",
        record.name
    ))? {
        println!("Close cancelled.");
        return Ok(());
    }
    client::close_terminal(registry, record.terminal_id).await?;
    Ok(())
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
                if !confirm(&format!(
                    "Upload {local} to {remote} on {runtime}? The remote file may be replaced"
                ))? {
                    println!("Upload cancelled.");
                    continue;
                }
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
                if Path::new(&local).exists()
                    && !confirm(&format!(
                        "Replace local file {} after download completes?",
                        local
                    ))?
                {
                    println!("Download cancelled.");
                    continue;
                }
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
                    "Saved terminals: {}",
                    registry.list_terminal_records(None)?.len()
                );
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
        println!(
            "  rterm runtime add --name colab --endpoint https://HOST --preset colab --auth none"
        );
        println!("  rterm terminal new --runtime colab --name main");
        println!("  rterm terminal open main");
        println!("  rterm file upload archive.zip /content/archive.zip --runtime colab");
        println!();
        println!("Use --help after any command for every available option.");
        match read_choice("Select", &["Search commands by task"])? {
            Some(1) => command_search()?,
            Some(usize::MAX) => {}
            Some(_) | None => break,
        }
    }
    Ok(())
}

fn command_search() -> Result<()> {
    let query = prompt_line(
        "Search for an action (e.g. add runtime, attach shell, upload file)",
        None,
    )?
    .to_ascii_lowercase();
    let commands = [
        (
            "add runtime",
            "connect runtime colab websocket ssh",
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
            "rterm runtime remove NAME --yes",
        ),
        (
            "create terminal",
            "new shell session",
            "rterm terminal new --runtime NAME --name SHELL",
        ),
        (
            "open terminal",
            "attach shell reconnect by terminal name",
            "rterm terminal open NAME",
        ),
        (
            "list terminals",
            "show terminal sessions",
            "rterm terminal list",
        ),
        (
            "close terminal",
            "terminate shell pty",
            "rterm terminal close --id UUID --yes",
        ),
        (
            "upload file",
            "send copy push file to linux runtime",
            "rterm file upload LOCAL REMOTE --runtime NAME --yes",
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
            "No matching action. Try words such as runtime, terminal, upload, download or diagnostics."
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
    use super::{MenuChoice, move_selection, parse_menu_choice};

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

    #[test]
    fn arrow_navigation_wraps_without_leaving_the_option_range() {
        assert_eq!(move_selection(1, -1, 7), 7);
        assert_eq!(move_selection(7, 1, 7), 1);
        assert_eq!(move_selection(3, -1, 7), 2);
        assert_eq!(move_selection(3, 1, 7), 4);
        assert_eq!(move_selection(1, 0, 7), 1);
        assert_eq!(move_selection(1, 1, 0), 0);
    }
}
