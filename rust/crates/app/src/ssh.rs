use anyhow::{Context, Result, bail};
use std::{
    io,
    net::SocketAddr,
    pin::Pin,
    process::Stdio,
    task::{Context as TaskContext, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf, copy_bidirectional},
    net::{TcpListener, TcpStream},
    process::{Child, ChildStderr, ChildStdin, ChildStdout, Command},
    task::JoinHandle,
    time::{Instant, timeout},
};
use url::Url;

const DEFAULT_SSH_PORT: u16 = 22;
const DEFAULT_AGENT_PORT: u16 = 7447;
const LOOPBACK_PAIR_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SshEndpoint {
    pub username: Option<String>,
    pub host: String,
    pub ssh_port: u16,
    pub agent_port: u16,
}

impl SshEndpoint {
    pub fn parse(value: &str) -> Result<Self> {
        let url = Url::parse(value).context("invalid SSH runtime URI")?;
        if url.scheme() != "ssh" {
            bail!("SSH runtime endpoint must use ssh://");
        }
        if url.password().is_some() || url.query().is_some() || url.fragment().is_some() {
            bail!("SSH runtime URI cannot contain a password, query or fragment");
        }

        let username = if url.username().is_empty() {
            None
        } else {
            let value = url.username();
            if value.contains('%')
                || value.starts_with('-')
                || !value
                    .chars()
                    .all(|character| character.is_ascii_alphanumeric() || "._-".contains(character))
            {
                bail!(
                    "SSH username must contain only ASCII letters, digits, dot, underscore or hyphen and must not start with a hyphen"
                );
            }
            Some(value.to_owned())
        };

        let raw_host = url
            .host_str()
            .context("SSH runtime URI must specify a host")?;
        let unbracketed_host = raw_host.trim_start_matches('[').trim_end_matches(']');
        if unbracketed_host.is_empty()
            || unbracketed_host.starts_with('-')
            || unbracketed_host.chars().any(char::is_control)
            || unbracketed_host.chars().any(char::is_whitespace)
        {
            bail!("SSH host is invalid");
        }
        let host = if unbracketed_host.contains(':') {
            format!("[{unbracketed_host}]")
        } else {
            unbracketed_host.to_owned()
        };

        let ssh_port = url.port().unwrap_or(DEFAULT_SSH_PORT);
        if ssh_port == 0 {
            bail!("SSH port must be between 1 and 65535");
        }
        let path = url.path();
        let agent_port = match path {
            "" | "/" => DEFAULT_AGENT_PORT,
            value if value.starts_with('/') && value[1..].parse::<u16>().is_ok() => {
                value[1..].parse::<u16>().expect("port parsed above")
            }
            _ => bail!(
                "SSH runtime URI path must be empty or contain one remote agent port, for example /7447"
            ),
        };
        if agent_port == 0 {
            bail!("remote agent port must be between 1 and 65535");
        }

        Ok(Self {
            username,
            host,
            ssh_port,
            agent_port,
        })
    }

    pub fn target(&self) -> String {
        match &self.username {
            Some(username) => format!("{username}@{}", self.host),
            None => self.host.clone(),
        }
    }

    pub fn arguments(&self) -> Vec<String> {
        vec![
            "-F".to_owned(),
            "none".to_owned(),
            "-o".to_owned(),
            "BatchMode=yes".to_owned(),
            "-o".to_owned(),
            "StrictHostKeyChecking=yes".to_owned(),
            "-o".to_owned(),
            "UpdateHostKeys=no".to_owned(),
            "-o".to_owned(),
            "VerifyHostKeyDNS=no".to_owned(),
            "-o".to_owned(),
            "ForwardAgent=no".to_owned(),
            "-o".to_owned(),
            "PasswordAuthentication=no".to_owned(),
            "-o".to_owned(),
            "KbdInteractiveAuthentication=no".to_owned(),
            "-o".to_owned(),
            "PubkeyAuthentication=yes".to_owned(),
            "-o".to_owned(),
            "PreferredAuthentications=publickey".to_owned(),
            "-o".to_owned(),
            "ExitOnForwardFailure=yes".to_owned(),
            "-o".to_owned(),
            "ClearAllForwardings=yes".to_owned(),
            "-o".to_owned(),
            "ConnectTimeout=10".to_owned(),
            "-o".to_owned(),
            "ServerAliveInterval=15".to_owned(),
            "-o".to_owned(),
            "ServerAliveCountMax=3".to_owned(),
            "-o".to_owned(),
            "RequestTTY=no".to_owned(),
            "-o".to_owned(),
            "ControlMaster=no".to_owned(),
            "-o".to_owned(),
            "ControlPath=none".to_owned(),
            "-T".to_owned(),
            "-p".to_owned(),
            self.ssh_port.to_string(),
            "-W".to_owned(),
            format!("127.0.0.1:{}", self.agent_port),
            self.target(),
        ]
    }
}

pub struct SshTunnel {
    _child: Child,
    socket: Option<TcpStream>,
    local_addr: SocketAddr,
    bridge_task: JoinHandle<()>,
    stderr_task: JoinHandle<()>,
}

impl SshTunnel {
    pub async fn start(endpoint: &str) -> Result<Self> {
        let endpoint = SshEndpoint::parse(endpoint)?;
        let mut command = Command::new("ssh");
        command.args(endpoint.arguments());
        Self::spawn(command).await
    }

    #[cfg(test)]
    async fn start_fake(endpoint: &str) -> Result<Self> {
        SshEndpoint::parse(endpoint)?;
        Self::spawn(fake_ssh_command()).await
    }

    async fn spawn(mut command: Command) -> Result<Self> {
        // The loopback pair is created and peer-checked by this process. No
        // OpenSSH diagnostic is treated as proof of local port ownership.
        let (local_addr, socket, proxy_stream) = create_loopback_stream_pair().await?;

        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let mut child = command
            .spawn()
            .context("could not start the system OpenSSH client (ssh)")?;
        let stdin = child
            .stdin
            .take()
            .context("OpenSSH stdin pipe was not available")?;
        let stdout = child
            .stdout
            .take()
            .context("OpenSSH stdout pipe was not available")?;
        let stderr = child
            .stderr
            .take()
            .context("OpenSSH stderr pipe was not available")?;

        let bridge_task = tokio::spawn(async move {
            let mut local = proxy_stream;
            let mut process = SshProcessStream { stdout, stdin };
            let _ = copy_bidirectional(&mut local, &mut process).await;
        });
        let stderr_task = tokio::spawn(drain_stderr(stderr));

        Ok(Self {
            _child: child,
            socket: Some(socket),
            local_addr,
            bridge_task,
            stderr_task,
        })
    }

    pub fn websocket_endpoint(&self) -> String {
        format!("ws://{}/ws", self.local_addr)
    }

    pub fn take_stream(&mut self) -> Result<TcpStream> {
        self.socket
            .take()
            .context("SSH WebSocket stream was already taken")
    }
}

impl Drop for SshTunnel {
    fn drop(&mut self) {
        // Dropping the Child below invokes Tokio's kill_on_drop guard. Abort
        // both pipe owners as well so no detached task outlives this tunnel.
        self.bridge_task.abort();
        self.stderr_task.abort();
        self.socket.take();
    }
}

struct SshProcessStream {
    stdout: ChildStdout,
    stdin: ChildStdin,
}

impl AsyncRead for SshProcessStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stdout).poll_read(cx, buffer)
    }
}

impl AsyncWrite for SshProcessStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().stdin).poll_write(cx, buffer)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stdin).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stdin).poll_shutdown(cx)
    }
}

async fn create_loopback_stream_pair() -> Result<(SocketAddr, TcpStream, TcpStream)> {
    let listener = TcpListener::bind(("127.0.0.1", 0))
        .await
        .context("could not bind the private loopback stream pair")?;
    let local_addr = listener
        .local_addr()
        .context("could not inspect the private loopback stream pair")?;
    let socket = timeout(LOOPBACK_PAIR_TIMEOUT, TcpStream::connect(local_addr))
        .await
        .context("timed out creating the private loopback client socket")?
        .context("could not create the private loopback client socket")?;
    let expected_peer = socket
        .local_addr()
        .context("could not inspect the private loopback client socket")?;

    let deadline = Instant::now() + LOOPBACK_PAIR_TIMEOUT;
    let proxy_stream = loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            bail!("timed out accepting the private loopback client socket");
        }
        let (stream, peer) = timeout(remaining, listener.accept())
            .await
            .context("timed out accepting the private loopback client socket")?
            .context("could not accept the private loopback client socket")?;
        if peer == expected_peer {
            break stream;
        }
        // A different local process may race the ephemeral listener. It is
        // rejected; only this process's pre-established socket is bridged.
        drop(stream);
    };
    drop(listener);

    socket
        .set_nodelay(true)
        .context("could not configure the private loopback client socket")?;
    proxy_stream
        .set_nodelay(true)
        .context("could not configure the private loopback proxy socket")?;
    Ok((local_addr, socket, proxy_stream))
}

async fn drain_stderr(mut stderr: ChildStderr) {
    let mut discarded = [0_u8; 8192];
    loop {
        match stderr.read(&mut discarded).await {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
    }
}

#[cfg(test)]
fn fake_ssh_command() -> Command {
    let mut command;
    #[cfg(windows)]
    {
        command = Command::new("powershell.exe");
        command.args([
            "-NoLogo",
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            "$stderrStream = [Console]::OpenStandardError(); $noise = [byte[]]::new(1048576); $stderrStream.Write($noise, 0, $noise.Length); $stderrStream.Flush(); $inputStream = [Console]::OpenStandardInput(); $outputStream = [Console]::OpenStandardOutput(); $buffer = [byte[]]::new(8192); while (($count = $inputStream.Read($buffer, 0, $buffer.Length)) -gt 0) { $outputStream.Write($buffer, 0, $count); $outputStream.Flush() }",
        ]);
    }
    #[cfg(unix)]
    {
        command = Command::new("/bin/sh");
        command.args(["-c", "head -c 1048576 /dev/zero >&2; exec cat"]);
    }
    command
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_tungstenite::{MaybeTlsStream, client_async, tungstenite::client::IntoClientRequest};

    #[tokio::test]
    async fn early_ssh_exit_fails_websocket_startup_and_releases_the_child() {
        let mut command;
        #[cfg(windows)]
        {
            command = Command::new("powershell.exe");
            command.args([
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "$stderrStream = [Console]::OpenStandardError(); $noise = [byte[]]::new(1048576); $stderrStream.Write($noise, 0, $noise.Length); $stderrStream.Flush(); exit 23",
            ]);
        }
        #[cfg(unix)]
        {
            command = Command::new("/bin/sh");
            command.args(["-c", "head -c 1048576 /dev/zero >&2; exit 23"]);
        }

        let mut tunnel = SshTunnel::spawn(command)
            .await
            .expect("fake SSH child should spawn");
        let pid = tunnel._child.id().expect("fake SSH child PID");
        let request = tunnel
            .websocket_endpoint()
            .into_client_request()
            .expect("valid local WebSocket request");
        let stream = tunnel.take_stream().expect("take private loopback stream");
        let handshake = timeout(
            Duration::from_secs(3),
            client_async(request, MaybeTlsStream::Plain(stream)),
        )
        .await
        .expect("failed SSH process should close WebSocket startup");
        assert!(
            handshake.is_err(),
            "an exited SSH child cannot complete the handshake"
        );
        drop(tunnel);
        wait_for_process_exit(pid).await;
    }

    #[tokio::test]
    async fn stdio_forward_drains_stderr_and_owns_independent_children() {
        let mut first = SshTunnel::start_fake("ssh://build@linux.example")
            .await
            .expect("first fake SSH stream should start");
        let mut second = SshTunnel::start_fake("ssh://deploy@linux.example")
            .await
            .expect("second fake SSH stream should start");
        let first_addr = first.local_addr;
        let second_addr = second.local_addr;
        let first_pid = first._child.id().expect("first fake child PID");
        let second_pid = second._child.id().expect("second fake child PID");

        assert_eq!(
            first_addr.ip(),
            "127.0.0.1".parse::<std::net::IpAddr>().unwrap()
        );
        assert_eq!(second_addr.ip(), first_addr.ip());
        assert_ne!(first_addr.port(), second_addr.port());

        let mut first_stream = first.take_stream().expect("take first stream");
        let mut second_stream = second.take_stream().expect("take second stream");
        for (stream, payload) in [
            (&mut first_stream, b"first-profile".as_slice()),
            (&mut second_stream, b"second-profile".as_slice()),
        ] {
            stream
                .write_all(payload)
                .await
                .expect("write through SSH stdio");
            let mut echoed = vec![0; payload.len()];
            timeout(Duration::from_secs(5), stream.read_exact(&mut echoed))
                .await
                .expect("fake SSH echo should not stall")
                .expect("read fake SSH echo");
            assert_eq!(&echoed, payload);
        }

        drop(first);
        wait_for_process_exit(first_pid).await;
        let mut byte = [0_u8; 1];
        assert_eq!(
            timeout(Duration::from_secs(3), first_stream.read(&mut byte))
                .await
                .expect("dropped tunnel should close its stream")
                .expect("read closed first stream"),
            0
        );
        assert!(
            process_exists(second_pid).await,
            "second SSH child must survive"
        );

        second_stream
            .write_all(b"still-independent")
            .await
            .expect("second profile should remain writable");
        let mut echoed = [0_u8; 17];
        timeout(
            Duration::from_secs(5),
            second_stream.read_exact(&mut echoed),
        )
        .await
        .expect("second fake SSH stream should remain live")
        .expect("read second fake SSH echo");
        assert_eq!(&echoed, b"still-independent");

        drop(second);
        wait_for_process_exit(second_pid).await;
        assert_eq!(
            timeout(Duration::from_secs(3), second_stream.read(&mut byte))
                .await
                .expect("second dropped tunnel should close its stream")
                .expect("read closed second stream"),
            0
        );
    }

    #[tokio::test]
    async fn cancelling_tunnel_owner_kills_child_and_pipe_tasks() {
        let (pid_sender, pid_receiver) = tokio::sync::oneshot::channel();
        let owner = tokio::spawn(async move {
            let tunnel = SshTunnel::start_fake("ssh://cancel@linux.example")
                .await
                .expect("fake SSH tunnel should start");
            pid_sender
                .send(tunnel._child.id().expect("fake child PID"))
                .expect("send fake child PID");
            std::future::pending::<()>().await;
            drop(tunnel);
        });
        let pid = pid_receiver.await.expect("receive fake child PID");
        owner.abort();
        let _ = owner.await;
        wait_for_process_exit(pid).await;
    }

    #[test]
    fn parses_default_and_explicit_ssh_routes() {
        let default = SshEndpoint::parse("ssh://build@linux.example").expect("parse default route");
        assert_eq!(default.username.as_deref(), Some("build"));
        assert_eq!(default.host, "linux.example");
        assert_eq!(default.ssh_port, 22);
        assert_eq!(default.agent_port, 7447);

        let explicit =
            SshEndpoint::parse("ssh://deploy@192.0.2.10:2222/9447").expect("parse explicit route");
        assert_eq!(explicit.target(), "deploy@192.0.2.10");
        assert_eq!(explicit.ssh_port, 2222);
        assert_eq!(explicit.agent_port, 9447);
    }

    #[test]
    fn parses_ipv6_as_a_single_ssh_destination() {
        let endpoint =
            SshEndpoint::parse("ssh://ops@[2001:db8::10]:2222/7447").expect("parse IPv6 route");
        assert_eq!(endpoint.host, "[2001:db8::10]");
        assert_eq!(endpoint.target(), "ops@[2001:db8::10]");
    }

    #[test]
    fn rejects_credentials_ambiguous_routes_and_unsafe_usernames() {
        for value in [
            "https://host.example/7447",
            "ssh://user:password@host.example/7447",
            "ssh://user@host.example/7447?token=secret",
            "ssh://user@host.example/7447#fragment",
            "ssh://-oProxyCommand=bad@host.example/7447",
            "ssh://user%20name@host.example/7447",
            "ssh://user!name@host.example/7447",
            "ssh://host.example:0/7447",
            "ssh://host.example:65536/7447",
            "ssh://host.example/0",
            "ssh://host.example/65536",
            "ssh://host.example/not-a-port",
            "ssh://host.example/7447/extra",
        ] {
            assert!(SshEndpoint::parse(value).is_err(), "must reject {value}");
        }
    }

    #[test]
    fn ssh_arguments_are_noninteractive_strict_and_stdio_loopback_only() {
        let endpoint =
            SshEndpoint::parse("ssh://deploy@linux.example:2222/9447").expect("parse route");
        let args = endpoint.arguments();
        let expected = [
            "-F",
            "none",
            "-o",
            "BatchMode=yes",
            "-o",
            "StrictHostKeyChecking=yes",
            "-o",
            "UpdateHostKeys=no",
            "-o",
            "VerifyHostKeyDNS=no",
            "-o",
            "ForwardAgent=no",
            "-o",
            "PasswordAuthentication=no",
            "-o",
            "KbdInteractiveAuthentication=no",
            "-o",
            "PubkeyAuthentication=yes",
            "-o",
            "PreferredAuthentications=publickey",
            "-o",
            "ExitOnForwardFailure=yes",
            "-o",
            "ClearAllForwardings=yes",
            "-o",
            "ConnectTimeout=10",
            "-o",
            "ServerAliveInterval=15",
            "-o",
            "ServerAliveCountMax=3",
            "-o",
            "RequestTTY=no",
            "-o",
            "ControlMaster=no",
            "-o",
            "ControlPath=none",
            "-T",
            "-p",
            "2222",
            "-W",
            "127.0.0.1:9447",
            "deploy@linux.example",
        ];
        assert_eq!(
            args.iter().map(String::as_str).collect::<Vec<_>>(),
            expected
        );
        assert!(!args.iter().any(|arg| arg == "-L" || arg == "-R"));
        assert!(!args.iter().any(|arg| arg.contains("0.0.0.0")));
    }

    async fn process_exists(pid: u32) -> bool {
        #[cfg(windows)]
        {
            let filter = format!("PID eq {pid}");
            let Ok(output) = tokio::process::Command::new("tasklist")
                .args(["/FI", filter.as_str(), "/FO", "CSV", "/NH"])
                .output()
                .await
            else {
                return false;
            };
            String::from_utf8_lossy(&output.stdout).contains(&format!(",\"{pid}\","))
        }
        #[cfg(unix)]
        {
            let Ok(output) = tokio::process::Command::new("ps")
                .args(["-p", &pid.to_string(), "-o", "stat="])
                .output()
                .await
            else {
                return false;
            };
            let state = String::from_utf8_lossy(&output.stdout);
            let state = state.trim();
            !state.is_empty() && !state.starts_with('Z')
        }
    }

    async fn wait_for_process_exit(pid: u32) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if !process_exists(pid).await {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("owned fake SSH child {pid} did not terminate after tunnel drop");
    }
}
