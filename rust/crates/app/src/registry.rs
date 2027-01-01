use anyhow::{Context, Result, anyhow, bail};
use directories::ProjectDirs;
use keyring::Entry;
use rterm_protocol::RuntimeInfo;
use rusqlite::{Connection, OptionalExtension, params};
use std::path::PathBuf;
use uuid::Uuid;

const KEYRING_SERVICE: &str = "com.ethos.rterm";

#[derive(Debug, Clone)]
pub struct RuntimeProfile {
    pub profile_id: Uuid,
    pub name: String,
    pub transport: String,
    pub auth_mode: String,
    pub endpoint: String,
    pub credential_ref: String,
    pub ttl_ms: Option<u64>,
    pub expires_at_unix_ms: Option<u64>,
}

#[derive(Debug, Clone, Copy)]
pub struct RuntimeProfileInput<'a> {
    pub name: &'a str,
    pub transport: &'a str,
    pub auth_mode: &'a str,
    pub preset: Option<&'a str>,
    pub endpoint: &'a str,
    pub token: Option<&'a str>,
    pub ttl_ms: Option<u64>,
}

pub fn format_runtime_lifetime(profile: &RuntimeProfile) -> String {
    let Some(ttl) = profile.ttl_ms else {
        return "persistent".to_owned();
    };
    let remaining = profile
        .expires_at_unix_ms
        .map(|expiry| expiry.saturating_sub(now_ms()))
        .unwrap_or(ttl);
    format!(
        "temporary {} lease ({} remaining)",
        format_duration_ms(ttl),
        format_duration_ms(remaining)
    )
}

fn format_duration_ms(milliseconds: u64) -> String {
    let mut seconds = milliseconds / 1_000;
    let days = seconds / 86_400;
    seconds %= 86_400;
    let hours = seconds / 3_600;
    seconds %= 3_600;
    let minutes = seconds / 60;
    seconds %= 60;

    let mut parts = Vec::new();
    if days > 0 {
        parts.push(format!("{days}d"));
    }
    if hours > 0 {
        parts.push(format!("{hours}h"));
    }
    if minutes > 0 {
        parts.push(format!("{minutes}m"));
    }
    if seconds > 0 || parts.is_empty() {
        parts.push(format!("{seconds}s"));
    }
    parts.join(" ")
}

#[cfg(test)]
#[derive(Debug, Clone)]
pub struct TerminalRecord {
    pub terminal_id: Uuid,
    pub runtime_profile_id: Uuid,
    pub runtime_instance_id: Uuid,
    pub name: String,
    pub status: String,
    pub shell: String,
    pub cwd: String,
    pub last_output_seq: u64,
}

#[derive(Debug, Clone)]
pub struct Registry {
    path: PathBuf,
}

impl Registry {
    pub fn open_default() -> Result<Self> {
        let dirs = ProjectDirs::from("com", "Ethos", "Rterm")
            .ok_or_else(|| anyhow!("could not resolve the application data directory"))?;
        let data_dir = dirs.data_dir();
        std::fs::create_dir_all(data_dir)?;
        let registry = Self {
            path: data_dir.join("registry.sqlite3"),
        };
        registry.initialize()?;
        registry.prune_expired_runtimes()?;
        Ok(registry)
    }

    fn connect(&self) -> Result<Connection> {
        let connection = Connection::open(&self.path)
            .with_context(|| format!("could not open registry {}", self.path.display()))?;
        connection.busy_timeout(std::time::Duration::from_secs(5))?;
        connection.execute_batch("PRAGMA foreign_keys=ON;")?;
        Ok(connection)
    }

    fn initialize(&self) -> Result<()> {
        const SCHEMA_VERSION: i64 = 3;

        let mut connection = self.connect()?;
        connection.execute_batch("PRAGMA journal_mode=WAL;")?;
        let mut version: i64 = connection.query_row("PRAGMA user_version", [], |row| row.get(0))?;
        if version > SCHEMA_VERSION {
            bail!(
                "registry schema version {version} is newer than this application supports ({SCHEMA_VERSION})"
            );
        }

        if version == 0 {
            let transaction = connection.transaction()?;
            transaction.execute_batch(
                "CREATE TABLE IF NOT EXISTS runtime_profiles (
                     profile_id TEXT PRIMARY KEY NOT NULL,
                     name TEXT NOT NULL COLLATE NOCASE UNIQUE,
                     provider TEXT NOT NULL,
                     endpoint TEXT NOT NULL,
                     credential_ref TEXT NOT NULL,
                     created_at_unix_ms INTEGER NOT NULL
                 );
                 CREATE TABLE IF NOT EXISTS runtime_instances (
                     instance_id TEXT PRIMARY KEY NOT NULL,
                     runtime_profile_id TEXT NOT NULL REFERENCES runtime_profiles(profile_id) ON DELETE CASCADE,
                     agent_version TEXT NOT NULL,
                     protocol_version INTEGER NOT NULL,
                     hostname TEXT NOT NULL,
                     os TEXT NOT NULL,
                     architecture TEXT NOT NULL,
                     capabilities_json TEXT NOT NULL,
                     state TEXT NOT NULL,
                     first_seen_at_unix_ms INTEGER NOT NULL,
                     last_seen_at_unix_ms INTEGER NOT NULL,
                     lost_at_unix_ms INTEGER
                 );
                 CREATE TABLE IF NOT EXISTS terminals (
                     terminal_id TEXT PRIMARY KEY NOT NULL,
                     runtime_profile_id TEXT NOT NULL REFERENCES runtime_profiles(profile_id) ON DELETE CASCADE,
                     runtime_instance_id TEXT NOT NULL,
                     name TEXT NOT NULL COLLATE NOCASE UNIQUE,
                     status TEXT NOT NULL,
                     shell TEXT NOT NULL,
                     cwd TEXT NOT NULL,
                     last_output_seq INTEGER NOT NULL DEFAULT 0,
                     created_at_unix_ms INTEGER NOT NULL
                 );
                 CREATE INDEX IF NOT EXISTS idx_terminals_profile
                     ON terminals(runtime_profile_id);
                 CREATE INDEX IF NOT EXISTS idx_terminals_instance
                     ON terminals(runtime_instance_id);
                 CREATE INDEX IF NOT EXISTS idx_runtime_instances_profile
                     ON runtime_instances(runtime_profile_id);",
            )?;

            let inconsistent: bool = transaction.query_row(
                "SELECT EXISTS(
                     SELECT 1 FROM terminals
                     GROUP BY runtime_instance_id
                     HAVING COUNT(DISTINCT runtime_profile_id) > 1
                 )",
                [],
                |row| row.get(0),
            )?;
            if inconsistent {
                bail!("registry contains a RuntimeInstanceId assigned to multiple profiles");
            }

            transaction.execute(
                "INSERT OR IGNORE INTO runtime_instances(
                     instance_id,runtime_profile_id,agent_version,protocol_version,
                     hostname,os,architecture,capabilities_json,state,
                     first_seen_at_unix_ms,last_seen_at_unix_ms,lost_at_unix_ms
                 )
                 SELECT runtime_instance_id,runtime_profile_id,'unknown',0,
                        'unknown','unknown','unknown','[]','unknown',
                        MIN(created_at_unix_ms),MAX(created_at_unix_ms),NULL
                 FROM terminals
                 GROUP BY runtime_instance_id,runtime_profile_id",
                [],
            )?;
            transaction.pragma_update(None, "user_version", 1_i64)?;
            transaction.commit()?;
            version = 1;
        }

        if version == 1 {
            // Schema v2 separates connection transport and agent authentication
            // while retaining the original provider column as migration provenance.
            let transaction = connection.transaction()?;
            transaction.execute_batch(
                "ALTER TABLE runtime_profiles
                     ADD COLUMN transport TEXT NOT NULL DEFAULT 'websocket';
                 ALTER TABLE runtime_profiles
                     ADD COLUMN auth_mode TEXT NOT NULL DEFAULT 'bearer';
                 ALTER TABLE runtime_profiles
                     ADD COLUMN preset TEXT;
                 CREATE TABLE IF NOT EXISTS app_settings (
                     setting_key TEXT PRIMARY KEY NOT NULL,
                     setting_value TEXT NOT NULL
                 );",
            )?;
            transaction.execute(
                "UPDATE runtime_profiles
                 SET transport=CASE WHEN provider='ssh' THEN 'ssh' ELSE 'websocket' END,
                     auth_mode=CASE WHEN provider='colab-anonymous' THEN 'none' ELSE 'bearer' END,
                     preset=CASE WHEN provider IN ('colab','colab-anonymous') THEN 'colab' ELSE NULL END",
                [],
            )?;
            transaction.pragma_update(None, "user_version", 2_i64)?;
            transaction.commit()?;
            version = 2;
        }

        if version == 2 {
            // Schema v3 adds a renewable lease for temporary runtime profiles.
            // Legacy profiles intentionally remain persistent (NULL TTL/expiry).
            let transaction = connection.transaction()?;
            transaction.execute_batch(
                "ALTER TABLE runtime_profiles ADD COLUMN ttl_ms INTEGER;
                 ALTER TABLE runtime_profiles ADD COLUMN expires_at_unix_ms INTEGER;",
            )?;
            transaction.pragma_update(None, "user_version", 3_i64)?;
            transaction.commit()?;
            version = 3;
        }

        if version != SCHEMA_VERSION {
            bail!("registry migration did not reach schema version {SCHEMA_VERSION}");
        }

        Ok(())
    }

    pub fn add_runtime_profile(&self, input: RuntimeProfileInput<'_>) -> Result<RuntimeProfile> {
        let RuntimeProfileInput {
            name,
            transport,
            auth_mode,
            preset,
            endpoint,
            token,
            ttl_ms,
        } = input;
        validate_name(name, 80, "runtime")?;
        if !matches!(transport, "websocket" | "ssh") {
            bail!("transport must be websocket or ssh");
        }
        if !matches!(auth_mode, "bearer" | "none") {
            bail!("agent authentication must be bearer or none");
        }
        if transport == "ssh" && auth_mode != "bearer" {
            bail!("SSH transport currently requires Bearer agent authentication");
        }
        if auth_mode == "none" && token.is_some() {
            bail!("do not supply a token when agent authentication is disabled");
        }
        let endpoint = normalize_runtime_endpoint(transport, endpoint)?;
        validate_endpoint(transport, auth_mode, &endpoint)?;

        if auth_mode == "bearer" {
            let value = token.context("a Bearer agent token is required")?;
            validate_token(value)?;
        }

        if ttl_ms.is_some_and(|ttl| ttl == 0 || ttl > 30 * 24 * 60 * 60 * 1000) {
            bail!("runtime TTL must be between 1ms and 30 days");
        }
        let created_at = now_ms();
        let expires_at = ttl_ms.map(|ttl| created_at.saturating_add(ttl));
        let profile_id = Uuid::now_v7();
        let profile_key = profile_id.to_string();
        let credential_ref = if auth_mode == "bearer" {
            profile_key.clone()
        } else {
            format!("anonymous:{profile_id}")
        };
        let legacy_provider = match (transport, auth_mode, preset) {
            ("ssh", _, _) => "ssh",
            ("websocket", "none", Some("colab")) => "colab-anonymous",
            (_, "none", _) => "generic",
            (_, _, Some("colab")) => "colab",
            _ => "generic",
        };

        let keyring_entry = if auth_mode == "bearer" {
            let entry = Entry::new(KEYRING_SERVICE, &profile_key)
                .context("could not initialize OS credential store")?;
            entry
                .set_password(token.expect("Bearer token validated above"))
                .context("could not store runtime token in the OS credential manager")?;
            Some(entry)
        } else {
            None
        };

        let result = self.connect()?.execute(
            "INSERT INTO runtime_profiles(
                 profile_id,name,provider,endpoint,credential_ref,created_at_unix_ms,
                 transport,auth_mode,preset,ttl_ms,expires_at_unix_ms
             ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
            params![
                profile_key,
                name.trim(),
                legacy_provider,
                endpoint,
                credential_ref,
                created_at as i64,
                transport,
                auth_mode,
                preset,
                ttl_ms.map(|value| value as i64),
                expires_at.map(|value| value as i64),
            ],
        );

        if let Err(error) = result {
            if let Some(entry) = keyring_entry {
                let _ = entry.delete_credential();
            }
            if error.sqlite_error_code() == Some(rusqlite::ErrorCode::ConstraintViolation) {
                bail!("a runtime with that name already exists");
            }
            return Err(error.into());
        }

        Ok(RuntimeProfile {
            profile_id,
            name: name.trim().to_owned(),
            transport: transport.to_owned(),
            auth_mode: auth_mode.to_owned(),
            endpoint,
            credential_ref,
            ttl_ms,
            expires_at_unix_ms: expires_at,
        })
    }

    pub fn prune_expired_runtimes(&self) -> Result<usize> {
        let now = now_ms() as i64;
        let mut connection = self.connect()?;
        let transaction = connection.transaction()?;
        let expired = {
            let mut statement = transaction.prepare(
                "SELECT profile_id,auth_mode,credential_ref
                 FROM runtime_profiles
                 WHERE expires_at_unix_ms IS NOT NULL AND expires_at_unix_ms<=?1",
            )?;
            let rows = statement.query_map(params![now], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()?
        };
        if expired.is_empty() {
            transaction.commit()?;
            return Ok(0);
        }
        transaction.execute(
            "DELETE FROM app_settings
             WHERE setting_key='default_runtime_profile_id'
               AND setting_value IN (
                   SELECT profile_id FROM runtime_profiles
                   WHERE expires_at_unix_ms IS NOT NULL AND expires_at_unix_ms<=?1
               )",
            params![now],
        )?;
        transaction.execute(
            "DELETE FROM runtime_profiles
             WHERE expires_at_unix_ms IS NOT NULL AND expires_at_unix_ms<=?1",
            params![now],
        )?;
        transaction.commit()?;
        for (_, auth_mode, credential_ref) in &expired {
            if auth_mode == "bearer"
                && let Ok(entry) = Entry::new(KEYRING_SERVICE, credential_ref)
            {
                let _ = entry.delete_credential();
            }
        }
        Ok(expired.len())
    }

    pub fn list_runtimes(&self) -> Result<Vec<RuntimeProfile>> {
        self.prune_expired_runtimes()?;
        let connection = self.connect()?;
        let mut statement = connection.prepare(
            "SELECT profile_id,name,transport,auth_mode,endpoint,credential_ref,
                    ttl_ms,expires_at_unix_ms
             FROM runtime_profiles ORDER BY name COLLATE NOCASE",
        )?;
        let rows = statement.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, String>(5)?,
                row.get::<_, Option<i64>>(6)?,
                row.get::<_, Option<i64>>(7)?,
            ))
        })?;
        let mut result = Vec::new();
        for row in rows {
            let (id, name, transport, auth_mode, endpoint, credential_ref, ttl, expiry) = row?;
            result.push(RuntimeProfile {
                profile_id: Uuid::parse_str(&id)
                    .context("invalid runtime profile ID in database")?,
                name,
                transport,
                auth_mode,
                endpoint,
                credential_ref,
                ttl_ms: ttl.map(|value| value.max(0) as u64),
                expires_at_unix_ms: expiry.map(|value| value.max(0) as u64),
            });
        }
        Ok(result)
    }

    pub fn runtime_by_name(&self, name: &str) -> Result<RuntimeProfile> {
        self.list_runtimes()?
            .into_iter()
            .find(|runtime| runtime.name.eq_ignore_ascii_case(name))
            .ok_or_else(|| anyhow!("runtime profile not found: {name}"))
    }

    pub fn runtime_by_id(&self, id: Uuid) -> Result<RuntimeProfile> {
        self.list_runtimes()?
            .into_iter()
            .find(|runtime| runtime.profile_id == id)
            .ok_or_else(|| anyhow!("runtime profile not found: {id}"))
    }

    pub fn set_default_runtime(&self, name: &str) -> Result<()> {
        let runtime = self.runtime_by_name(name)?;
        self.connect()?.execute(
            "INSERT INTO app_settings(setting_key,setting_value)
             VALUES('default_runtime_profile_id',?1)
             ON CONFLICT(setting_key) DO UPDATE SET setting_value=excluded.setting_value",
            params![runtime.profile_id.to_string()],
        )?;
        Ok(())
    }

    pub fn clear_default_runtime(&self) -> Result<()> {
        self.connect()?.execute(
            "DELETE FROM app_settings WHERE setting_key='default_runtime_profile_id'",
            [],
        )?;
        Ok(())
    }

    pub fn default_runtime(&self) -> Result<Option<RuntimeProfile>> {
        let connection = self.connect()?;
        let id: Option<String> = connection
            .query_row(
                "SELECT setting_value FROM app_settings
                 WHERE setting_key='default_runtime_profile_id'",
                [],
                |row| row.get(0),
            )
            .optional()?;
        match id {
            Some(value) => {
                let id = Uuid::parse_str(&value).context("invalid default runtime profile ID")?;
                match self.runtime_by_id(id) {
                    Ok(profile) => Ok(Some(profile)),
                    Err(_) => {
                        self.clear_default_runtime()?;
                        Ok(None)
                    }
                }
            }
            None => Ok(None),
        }
    }

    pub fn resolve_runtime_name(&self, explicit: Option<&str>) -> Result<String> {
        if let Some(name) = explicit {
            return Ok(self.runtime_by_name(name)?.name);
        }
        if let Some(default) = self.default_runtime()? {
            return Ok(default.name);
        }
        let profiles = self.list_runtimes()?;
        match profiles.as_slice() {
            [only] => Ok(only.name.clone()),
            [] => bail!("no runtime profiles exist; add one with 'rterm runtime add'"),
            _ => bail!(
                "more than one runtime exists; pass --runtime NAME or set a default with 'rterm runtime default NAME'"
            ),
        }
    }

    pub fn save_runtime_instance(
        &self,
        profile: &RuntimeProfile,
        runtime: &RuntimeInfo,
    ) -> Result<()> {
        let profile_id = profile.profile_id.to_string();
        let instance_id = runtime.runtime_instance_id.to_string();
        let now = now_ms() as i64;
        let capabilities = serde_json::to_string(&runtime.capabilities)
            .context("could not serialize runtime capabilities")?;

        let mut connection = self.connect()?;
        let transaction = connection.transaction()?;

        let existing_profile: Option<String> = transaction
            .query_row(
                "SELECT runtime_profile_id FROM runtime_instances WHERE instance_id=?1",
                params![instance_id],
                |row| row.get(0),
            )
            .optional()?;
        if existing_profile
            .as_deref()
            .is_some_and(|id| id != profile_id)
        {
            bail!(
                "RuntimeInstanceId {instance_id} is already registered to a different runtime profile"
            );
        }

        // A newly observed instance for this profile supersedes all older boots.
        transaction.execute(
            "UPDATE runtime_instances
             SET state='lost', lost_at_unix_ms=COALESCE(lost_at_unix_ms,?3)
             WHERE runtime_profile_id=?1 AND instance_id<>?2 AND state<>'lost'",
            params![profile_id, instance_id, now],
        )?;
        transaction.execute(
            "UPDATE terminals SET status='lost'
             WHERE runtime_profile_id=?1 AND runtime_instance_id<>?2
               AND status NOT IN ('closed','exited','failed','lost')",
            params![profile_id, instance_id],
        )?;

        transaction.execute(
            "INSERT INTO runtime_instances(
                 instance_id,runtime_profile_id,agent_version,protocol_version,
                 hostname,os,architecture,capabilities_json,state,
                 first_seen_at_unix_ms,last_seen_at_unix_ms,lost_at_unix_ms
             ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,'ready',?9,?9,NULL)
             ON CONFLICT(instance_id) DO UPDATE SET
                 agent_version=excluded.agent_version,
                 protocol_version=excluded.protocol_version,
                 hostname=excluded.hostname,
                 os=excluded.os,
                 architecture=excluded.architecture,
                 capabilities_json=excluded.capabilities_json,
                 state='ready',
                 last_seen_at_unix_ms=excluded.last_seen_at_unix_ms,
                 lost_at_unix_ms=NULL",
            params![
                instance_id,
                profile_id,
                runtime.agent_version,
                runtime.protocol_version,
                runtime.hostname,
                runtime.os,
                runtime.architecture,
                capabilities,
                now,
            ],
        )?;
        transaction.execute(
            "UPDATE runtime_profiles
             SET expires_at_unix_ms=CASE WHEN ttl_ms IS NULL THEN NULL ELSE ?1+ttl_ms END
             WHERE profile_id=?2",
            params![now, profile_id],
        )?;
        transaction.commit()?;
        Ok(())
    }

    pub fn renew_runtime_lease(&self, profile_id: Uuid) -> Result<()> {
        self.connect()?.execute(
            "UPDATE runtime_profiles
             SET expires_at_unix_ms=CASE WHEN ttl_ms IS NULL THEN NULL ELSE ?1+ttl_ms END
             WHERE profile_id=?2",
            params![now_ms() as i64, profile_id.to_string()],
        )?;
        Ok(())
    }

    pub fn runtime_token(&self, runtime: &RuntimeProfile) -> Result<String> {
        if runtime.auth_mode != "bearer" {
            bail!("this runtime profile does not use Bearer agent authentication");
        }
        let entry = Entry::new(KEYRING_SERVICE, &runtime.credential_ref)
            .context("could not open OS credential store entry")?;
        entry
            .get_password()
            .context("runtime token is unavailable in the OS credential manager")
    }

    pub fn remove_runtime(&self, name: &str) -> Result<()> {
        let runtime = self.runtime_by_name(name)?;
        self.connect()?.execute(
            "DELETE FROM runtime_profiles WHERE profile_id=?1",
            params![runtime.profile_id.to_string()],
        )?;
        if runtime.auth_mode == "bearer" {
            let entry = Entry::new(KEYRING_SERVICE, &runtime.credential_ref)?;
            let _ = entry.delete_credential();
        }
        if self
            .default_runtime()?
            .is_some_and(|profile| profile.profile_id == runtime.profile_id)
        {
            self.clear_default_runtime()?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub fn ensure_terminal_name_available(&self, name: &str) -> Result<()> {
        let exists: bool = self.connect()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM terminals WHERE name=?1 COLLATE NOCASE)",
            params![name.trim()],
            |row| row.get(0),
        )?;
        if exists {
            bail!("terminal name already exists in this application: {name}");
        }
        Ok(())
    }

    #[cfg(test)]
    pub fn save_terminal(
        &self,
        runtime: &RuntimeProfile,
        terminal: &rterm_protocol::TerminalInfo,
    ) -> Result<()> {
        let terminal_id = terminal.terminal_id.to_string();
        let profile_id = runtime.profile_id.to_string();
        let instance_id = terminal.runtime_instance_id.to_string();
        let status = format!("{:?}", terminal.status).to_lowercase();

        let mut connection = self.connect()?;
        let transaction = connection.transaction()?;

        let registered_profile: Option<String> = transaction
            .query_row(
                "SELECT runtime_profile_id FROM runtime_instances WHERE instance_id=?1",
                params![instance_id],
                |row| row.get(0),
            )
            .optional()?;
        if registered_profile.as_deref() != Some(profile_id.as_str()) {
            bail!(
                "runtime instance {instance_id} is not registered to profile {}",
                runtime.name
            );
        }

        let existing_identity: Option<(String, String)> = transaction
            .query_row(
                "SELECT runtime_profile_id,runtime_instance_id
                 FROM terminals WHERE terminal_id=?1",
                params![terminal_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if let Some((existing_profile, existing_instance)) = existing_identity {
            if existing_profile != profile_id || existing_instance != instance_id {
                bail!(
                    "TerminalId {terminal_id} is immutable and already belongs to runtime instance {existing_instance}"
                );
            }
            transaction.execute(
                "UPDATE terminals SET name=?2,status=?3,shell=?4,cwd=?5,
                     last_output_seq=MAX(last_output_seq,?6)
                 WHERE terminal_id=?1",
                params![
                    terminal_id,
                    terminal.name,
                    status,
                    terminal.shell,
                    terminal.cwd,
                    terminal.last_output_seq as i64,
                ],
            )?;
        } else {
            transaction.execute(
                "INSERT INTO terminals(
                     terminal_id,runtime_profile_id,runtime_instance_id,name,status,
                     shell,cwd,last_output_seq,created_at_unix_ms
                 ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                params![
                    terminal_id,
                    profile_id,
                    instance_id,
                    terminal.name,
                    status,
                    terminal.shell,
                    terminal.cwd,
                    terminal.last_output_seq as i64,
                    terminal.created_at_unix_ms as i64,
                ],
            )?;
        }
        transaction.commit().map_err(|error| {
            if error.sqlite_error_code() == Some(rusqlite::ErrorCode::ConstraintViolation) {
                anyhow!(
                    "terminal name already exists in this application: {}",
                    terminal.name
                )
            } else {
                anyhow!(error)
            }
        })?;
        Ok(())
    }

    #[cfg(test)]
    pub fn find_terminal(&self, terminal_id: Uuid) -> Result<(RuntimeProfile, TerminalRecord)> {
        let connection = self.connect()?;
        let row = connection.query_row(
            "SELECT runtime_profile_id,runtime_instance_id,name,status,shell,cwd,last_output_seq
             FROM terminals WHERE terminal_id=?1",
            params![terminal_id.to_string()],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, i64>(6)?,
                ))
            },
        ).optional()?.ok_or_else(|| anyhow!("terminal not found in local registry: {terminal_id}"))?;

        let runtime_id =
            Uuid::parse_str(&row.0).context("invalid runtime profile ID in registry")?;
        let record = TerminalRecord {
            terminal_id,
            runtime_profile_id: runtime_id,
            runtime_instance_id: Uuid::parse_str(&row.1)
                .context("invalid runtime instance ID in registry")?,
            name: row.2,
            status: row.3,
            shell: row.4,
            cwd: row.5,
            last_output_seq: row.6.max(0) as u64,
        };
        Ok((self.runtime_by_id(runtime_id)?, record))
    }

    #[cfg(test)]
    pub fn list_terminal_records(
        &self,
        runtime_filter: Option<Uuid>,
    ) -> Result<Vec<TerminalRecord>> {
        let connection = self.connect()?;
        let mut result = Vec::new();
        if let Some(runtime_id) = runtime_filter {
            let mut statement = connection.prepare(
                "SELECT terminal_id,runtime_profile_id,runtime_instance_id,name,status,shell,cwd,last_output_seq
                 FROM terminals WHERE runtime_profile_id=?1 ORDER BY name COLLATE NOCASE",
            )?;
            let rows = statement.query_map(params![runtime_id.to_string()], terminal_row)?;
            for row in rows {
                result.push(row?);
            }
        } else {
            let mut statement = connection.prepare(
                "SELECT terminal_id,runtime_profile_id,runtime_instance_id,name,status,shell,cwd,last_output_seq
                 FROM terminals ORDER BY name COLLATE NOCASE",
            )?;
            let rows = statement.query_map([], terminal_row)?;
            for row in rows {
                result.push(row?);
            }
        }
        Ok(result)
    }
}

#[cfg(test)]
fn parse_uuid_column(row: &rusqlite::Row<'_>, column: usize) -> rusqlite::Result<Uuid> {
    let value: String = row.get(column)?;
    Uuid::parse_str(&value).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(
            column,
            rusqlite::types::Type::Text,
            Box::new(error),
        )
    })
}

#[cfg(test)]
fn terminal_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<TerminalRecord> {
    Ok(TerminalRecord {
        terminal_id: parse_uuid_column(row, 0)?,
        runtime_profile_id: parse_uuid_column(row, 1)?,
        runtime_instance_id: parse_uuid_column(row, 2)?,
        name: row.get(3)?,
        status: row.get(4)?,
        shell: row.get(5)?,
        cwd: row.get(6)?,
        last_output_seq: row.get::<_, i64>(7)?.max(0) as u64,
    })
}

fn validate_name(name: &str, maximum: usize, kind: &str) -> Result<()> {
    let value = name.trim();
    if value.is_empty() || value.len() > maximum || value.chars().any(char::is_control) {
        bail!("{kind} name must be 1-{maximum} printable characters");
    }
    Ok(())
}

fn validate_token(token: &str) -> Result<()> {
    if token.len() < 32 || token.len() > 4096 {
        bail!("agent token must be 32-4096 characters");
    }
    Ok(())
}

fn normalize_runtime_endpoint(transport: &str, endpoint: &str) -> Result<String> {
    if transport == "ssh" {
        crate::ssh::SshEndpoint::parse(endpoint)?;
        return Ok(endpoint.to_owned());
    }
    if transport != "websocket" {
        bail!("unsupported transport: {transport}");
    }

    let mut url = url::Url::parse(endpoint).context("invalid WebSocket runtime endpoint")?;
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        bail!("runtime endpoint URLs must not contain userinfo, query parameters or fragments");
    }

    match url.scheme() {
        "https" => {
            if !matches!(url.path(), "" | "/") {
                bail!("HTTPS runtime input must be an origin without a path");
            }
            url.set_scheme("wss")
                .map_err(|()| anyhow!("could not normalize HTTPS endpoint to WSS"))?;
        }
        "wss" => {
            if !matches!(url.path(), "" | "/" | "/ws") {
                bail!("WebSocket agent endpoint path must be /ws");
            }
        }
        "ws" => {
            let host = url.host_str().unwrap_or_default();
            let loopback = match host {
                "localhost" => true,
                _ => host
                    .trim_start_matches('[')
                    .trim_end_matches(']')
                    .parse::<std::net::IpAddr>()
                    .map(|ip| ip.is_loopback())
                    .unwrap_or(false),
            };
            if !loopback {
                bail!("plain ws:// is allowed only for loopback; use https:// or wss:// remotely");
            }
            if !matches!(url.path(), "" | "/" | "/ws") {
                bail!("WebSocket agent endpoint path must be /ws");
            }
        }
        _ => bail!("WebSocket transport requires https://, wss://, or loopback ws://"),
    }
    url.set_path("/ws");
    Ok(url.to_string())
}

fn validate_endpoint(transport: &str, auth_mode: &str, endpoint: &str) -> Result<()> {
    if !matches!(auth_mode, "bearer" | "none") {
        bail!("unsupported agent authentication mode: {auth_mode}");
    }
    match transport {
        "ssh" => {
            if auth_mode != "bearer" {
                bail!("SSH transport requires Bearer agent authentication");
            }
            crate::ssh::SshEndpoint::parse(endpoint).map(|_| ())
        }
        "websocket" => {
            let normalized = normalize_runtime_endpoint("websocket", endpoint)?;
            if normalized == endpoint {
                Ok(())
            } else {
                bail!("WebSocket endpoint must be normalized to /ws")
            }
        }
        _ => bail!("unsupported runtime transport: {transport}"),
    }
}

fn now_ms() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use rterm_protocol::TerminalStatus;

    #[derive(Debug, PartialEq)]
    struct RuntimeInstanceSnapshot {
        instance_id: String,
        runtime_profile_id: String,
        agent_version: String,
        protocol_version: i64,
        hostname: String,
        os: String,
        architecture: String,
        capabilities_json: String,
        state: String,
        first_seen_at_unix_ms: i64,
        last_seen_at_unix_ms: i64,
        lost_at_unix_ms: Option<i64>,
    }

    fn temporary_registry() -> (Registry, PathBuf) {
        let path = std::env::temp_dir().join(format!("rterm-registry-{}.sqlite3", Uuid::now_v7()));
        let registry = Registry { path: path.clone() };
        registry.initialize().expect("initialize test registry");
        (registry, path)
    }

    fn insert_profile(registry: &Registry, name: &str) -> RuntimeProfile {
        let profile_id = Uuid::now_v7();
        let profile = RuntimeProfile {
            profile_id,
            name: name.to_owned(),
            transport: "websocket".to_owned(),
            auth_mode: "bearer".to_owned(),
            endpoint: "ws://127.0.0.1:17447/ws".to_owned(),
            credential_ref: profile_id.to_string(),
            ttl_ms: None,
            expires_at_unix_ms: None,
        };
        registry
            .connect()
            .expect("open registry")
            .execute(
                "INSERT INTO runtime_profiles(
                     profile_id,name,provider,endpoint,credential_ref,created_at_unix_ms
                 ) VALUES(?1,?2,?3,?4,?5,?6)",
                params![
                    profile_id.to_string(),
                    name,
                    "generic",
                    profile.endpoint,
                    profile_id.to_string(),
                    now_ms() as i64,
                ],
            )
            .expect("insert test profile");
        profile
    }

    fn runtime_info(runtime_instance_id: Uuid, hostname: &str) -> RuntimeInfo {
        RuntimeInfo {
            runtime_instance_id,
            agent_version: "test-agent".to_owned(),
            protocol_version: rterm_protocol::PROTOCOL_VERSION,
            hostname: hostname.to_owned(),
            os: "test-os".to_owned(),
            architecture: "x86_64".to_owned(),
            capabilities: vec!["pty".to_owned()],
        }
    }

    fn terminal_info(
        terminal_id: Uuid,
        runtime_instance_id: Uuid,
        name: &str,
    ) -> rterm_protocol::TerminalInfo {
        rterm_protocol::TerminalInfo {
            terminal_id,
            runtime_instance_id,
            name: name.to_owned(),
            shell: "/bin/sh".to_owned(),
            cwd: "/tmp".to_owned(),
            status: TerminalStatus::Running,
            created_at_unix_ms: now_ms(),
            last_output_seq: 0,
        }
    }

    #[test]
    fn rejects_unsafe_or_credential_bearing_endpoints() {
        assert!(validate_endpoint("websocket", "bearer", "ws://example.com:7447/ws").is_err());
        assert!(validate_endpoint("websocket", "bearer", "ws://127.0.0.1:7447/ws").is_ok());
        assert!(validate_endpoint("websocket", "bearer", "wss://example.com/ws").is_ok());
        assert!(
            validate_endpoint("websocket", "bearer", "wss://user:secret@example.com/ws").is_err()
        );
        assert!(
            validate_endpoint("websocket", "bearer", "wss://example.com/ws?token=secret").is_err()
        );
        assert!(validate_endpoint("websocket", "bearer", "wss://example.com/ws#secret").is_err());
        assert!(validate_endpoint("ssh", "bearer", "ssh://build@linux.example:2222/7447").is_ok());
        assert!(validate_endpoint("ssh", "none", "ssh://build@linux.example/7447").is_err());
        assert!(validate_endpoint("ssh", "bearer", "ws://127.0.0.1:7447/ws").is_err());
        assert!(validate_endpoint("websocket", "bearer", "ssh://linux.example/7447").is_err());
        assert!(validate_endpoint("unknown", "bearer", "wss://example.com/ws").is_err());
    }

    #[test]
    fn anonymous_colab_profile_normalizes_quick_tunnel_without_keyring_credentials() {
        let (registry, path) = temporary_registry();
        let profile = registry
            .add_runtime_profile(RuntimeProfileInput {
                name: "public-colab",
                transport: "websocket",
                auth_mode: "none",
                preset: Some("colab"),
                endpoint: "https://example.trycloudflare.com/",
                token: None,
                ttl_ms: Some(12 * 60 * 60 * 1000),
            })
            .expect("register anonymous Colab endpoint");
        assert_eq!(profile.transport, "websocket");
        assert_eq!(profile.auth_mode, "none");
        assert_eq!(profile.ttl_ms, Some(12 * 60 * 60 * 1000));
        assert!(profile.expires_at_unix_ms.is_some());
        assert_eq!(profile.endpoint, "wss://example.trycloudflare.com/ws");
        assert!(registry.runtime_token(&profile).is_err());

        let credential_ref: String = registry
            .connect()
            .expect("open registry")
            .query_row(
                "SELECT credential_ref FROM runtime_profiles WHERE profile_id=?1",
                params![profile.profile_id.to_string()],
                |row| row.get(0),
            )
            .expect("read non-secret credential marker");
        assert_eq!(credential_ref, format!("anonymous:{}", profile.profile_id));
        assert_eq!(registry.list_runtimes().unwrap().len(), 1);
        registry
            .remove_runtime("public-colab")
            .expect("remove anonymous profile");
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn expired_profiles_are_pruned_with_cascades_and_persistent_profiles_survive() {
        let (registry, path) = temporary_registry();
        let ephemeral = registry
            .add_runtime_profile(RuntimeProfileInput {
                name: "ephemeral",
                transport: "websocket",
                auth_mode: "none",
                preset: None,
                endpoint: "https://temporary.example",
                token: None,
                ttl_ms: Some(60_000),
            })
            .unwrap();
        let persistent = registry
            .add_runtime_profile(RuntimeProfileInput {
                name: "persistent",
                transport: "websocket",
                auth_mode: "none",
                preset: None,
                endpoint: "https://stable.example",
                token: None,
                ttl_ms: None,
            })
            .unwrap();
        registry.set_default_runtime("ephemeral").unwrap();

        let instance = runtime_info(Uuid::now_v7(), "ephemeral-host");
        registry
            .save_runtime_instance(&ephemeral, &instance)
            .unwrap();
        let terminal = terminal_info(
            Uuid::now_v7(),
            instance.runtime_instance_id,
            "temporary-shell",
        );
        registry.save_terminal(&ephemeral, &terminal).unwrap();

        registry
            .connect()
            .unwrap()
            .execute(
                "UPDATE runtime_profiles SET expires_at_unix_ms=0 WHERE profile_id=?1",
                params![ephemeral.profile_id.to_string()],
            )
            .unwrap();

        // A successful handshake renews the lease before pruning.
        registry
            .save_runtime_instance(&ephemeral, &instance)
            .unwrap();
        let renewed: i64 = registry
            .connect()
            .unwrap()
            .query_row(
                "SELECT expires_at_unix_ms FROM runtime_profiles WHERE profile_id=?1",
                params![ephemeral.profile_id.to_string()],
                |row| row.get(0),
            )
            .unwrap();
        assert!(renewed > now_ms() as i64);

        registry
            .connect()
            .unwrap()
            .execute(
                "UPDATE runtime_profiles SET expires_at_unix_ms=0 WHERE profile_id=?1",
                params![ephemeral.profile_id.to_string()],
            )
            .unwrap();
        registry.renew_runtime_lease(ephemeral.profile_id).unwrap();
        let heartbeat_expiry: i64 = registry
            .connect()
            .unwrap()
            .query_row(
                "SELECT expires_at_unix_ms FROM runtime_profiles WHERE profile_id=?1",
                params![ephemeral.profile_id.to_string()],
                |row| row.get(0),
            )
            .unwrap();
        assert!(heartbeat_expiry > now_ms() as i64);

        registry
            .connect()
            .unwrap()
            .execute(
                "UPDATE runtime_profiles SET expires_at_unix_ms=0 WHERE profile_id=?1",
                params![ephemeral.profile_id.to_string()],
            )
            .unwrap();
        assert_eq!(registry.prune_expired_runtimes().unwrap(), 1);
        assert!(registry.runtime_by_name("ephemeral").is_err());
        assert_eq!(
            registry.runtime_by_name("persistent").unwrap().profile_id,
            persistent.profile_id
        );
        assert!(registry.list_terminal_records(None).unwrap().is_empty());
        assert!(registry.default_runtime().unwrap().is_none());

        drop(registry);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn anonymous_colab_endpoint_rejects_unsafe_urls_and_paths() {
        assert_eq!(
            normalize_runtime_endpoint("websocket", "https://example.trycloudflare.com").unwrap(),
            "wss://example.trycloudflare.com/ws"
        );
        assert_eq!(
            normalize_runtime_endpoint("websocket", "wss://example.trycloudflare.com/ws").unwrap(),
            "wss://example.trycloudflare.com/ws"
        );
        for endpoint in [
            "http://example.trycloudflare.com",
            "ws://example.trycloudflare.com/ws",
            "https://user:pass@example.trycloudflare.com",
            "https://example.trycloudflare.com/?token=secret",
            "https://example.trycloudflare.com/#fragment",
            "https://example.trycloudflare.com/private/path",
            "wss://example.trycloudflare.com/other",
        ] {
            assert!(
                normalize_runtime_endpoint("websocket", endpoint).is_err(),
                "accepted {endpoint}"
            );
        }
    }

    #[test]
    fn runtime_lifetime_format_is_human_readable() {
        assert_eq!(format_duration_ms(43_200_000), "12h");
        assert_eq!(format_duration_ms(90_000), "1m 30s");
        assert_eq!(format_duration_ms(172_800_000), "2d");
    }

    #[test]
    fn validates_runtime_names() {
        assert!(validate_name("colab-gpu", 80, "runtime").is_ok());
        assert!(validate_name("", 80, "runtime").is_err());
        assert!(validate_name("bad\nname", 80, "runtime").is_err());
    }

    #[test]
    fn schema_migration_is_versioned_repeatable_and_backfills_instances() {
        let path = std::env::temp_dir().join(format!("rterm-v0-{}.sqlite3", Uuid::now_v7()));
        let profile_id = Uuid::now_v7();
        let instance_id = Uuid::now_v7();
        let terminal_id = Uuid::now_v7();
        {
            let connection = Connection::open(&path).expect("open legacy registry");
            connection
                .execute_batch(
                    "CREATE TABLE runtime_profiles (
                         profile_id TEXT PRIMARY KEY NOT NULL,
                         name TEXT NOT NULL COLLATE NOCASE UNIQUE,
                         provider TEXT NOT NULL,
                         endpoint TEXT NOT NULL,
                         credential_ref TEXT NOT NULL,
                         created_at_unix_ms INTEGER NOT NULL
                     );
                     CREATE TABLE terminals (
                         terminal_id TEXT PRIMARY KEY NOT NULL,
                         runtime_profile_id TEXT NOT NULL REFERENCES runtime_profiles(profile_id) ON DELETE CASCADE,
                         runtime_instance_id TEXT NOT NULL,
                         name TEXT NOT NULL COLLATE NOCASE UNIQUE,
                         status TEXT NOT NULL,
                         shell TEXT NOT NULL,
                         cwd TEXT NOT NULL,
                         last_output_seq INTEGER NOT NULL DEFAULT 0,
                         created_at_unix_ms INTEGER NOT NULL
                     );",
                )
                .expect("create version-zero schema");
            connection
                .execute(
                    "INSERT INTO runtime_profiles VALUES(?1,'legacy','generic','ws://127.0.0.1:17447/ws',?2,1)",
                    params![profile_id.to_string(), profile_id.to_string()],
                )
                .expect("insert legacy profile");
            connection
                .execute(
                    "INSERT INTO terminals VALUES(?1,?2,?3,'legacy-shell','running','/bin/sh','/tmp',7,2)",
                    params![
                        terminal_id.to_string(),
                        profile_id.to_string(),
                        instance_id.to_string(),
                    ],
                )
                .expect("insert legacy terminal");
        }

        let registry = Registry { path: path.clone() };
        registry.initialize().expect("apply v1 migration");
        registry.initialize().expect("v1 migration is idempotent");
        let connection = registry.connect().expect("open migrated registry");
        let version: i64 = connection
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .expect("read schema version");
        let instances: i64 = connection
            .query_row("SELECT COUNT(*) FROM runtime_instances", [], |row| {
                row.get(0)
            })
            .expect("count migrated runtime instances");
        assert_eq!(version, 3);
        assert_eq!(instances, 1);
        let migrated: (String, String, Option<String>, String) = connection
            .query_row(
                "SELECT transport,auth_mode,preset,credential_ref FROM runtime_profiles WHERE profile_id=?1",
                params![profile_id.to_string()],
                |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?)),
            )
            .expect("read migrated connection model");
        assert_eq!(
            migrated,
            (
                "websocket".to_owned(),
                "bearer".to_owned(),
                None,
                profile_id.to_string()
            )
        );
        drop(connection);
        drop(registry);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("sqlite3-wal"));
        let _ = std::fs::remove_file(path.with_extension("sqlite3-shm"));
    }

    #[test]
    fn schema_v2_profiles_migrate_as_persistent_without_rewriting_metadata() {
        let path = std::env::temp_dir().join(format!("rterm-schema-v2-{}.sqlite3", Uuid::now_v7()));
        {
            let connection = Connection::open(&path).expect("create schema v2 fixture");
            connection
                .execute_batch(
                    "CREATE TABLE runtime_profiles (
                     profile_id TEXT PRIMARY KEY NOT NULL,
                     name TEXT NOT NULL COLLATE NOCASE UNIQUE,
                     provider TEXT NOT NULL,
                     endpoint TEXT NOT NULL,
                     credential_ref TEXT NOT NULL,
                     created_at_unix_ms INTEGER NOT NULL,
                     transport TEXT NOT NULL,
                     auth_mode TEXT NOT NULL,
                     preset TEXT
                 );
                 CREATE TABLE app_settings (
                     setting_key TEXT PRIMARY KEY NOT NULL,
                     setting_value TEXT NOT NULL
                 );
                 PRAGMA user_version=2;",
                )
                .expect("create schema v2 tables");
            connection
                .execute(
                    "INSERT INTO runtime_profiles(
                    profile_id,name,provider,endpoint,credential_ref,created_at_unix_ms,
                    transport,auth_mode,preset
                 ) VALUES(?1,'legacy','generic','wss://legacy.example/ws','credential-ref',1,
                          'websocket','bearer',NULL)",
                    params![Uuid::now_v7().to_string()],
                )
                .expect("insert schema v2 generic profile");
            connection.execute(
                "INSERT INTO runtime_profiles(
                    profile_id,name,provider,endpoint,credential_ref,created_at_unix_ms,
                    transport,auth_mode,preset
                 ) VALUES(?1,'legacy-notebook','colab-anonymous','wss://temp.example/ws','anonymous-ref',1,
                          'websocket','none','colab')",
                params![Uuid::now_v7().to_string()],
            ).expect("insert schema v2 temporary profile");
        }
        let registry = Registry { path: path.clone() };
        registry.initialize().expect("migrate schema v2 to v3");
        let connection = registry.connect().expect("open migrated v3 registry");
        let version: i64 = connection
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        let (ttl, expiry, name, endpoint, credential): (
            Option<i64>,
            Option<i64>,
            String,
            String,
            String,
        ) = connection
            .query_row(
                "SELECT ttl_ms,expires_at_unix_ms,name,endpoint,credential_ref
             FROM runtime_profiles WHERE name='legacy'",
                [],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )
            .unwrap();
        let (temp_ttl, temp_expiry): (Option<i64>, Option<i64>) = connection
            .query_row(
                "SELECT ttl_ms,expires_at_unix_ms FROM runtime_profiles WHERE name='legacy-notebook'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(version, 3);
        assert_eq!((ttl, expiry), (None, None));
        assert_eq!(name, "legacy");
        assert_eq!(endpoint, "wss://legacy.example/ws");
        assert_eq!(credential, "credential-ref");
        assert_eq!(temp_ttl, None);
        assert_eq!(temp_expiry, None);
        drop(connection);
        drop(registry);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn existing_v3_profiles_remain_persistent() {
        let path = std::env::temp_dir().join(format!("rterm-schema-v3-{}.sqlite3", Uuid::now_v7()));
        let profile_id = Uuid::now_v7().to_string();
        {
            let connection = Connection::open(&path).expect("create schema v3 fixture");
            connection
                .execute_batch(
                    "CREATE TABLE runtime_profiles (
                     profile_id TEXT PRIMARY KEY NOT NULL,
                     name TEXT NOT NULL COLLATE NOCASE UNIQUE,
                     provider TEXT NOT NULL,
                     endpoint TEXT NOT NULL,
                     credential_ref TEXT NOT NULL,
                     created_at_unix_ms INTEGER NOT NULL,
                     transport TEXT NOT NULL,
                     auth_mode TEXT NOT NULL,
                     preset TEXT,
                     ttl_ms INTEGER,
                     expires_at_unix_ms INTEGER
                 );
                 CREATE TABLE app_settings (
                     setting_key TEXT PRIMARY KEY NOT NULL,
                     setting_value TEXT NOT NULL
                 );
                 PRAGMA user_version=3;",
                )
                .expect("create schema v3 tables");
            connection
                .execute(
                    "INSERT INTO runtime_profiles(
                     profile_id,name,provider,endpoint,credential_ref,created_at_unix_ms,
                     transport,auth_mode,preset,ttl_ms,expires_at_unix_ms
                 ) VALUES(?1,'legacy-notebook','colab-anonymous','wss://legacy.example/ws',
                          'anonymous-ref',1,'websocket','none','colab',NULL,NULL)",
                    params![profile_id],
                )
                .expect("insert legacy notebook profile");
        }
        let registry = Registry { path: path.clone() };
        registry
            .initialize()
            .expect("initialize existing schema v3");
        let (ttl, expiry): (Option<i64>, Option<i64>) = registry
            .connect()
            .unwrap()
            .query_row(
                "SELECT ttl_ms,expires_at_unix_ms FROM runtime_profiles WHERE name='legacy-notebook'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(ttl, None);
        assert_eq!(expiry, None);
        registry.initialize().expect("repeat initialization");
        let (ttl, expiry): (Option<i64>, Option<i64>) = registry
            .connect()
            .unwrap()
            .query_row(
                "SELECT ttl_ms,expires_at_unix_ms FROM runtime_profiles WHERE name='legacy-notebook'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(ttl, None);
        assert_eq!(expiry, None);
        drop(registry);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn schema_v1_profiles_migrate_without_changing_ids_endpoints_credentials_or_terminals() {
        let path =
            std::env::temp_dir().join(format!("rterm-v1-profiles-{}.sqlite3", Uuid::now_v7()));
        let profiles = [
            (
                "generic",
                "generic",
                "wss://generic.example/ws",
                "generic-credential",
            ),
            (
                "ssh",
                "ssh",
                "ssh://builder@ssh.example:2222/7447",
                "ssh-credential",
            ),
            (
                "anon",
                "colab-anonymous",
                "wss://colab.example/ws",
                "anonymous:anon",
            ),
            (
                "legacy-colab",
                "colab",
                "wss://legacy.example/ws",
                "legacy-colab-credential",
            ),
        ];
        let mut ids = Vec::new();
        let instance_id = Uuid::now_v7();
        let terminal_id = Uuid::now_v7();

        {
            let connection = Connection::open(&path).expect("open schema v1 fixture");
            connection.execute_batch(
                "CREATE TABLE runtime_profiles (
                     profile_id TEXT PRIMARY KEY NOT NULL,
                     name TEXT NOT NULL COLLATE NOCASE UNIQUE,
                     provider TEXT NOT NULL,
                     endpoint TEXT NOT NULL,
                     credential_ref TEXT NOT NULL,
                     created_at_unix_ms INTEGER NOT NULL
                 );
                 CREATE TABLE runtime_instances (
                     instance_id TEXT PRIMARY KEY NOT NULL,
                     runtime_profile_id TEXT NOT NULL REFERENCES runtime_profiles(profile_id) ON DELETE CASCADE,
                     agent_version TEXT NOT NULL,
                     protocol_version INTEGER NOT NULL,
                     hostname TEXT NOT NULL,
                     os TEXT NOT NULL,
                     architecture TEXT NOT NULL,
                     capabilities_json TEXT NOT NULL,
                     state TEXT NOT NULL,
                     first_seen_at_unix_ms INTEGER NOT NULL,
                     last_seen_at_unix_ms INTEGER NOT NULL,
                     lost_at_unix_ms INTEGER
                 );
                 CREATE TABLE terminals (
                     terminal_id TEXT PRIMARY KEY NOT NULL,
                     runtime_profile_id TEXT NOT NULL REFERENCES runtime_profiles(profile_id) ON DELETE CASCADE,
                     runtime_instance_id TEXT NOT NULL,
                     name TEXT NOT NULL COLLATE NOCASE UNIQUE,
                     status TEXT NOT NULL,
                     shell TEXT NOT NULL,
                     cwd TEXT NOT NULL,
                     last_output_seq INTEGER NOT NULL DEFAULT 0,
                     created_at_unix_ms INTEGER NOT NULL
                 );
                 CREATE INDEX idx_terminals_profile ON terminals(runtime_profile_id);
                 CREATE INDEX idx_terminals_instance ON terminals(runtime_instance_id);
                 CREATE INDEX idx_runtime_instances_profile ON runtime_instances(runtime_profile_id);
                 PRAGMA user_version=1;"
            ).expect("create schema v1 tables");

            for (name, provider, endpoint, credential_ref) in profiles {
                let id = Uuid::now_v7();
                ids.push(id);
                connection.execute(
                    "INSERT INTO runtime_profiles(profile_id,name,provider,endpoint,credential_ref,created_at_unix_ms)
                     VALUES(?1,?2,?3,?4,?5,10)",
                    params![id.to_string(), name, provider, endpoint, credential_ref],
                ).expect("insert legacy profile");
            }

            connection.execute(
                "INSERT INTO runtime_instances(
                     instance_id,runtime_profile_id,agent_version,protocol_version,hostname,os,architecture,
                     capabilities_json,state,first_seen_at_unix_ms,last_seen_at_unix_ms,lost_at_unix_ms
                 ) VALUES(?1,?2,'old-agent',1,'host','linux','x86_64','[\"pty\"]','ready',10,20,NULL)",
                params![instance_id.to_string(), ids[0].to_string()],
            ).expect("insert prior runtime instance");
            connection.execute(
                "INSERT INTO terminals(
                     terminal_id,runtime_profile_id,runtime_instance_id,name,status,shell,cwd,last_output_seq,created_at_unix_ms
                 ) VALUES(?1,?2,?3,'preserved-shell','detached','/bin/bash','/workspace',77,12)",
                params![terminal_id.to_string(), ids[0].to_string(), instance_id.to_string()],
            ).expect("insert prior terminal");
        }

        let registry = Registry { path: path.clone() };
        registry.initialize().expect("migrate v1 profiles");
        registry
            .initialize()
            .expect("second migration pass is idempotent");

        let connection = registry.connect().expect("open migrated schema");
        let version: i64 = connection
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, 3);

        let expected = [
            (
                "websocket",
                "bearer",
                None,
                "wss://generic.example/ws",
                "generic-credential",
                10_i64,
            ),
            (
                "ssh",
                "bearer",
                None,
                "ssh://builder@ssh.example:2222/7447",
                "ssh-credential",
                10_i64,
            ),
            (
                "websocket",
                "none",
                Some("colab"),
                "wss://colab.example/ws",
                "anonymous:anon",
                10_i64,
            ),
            (
                "websocket",
                "bearer",
                Some("colab"),
                "wss://legacy.example/ws",
                "legacy-colab-credential",
                10_i64,
            ),
        ];
        for (index, id) in ids.iter().enumerate() {
            let actual: (String, String, Option<String>, String, String, String, i64) = connection
                .query_row(
                    "SELECT transport,auth_mode,preset,endpoint,credential_ref,provider,created_at_unix_ms
                 FROM runtime_profiles WHERE profile_id=?1",
                    params![id.to_string()],
                    |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                            row.get(5)?,
                            row.get(6)?,
                        ))
                    },
                )
                .expect("read migrated profile");
            assert_eq!(
                actual,
                (
                    expected[index].0.to_owned(),
                    expected[index].1.to_owned(),
                    expected[index].2.map(str::to_owned),
                    expected[index].3.to_owned(),
                    expected[index].4.to_owned(),
                    profiles[index].1.to_owned(),
                    expected[index].5,
                )
            );
        }

        let preserved_terminal: (
            String,
            String,
            String,
            String,
            String,
            String,
            String,
            i64,
            i64,
        ) = connection
            .query_row(
                "SELECT terminal_id,runtime_profile_id,runtime_instance_id,name,status,
                        shell,cwd,last_output_seq,created_at_unix_ms
                 FROM terminals WHERE name='preserved-shell'",
                [],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                        row.get(7)?,
                        row.get(8)?,
                    ))
                },
            )
            .expect("read existing terminal");
        assert_eq!(
            preserved_terminal,
            (
                terminal_id.to_string(),
                ids[0].to_string(),
                instance_id.to_string(),
                "preserved-shell".to_owned(),
                "detached".to_owned(),
                "/bin/bash".to_owned(),
                "/workspace".to_owned(),
                77,
                12,
            )
        );
        let preserved_instance: RuntimeInstanceSnapshot = connection
            .query_row(
                "SELECT instance_id,runtime_profile_id,agent_version,protocol_version,
                        hostname,os,architecture,capabilities_json,state,
                        first_seen_at_unix_ms,last_seen_at_unix_ms,lost_at_unix_ms
                 FROM runtime_instances WHERE instance_id=?1",
                params![instance_id.to_string()],
                |row| {
                    Ok(RuntimeInstanceSnapshot {
                        instance_id: row.get(0)?,
                        runtime_profile_id: row.get(1)?,
                        agent_version: row.get(2)?,
                        protocol_version: row.get(3)?,
                        hostname: row.get(4)?,
                        os: row.get(5)?,
                        architecture: row.get(6)?,
                        capabilities_json: row.get(7)?,
                        state: row.get(8)?,
                        first_seen_at_unix_ms: row.get(9)?,
                        last_seen_at_unix_ms: row.get(10)?,
                        lost_at_unix_ms: row.get(11)?,
                    })
                },
            )
            .expect("read existing runtime instance");
        assert_eq!(
            preserved_instance,
            RuntimeInstanceSnapshot {
                instance_id: instance_id.to_string(),
                runtime_profile_id: ids[0].to_string(),
                agent_version: "old-agent".to_owned(),
                protocol_version: 1,
                hostname: "host".to_owned(),
                os: "linux".to_owned(),
                architecture: "x86_64".to_owned(),
                capabilities_json: "[\"pty\"]".to_owned(),
                state: "ready".to_owned(),
                first_seen_at_unix_ms: 10,
                last_seen_at_unix_ms: 20,
                lost_at_unix_ms: None,
            }
        );
        drop(connection);
        drop(registry);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("sqlite3-wal"));
        let _ = std::fs::remove_file(path.with_extension("sqlite3-shm"));
    }

    #[test]
    fn default_runtime_setting_persists_and_is_removed_with_profile() {
        let (registry, path) = temporary_registry();
        let profile = registry
            .add_runtime_profile(RuntimeProfileInput {
                name: "default-test",
                transport: "websocket",
                auth_mode: "none",
                preset: None,
                endpoint: "https://example.trycloudflare.com",
                token: None,
                ttl_ms: Some(12 * 60 * 60 * 1000),
            })
            .unwrap();
        assert!(registry.default_runtime().unwrap().is_none());
        registry.set_default_runtime("default-test").unwrap();
        assert_eq!(
            registry.default_runtime().unwrap().unwrap().profile_id,
            profile.profile_id
        );
        registry.remove_runtime("default-test").unwrap();
        assert!(registry.default_runtime().unwrap().is_none());
        drop(registry);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("sqlite3-wal"));
        let _ = std::fs::remove_file(path.with_extension("sqlite3-shm"));
    }

    #[test]
    fn runtime_resolution_prefers_explicit_then_default_then_single_profile() {
        let (registry, path) = temporary_registry();
        assert!(registry.resolve_runtime_name(None).is_err());

        let first = insert_profile(&registry, "first-runtime");
        assert_eq!(registry.resolve_runtime_name(None).unwrap(), first.name);

        let second = insert_profile(&registry, "second-runtime");
        assert!(registry.resolve_runtime_name(None).is_err());
        assert_eq!(
            registry
                .resolve_runtime_name(Some("first-runtime"))
                .unwrap(),
            first.name
        );

        registry.set_default_runtime("second-runtime").unwrap();
        assert_eq!(registry.resolve_runtime_name(None).unwrap(), second.name);

        drop(registry);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("sqlite3-wal"));
        let _ = std::fs::remove_file(path.with_extension("sqlite3-shm"));
    }

    #[test]
    fn terminal_identity_survives_restart_and_runtime_replacement_marks_it_lost() {
        let (registry, path) = temporary_registry();
        let profile = insert_profile(&registry, "persistence-test");
        let first_instance = Uuid::now_v7();
        let terminal_id = Uuid::now_v7();
        registry
            .save_runtime_instance(&profile, &runtime_info(first_instance, "boot-one"))
            .expect("save first runtime instance");
        let original = terminal_info(terminal_id, first_instance, "persistent-shell");
        registry
            .save_terminal(&profile, &original)
            .expect("save terminal");

        drop(registry);
        let reopened = Registry { path: path.clone() };
        reopened.initialize().expect("reopen registry");
        let (persisted_profile, persisted) = reopened
            .find_terminal(terminal_id)
            .expect("persisted terminal lookup");
        assert_eq!(persisted.terminal_id, terminal_id);
        assert_eq!(persisted.runtime_profile_id, profile.profile_id);
        assert_eq!(persisted_profile.profile_id, profile.profile_id);
        assert_eq!(persisted.runtime_instance_id, first_instance);
        assert_eq!(persisted.name, "persistent-shell");
        assert_eq!(persisted.status, "running");
        assert_eq!(persisted.shell, original.shell);
        assert_eq!(persisted.cwd, original.cwd);
        assert_eq!(persisted.last_output_seq, original.last_output_seq);

        let replacement_instance = Uuid::now_v7();
        reopened
            .save_runtime_instance(
                &persisted_profile,
                &runtime_info(replacement_instance, "boot-two"),
            )
            .expect("record replacement runtime boot");
        let records = reopened
            .list_terminal_records(Some(profile.profile_id))
            .expect("list persistent records");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].runtime_instance_id, first_instance);
        assert_eq!(records[0].status, "lost");

        let mut attempted_rebind = original;
        attempted_rebind.runtime_instance_id = replacement_instance;
        assert!(
            reopened
                .save_terminal(&persisted_profile, &attempted_rebind)
                .is_err(),
            "a TerminalId must not be rebound to a new runtime instance"
        );
        let (_, unchanged) = reopened
            .find_terminal(terminal_id)
            .expect("original identity");
        assert_eq!(unchanged.runtime_instance_id, first_instance);
        assert_eq!(unchanged.status, "lost");

        drop(reopened);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("sqlite3-wal"));
        let _ = std::fs::remove_file(path.with_extension("sqlite3-shm"));
    }

    #[test]
    fn terminal_names_are_unique_across_saved_runtime_profiles() {
        let (registry, path) = temporary_registry();
        let first_profile = insert_profile(&registry, "first-profile");
        let second_profile = insert_profile(&registry, "second-profile");
        let first_instance = Uuid::now_v7();
        let second_instance = Uuid::now_v7();
        registry
            .save_runtime_instance(&first_profile, &runtime_info(first_instance, "host-one"))
            .expect("save first instance");
        registry
            .save_runtime_instance(&second_profile, &runtime_info(second_instance, "host-two"))
            .expect("save second instance");

        registry
            .save_terminal(
                &first_profile,
                &terminal_info(Uuid::now_v7(), first_instance, "shared-name"),
            )
            .expect("save first terminal");
        assert!(
            registry
                .ensure_terminal_name_available("SHARED-NAME")
                .is_err()
        );
        assert!(
            registry
                .save_terminal(
                    &second_profile,
                    &terminal_info(Uuid::now_v7(), second_instance, "SHARED-NAME"),
                )
                .is_err(),
            "SQLite must reject a cross-profile terminal name collision"
        );

        drop(registry);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("sqlite3-wal"));
        let _ = std::fs::remove_file(path.with_extension("sqlite3-shm"));
    }
}
