use anyhow::{Context, Result, bail};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
};
use uuid::Uuid;

pub const MAX_FILE_BYTES: u64 = 2 * 1024 * 1024 * 1024;
pub const MAX_FILE_CHUNK_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct TransferReady {
    pub transfer_id: Uuid,
    pub total_bytes: u64,
    pub chunk_bytes: usize,
    pub mode: u32,
    pub snapshot: String,
}

#[derive(Debug, Clone)]
pub struct TransferComplete {
    pub transfer_id: Uuid,
    pub total_bytes: u64,
    pub sha256: String,
    pub mode: u32,
    pub snapshot: String,
}

pub struct UploadSession {
    ready: TransferReady,
    target: PathBuf,
    temporary: PathBuf,
    file: Option<File>,
    received: u64,
    hasher: Sha256,
    committed: bool,
}

impl UploadSession {
    pub fn begin(
        path: &str,
        total_bytes: u64,
        requested_chunk: usize,
        mode: Option<u32>,
    ) -> Result<Self> {
        if total_bytes > MAX_FILE_BYTES {
            bail!("file size {total_bytes} exceeds the {MAX_FILE_BYTES}-byte transfer limit");
        }
        let target = resolve_target(path)?;
        let existing_mode = existing_mode(&target)?;
        let mode = mode.unwrap_or(existing_mode);
        if mode > 0o777 {
            bail!("file mode must contain only permission bits (0000-0777)");
        }
        let chunk_bytes = requested_chunk.clamp(1, MAX_FILE_CHUNK_BYTES);
        let transfer_id = Uuid::now_v7();
        let parent = target.parent().context("remote target has no parent")?;
        let temporary = parent.join(format!(".rterm-upload-{transfer_id}.part"));
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
            .with_context(|| {
                format!(
                    "could not create upload temporary file {}",
                    temporary.display()
                )
            })?;
        if let Err(error) = set_mode(&file, 0o600) {
            drop(file);
            let _ = fs::remove_file(&temporary);
            return Err(error);
        }

        Ok(Self {
            ready: TransferReady {
                transfer_id,
                total_bytes,
                chunk_bytes,
                mode,
                snapshot: String::new(),
            },
            target,
            temporary,
            file: Some(file),
            received: 0,
            hasher: Sha256::new(),
            committed: false,
        })
    }

    pub fn ready(&self) -> &TransferReady {
        &self.ready
    }

    pub fn write_chunk(&mut self, bytes: &[u8]) -> Result<()> {
        if bytes.is_empty() {
            bail!("empty file-transfer chunks are not permitted");
        }
        if bytes.len() > self.ready.chunk_bytes {
            bail!(
                "upload chunk exceeds the negotiated {}-byte limit",
                self.ready.chunk_bytes
            );
        }
        let next = self
            .received
            .checked_add(bytes.len() as u64)
            .context("upload byte counter overflow")?;
        if next > self.ready.total_bytes {
            bail!("upload sent more bytes than declared");
        }
        self.file
            .as_mut()
            .context("upload is already finalized")?
            .write_all(bytes)?;
        self.hasher.update(bytes);
        self.received = next;
        Ok(())
    }

    pub fn commit(mut self, transfer_id: Uuid, expected_sha256: &str) -> Result<TransferComplete> {
        if transfer_id != self.ready.transfer_id {
            bail!("upload transfer ID does not match the active transfer");
        }
        if self.received != self.ready.total_bytes {
            bail!(
                "upload is incomplete: received {} of {} bytes",
                self.received,
                self.ready.total_bytes
            );
        }
        let actual_sha256 = hex_digest(self.hasher.clone().finalize().as_slice());
        if !constant_time_ascii_eq(actual_sha256.as_bytes(), expected_sha256.as_bytes()) {
            bail!("upload SHA-256 mismatch; destination was not replaced");
        }

        let file = self.file.take().context("upload file is unavailable")?;
        set_mode(&file, self.ready.mode)?;
        file.sync_all()?;
        drop(file);
        replace_file(&self.temporary, &self.target)?;
        self.committed = true;
        let metadata = fs::symlink_metadata(&self.target)?;
        let snapshot = metadata_snapshot(&metadata);
        Ok(TransferComplete {
            transfer_id,
            total_bytes: self.received,
            sha256: actual_sha256,
            mode: self.ready.mode,
            snapshot,
        })
    }
}

impl Drop for UploadSession {
    fn drop(&mut self) {
        if !self.committed {
            self.file.take();
            let _ = fs::remove_file(&self.temporary);
        }
    }
}

pub struct DownloadSession {
    ready: TransferReady,
    path: PathBuf,
    file: File,
    sent: u64,
    hasher: Sha256,
}

impl DownloadSession {
    pub fn begin(path: &str, requested_chunk: usize) -> Result<Self> {
        let path = resolve_existing_file(path)?;
        let mut open = OpenOptions::new();
        open.read(true);
        // The Colab/SSH remote agent runs on Linux. O_NOFOLLOW closes the
        // symlink-swap window between the path check above and open(2).
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::OpenOptionsExt;
            const O_NOFOLLOW: i32 = 0x20000;
            open.custom_flags(O_NOFOLLOW);
        }
        let file = open
            .open(&path)
            .with_context(|| format!("could not open remote file {}", path.display()))?;
        let metadata = file.metadata()?;
        if !metadata.is_file() {
            bail!("download source is not a regular file");
        }
        if metadata.len() > MAX_FILE_BYTES {
            bail!(
                "file size {} exceeds the {MAX_FILE_BYTES}-byte transfer limit",
                metadata.len()
            );
        }
        let chunk_bytes = requested_chunk.clamp(1, MAX_FILE_CHUNK_BYTES);
        let mode = metadata_mode(&metadata);
        Ok(Self {
            ready: TransferReady {
                transfer_id: Uuid::now_v7(),
                total_bytes: metadata.len(),
                chunk_bytes,
                mode,
                snapshot: metadata_snapshot(&metadata),
            },
            path,
            file,
            sent: 0,
            hasher: Sha256::new(),
        })
    }

    pub fn ready(&self) -> &TransferReady {
        &self.ready
    }

    pub fn next_chunk(&mut self) -> Result<Option<Vec<u8>>> {
        if self.sent >= self.ready.total_bytes {
            return Ok(None);
        }
        let length =
            (self.ready.total_bytes - self.sent).min(self.ready.chunk_bytes as u64) as usize;
        let mut bytes = vec![0_u8; length];
        self.file
            .read_exact(&mut bytes)
            .context("remote file was truncated during download")?;
        self.hasher.update(&bytes);
        self.sent += length as u64;
        Ok(Some(bytes))
    }

    pub fn finish(self) -> Result<TransferComplete> {
        if self.sent != self.ready.total_bytes {
            bail!(
                "download stream is incomplete: sent {} of {} bytes",
                self.sent,
                self.ready.total_bytes
            );
        }
        let opened = self.file.metadata()?;
        let current_path = fs::symlink_metadata(&self.path)
            .context("download source disappeared or changed during transfer")?;
        if metadata_snapshot(&opened) != self.ready.snapshot
            || metadata_snapshot(&current_path) != self.ready.snapshot
        {
            bail!("remote file changed during download; discard the incomplete local file");
        }
        Ok(TransferComplete {
            transfer_id: self.ready.transfer_id,
            total_bytes: self.sent,
            sha256: hex_digest(self.hasher.finalize().as_slice()),
            mode: self.ready.mode,
            snapshot: self.ready.snapshot,
        })
    }
}

fn resolve_target(path: &str) -> Result<PathBuf> {
    if path.trim().is_empty() {
        bail!("remote path cannot be empty");
    }
    let supplied = PathBuf::from(path);
    let candidate = if supplied.is_absolute() {
        supplied
    } else {
        std::env::current_dir()?.join(supplied)
    };
    let name = candidate
        .file_name()
        .context("remote path must name a file")?;
    if name == "." || name == ".." {
        bail!("remote path must name a file");
    }
    let parent = candidate.parent().context("remote path has no parent")?;
    let parent = fs::canonicalize(parent).with_context(|| {
        format!(
            "remote parent directory does not exist: {}",
            parent.display()
        )
    })?;
    if !parent.is_dir() {
        bail!("remote parent path is not a directory");
    }
    Ok(parent.join(name))
}

fn resolve_existing_file(path: &str) -> Result<PathBuf> {
    let target = resolve_target(path)?;
    let metadata = fs::symlink_metadata(&target)
        .with_context(|| format!("remote file does not exist: {}", target.display()))?;
    if metadata.file_type().is_symlink() {
        bail!("symbolic links are not transferable");
    }
    if !metadata.is_file() {
        bail!("transfer source or destination must be a regular file");
    }
    Ok(target)
}

fn existing_mode(target: &Path) -> Result<u32> {
    match fs::symlink_metadata(target) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            bail!("refusing to replace a symbolic link")
        }
        Ok(metadata) if !metadata.is_file() => bail!("refusing to replace a non-regular file"),
        Ok(metadata) => Ok(metadata_mode(&metadata)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(0o644),
        Err(error) => Err(error.into()),
    }
}

#[cfg(unix)]
fn metadata_mode(metadata: &fs::Metadata) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    metadata.permissions().mode() & 0o777
}

#[cfg(not(unix))]
fn metadata_mode(_metadata: &fs::Metadata) -> u32 {
    0o644
}

#[cfg(unix)]
fn set_mode(file: &File, mode: u32) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    file.set_permissions(fs::Permissions::from_mode(mode))?;
    Ok(())
}

#[cfg(not(unix))]
fn set_mode(_file: &File, _mode: u32) -> Result<()> {
    Ok(())
}

fn metadata_snapshot(metadata: &fs::Metadata) -> String {
    let modified_ns = metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|duration| duration.as_nanos())
        .unwrap_or_default();
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        format!(
            "{}:{}:{}:{}",
            metadata.dev(),
            metadata.ino(),
            metadata.len(),
            modified_ns
        )
    }
    #[cfg(not(unix))]
    {
        format!("{}:{}", metadata.len(), modified_ns)
    }
}

fn hex_digest(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output
}

fn constant_time_ascii_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut difference = 0_u8;
    for (a, b) in left.iter().zip(right) {
        difference |= a ^ b;
    }
    difference == 0
}

#[cfg(unix)]
fn replace_file(source: &Path, destination: &Path) -> Result<()> {
    fs::rename(source, destination).with_context(|| {
        format!(
            "could not atomically replace remote file {}",
            destination.display()
        )
    })
}

#[cfg(windows)]
fn replace_file(source: &Path, destination: &Path) -> Result<()> {
    use std::os::windows::ffi::OsStrExt;
    #[link(name = "Kernel32")]
    unsafe extern "system" {
        fn MoveFileExW(existing: *const u16, new: *const u16, flags: u32) -> i32;
    }
    const MOVEFILE_REPLACE_EXISTING: u32 = 0x1;
    const MOVEFILE_WRITE_THROUGH: u32 = 0x8;
    let source: Vec<u16> = source.as_os_str().encode_wide().chain(Some(0)).collect();
    let destination: Vec<u16> = destination
        .as_os_str()
        .encode_wide()
        .chain(Some(0))
        .collect();
    // SAFETY: both buffers are NUL-terminated UTF-16 paths and remain alive for the call.
    let result = unsafe {
        MoveFileExW(
            source.as_ptr(),
            destination.as_ptr(),
            MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
        )
    };
    if result == 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn replace_file(source: &Path, destination: &Path) -> Result<()> {
    if destination.exists() {
        fs::remove_file(destination)?;
    }
    fs::rename(source, destination)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir() -> PathBuf {
        let path = std::env::temp_dir().join(format!("rterm-files-{}", Uuid::now_v7()));
        fs::create_dir_all(&path).expect("create test directory");
        path
    }

    #[test]
    fn streamed_upload_atomically_replaces_existing_file_and_verifies_hash() {
        let root = temp_dir();
        let target = root.join("model.bin");
        fs::write(&target, b"old contents").unwrap();
        let payload = vec![0x5a; 128 * 1024 + 17];
        let digest = hex_digest(&Sha256::digest(&payload));
        let target_text = target.to_str().unwrap();
        let mut upload =
            UploadSession::begin(target_text, payload.len() as u64, 32 * 1024, Some(0o755))
                .unwrap();
        let ready = upload.ready().clone();
        for chunk in payload.chunks(ready.chunk_bytes) {
            upload.write_chunk(chunk).unwrap();
        }
        let done = upload.commit(ready.transfer_id, &digest).unwrap();
        assert_eq!(done.total_bytes, payload.len() as u64);
        assert_eq!(fs::read(&target).unwrap(), payload);
        #[cfg(unix)]
        assert_eq!(metadata_mode(&fs::metadata(&target).unwrap()), 0o755);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn incomplete_or_hash_mismatched_upload_preserves_existing_destination() {
        let root = temp_dir();
        let target = root.join("artifact.zip");
        fs::write(&target, b"keep-me").unwrap();
        {
            let mut upload = UploadSession::begin(target.to_str().unwrap(), 10, 8, None).unwrap();
            upload.write_chunk(b"short").unwrap();
        }
        assert_eq!(fs::read(&target).unwrap(), b"keep-me");
        let mut upload = UploadSession::begin(target.to_str().unwrap(), 3, 8, None).unwrap();
        let id = upload.ready().transfer_id;
        upload.write_chunk(b"abc").unwrap();
        let error = upload.commit(id, "00").unwrap_err();
        assert!(error.to_string().contains("SHA-256 mismatch"));
        assert_eq!(fs::read(&target).unwrap(), b"keep-me");
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn download_emits_independent_chunks_and_checks_stable_snapshot() {
        let root = temp_dir();
        let target = root.join("large.dat");
        let payload = vec![0x31; 150 * 1024 + 19];
        fs::write(&target, &payload).unwrap();
        let mut download = DownloadSession::begin(target.to_str().unwrap(), 16 * 1024).unwrap();
        let ready = download.ready().clone();
        let mut merged = Vec::new();
        let mut chunks = 0;
        while let Some(chunk) = download.next_chunk().unwrap() {
            assert!(chunk.len() <= ready.chunk_bytes);
            merged.extend_from_slice(&chunk);
            chunks += 1;
        }
        let complete = download.finish().unwrap();
        assert!(chunks > 1);
        assert_eq!(merged, payload);
        assert_eq!(complete.sha256, hex_digest(&Sha256::digest(&payload)));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn empty_file_download_has_zero_chunks_and_valid_digest() {
        let root = temp_dir();
        let target = root.join("empty");
        fs::write(&target, []).unwrap();
        let mut download = DownloadSession::begin(target.to_str().unwrap(), 1024).unwrap();
        assert!(download.next_chunk().unwrap().is_none());
        let complete = download.finish().unwrap();
        assert_eq!(complete.total_bytes, 0);
        assert_eq!(complete.sha256, hex_digest(&Sha256::digest([])));
        fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn refuses_symlink_sources_and_targets() {
        use std::os::unix::fs::symlink;
        let root = temp_dir();
        let actual = root.join("actual");
        let link = root.join("link");
        fs::write(&actual, b"data").unwrap();
        symlink(&actual, &link).unwrap();
        assert!(DownloadSession::begin(link.to_str().unwrap(), 1024).is_err());
        assert!(UploadSession::begin(link.to_str().unwrap(), 4, 1024, None).is_err());
        fs::remove_dir_all(root).unwrap();
    }
}
