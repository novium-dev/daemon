// SPDX-License-Identifier: AGPL-3.0-only
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::collections::BTreeMap;

pub const ACTIVITY_AUTHORIZATION_SCHEME: &str = "Activity";

pub const CONSOLE_COMMAND: &str = "server:console.command";
pub const EXEC_COMMAND: &str = "server:console.exec";
pub const FILE_DOWNLOAD: &str = "server:file.download";
pub const FILE_UPLOAD: &str = "server:file.upload";
pub const BACKUP_DOWNLOAD: &str = "server:backup.download";
pub const REALTIME_DOWNLOAD: &str = "server:backup.download-realtime";
pub const SFTP_WRITE: &str = "server:sftp.write";
pub const SFTP_CREATE_DIRECTORY: &str = "server:sftp.create-directory";
pub const SFTP_RENAME: &str = "server:sftp.rename";
pub const SFTP_DELETE: &str = "server:sftp.delete";
pub const SFTP_SYMLINK: &str = "server:sftp.symlink";

/// An action a user took directly on the daemon, reported to the backend.
#[derive(Clone, Debug, Serialize, Deserialize, utoipa::ToSchema)]
pub struct ActivityEvent {
    /// The daemon's id of the server
    pub server_id: u32,
    /// The backend's id of the user
    pub actor: i32,
    pub event: String,
    pub ip: Option<String>,
    pub properties: BTreeMap<String, String>,
    /// Unix timestamp in milliseconds
    pub timestamp: i64,
}

impl ActivityEvent {
    #[must_use]
    pub fn new(server_id: u32, actor: i32, event: &str, ip: Option<String>) -> Self {
        Self {
            server_id,
            actor,
            event: event.to_owned(),
            ip,
            properties: BTreeMap::new(),
            timestamp: chrono::Utc::now().timestamp_millis(),
        }
    }

    #[must_use]
    pub fn with(mut self, key: &str, value: impl Into<String>) -> Self {
        self.properties.insert(key.to_owned(), value.into());
        self
    }
}

/// The `Authorization` header value a daemon signs to bind a batch of events to its request.
///
/// # Errors
/// Fails if the events cannot be serialized.
pub fn activity_authorization(events: &[ActivityEvent]) -> Result<String, serde_json::Error> {
    let body = serde_json::to_vec(events)?;
    Ok(format!(
        "{ACTIVITY_AUTHORIZATION_SCHEME} {}",
        hex_encode(&Sha256::digest(body))
    ))
}

fn hex_encode(bytes: &[u8]) -> String {
    use core::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut out, byte| {
        let _ = write!(out, "{byte:02x}");
        out
    })
}
