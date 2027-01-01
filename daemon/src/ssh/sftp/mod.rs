// SPDX-License-Identifier: AGPL-3.0-only
pub mod ext;
pub mod files;
pub mod r#impl;

use crate::StorageNotification;
use crate::sync::task::TaskOwnedRwLockReadGuard;
use cap_async_std::fs::*;
use daemon_common::activity::ActivityEvent;
use daemon_common::node::BackendAuthServerPermissions;
use daemon_common::service::files::task::StorageTask;
use indexmap::IndexMap;
use russh_sftp::protocol::*;
use std::collections::HashMap;
use std::io::ErrorKind;
use std::sync::Arc;
use tokio::fs::File;
use tokio::io;
use tokio::sync::broadcast::Sender;
use tracing::*;

type DaemonAccess = (
    Arc<Dir>,
    BackendAuthServerPermissions,
    TaskOwnedRwLockReadGuard<StorageTask, ()>,
    Option<Sender<StorageNotification>>,
);

pub struct SftpActivity {
    pub record: Box<dyn Fn(ActivityEvent) + Send + Sync>,
    pub ip: Option<String>,
    /// The server id and actor of every server directory whose changes are reported
    pub servers: HashMap<Vec<String>, (u32, i32)>,
}

pub struct DaemonSftpSession {
    pub version: Option<u32>,
    pub file_handles: HashMap<SftpHandle, (FileHandle, Option<Sender<StorageNotification>>)>,
    pub access: HashMap<Vec<String>, DaemonAccess>,
    pub activity: SftpActivity,
}

impl DaemonSftpSession {
    fn record(
        &self,
        path: &str,
        event: &str,
        build: impl FnOnce(ActivityEvent, String) -> ActivityEvent,
    ) {
        let Ok(resolved) = self.resolve_path(path.to_owned()) else {
            return;
        };
        let Some(&(server_id, actor)) = self.activity.servers.get(&resolved.temp_prefix) else {
            return;
        };
        let file = format!("/{}", resolved.temp_suffix.join("/"));
        (self.activity.record)(build(
            ActivityEvent::new(server_id, actor, event, self.activity.ip.clone()),
            file,
        ));
    }

    fn relative_path(&self, path: &str) -> Option<String> {
        let resolved = self.resolve_path(path.to_owned()).ok()?;
        self.activity
            .servers
            .contains_key(&resolved.temp_prefix)
            .then(|| format!("/{}", resolved.temp_suffix.join("/")))
    }

    fn handle(
        &mut self,
        handle: &SftpHandle,
        permissions: BackendAuthServerPermissions,
    ) -> Result<(&mut FileHandle, Option<Sender<StorageNotification>>), StatusCode> {
        match self.file_handles.get_mut(handle) {
            None => {
                debug!("File handle does not exist: {handle:?}");
                Err(StatusCode::NoSuchFile)
            }
            Some((handle, sender)) => {
                if !handle.has_permissions(permissions) {
                    debug!("File handle was opened with less permissions than required");
                    return Err(StatusCode::PermissionDenied);
                }
                Ok((handle, sender.clone()))
            }
        }
    }
}

#[derive(Debug)]
pub enum FileHandle {
    RegularFile(File, BackendAuthServerPermissions),
    RegularDir(
        Dir,
        cap_async_std::fs::ReadDir,
        bool,
        BackendAuthServerPermissions,
    ),
    Internal(
        IndexMap<String, FileAttributes>,
        bool,
        BackendAuthServerPermissions,
    ),
    Empty,
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "this function should be used with .map_err, if the first argument is a reference, then it wouldn't be possible"
)]
pub fn sftp_err(err: io::Error) -> StatusCode {
    match err.kind() {
        ErrorKind::NotFound => StatusCode::NoSuchFile,
        ErrorKind::PermissionDenied => StatusCode::PermissionDenied,
        _ => StatusCode::Failure,
    }
}

pub fn internal_directory_attributes() -> FileAttributes {
    FileAttributes {
        uid: Some(u32::from(crate::common::CONTAINER_DEFAULT_UID)),
        gid: Some(u32::from(crate::common::CONTAINER_DEFAULT_GID)),
        size: Some(0),
        user: None,
        group: None,
        permissions: Some(0o755 | FileMode::DIR.bits()),
        mtime: None,
        atime: None,
    }
}
