// SPDX-License-Identifier: AGPL-3.0-only
use crate::StorageNotification;
use crate::ssh::sftp::files::ResolvedPath;
use crate::ssh::sftp::{DaemonSftpSession, FileHandle, internal_directory_attributes, sftp_err};
use cap_async_std::fs::*;
use daemon_common::node::BackendAuthServerPermissions;
use indexmap::{IndexMap, IndexSet};
use russh_sftp::protocol::*;
use std::io::ErrorKind;
use std::os::fd::{AsRawFd as _, OwnedFd};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::broadcast::Sender;
use tracing::{debug, error};
use uuid::Uuid;

pub async fn open(
    session: &mut DaemonSftpSession,
    path: String,
    options: &OpenOptions,
    required: BackendAuthServerPermissions,
) -> Result<SftpHandle, StatusCode> {
    let (sftp_handle, handle, notify) = open_handle(session, path, options, required).await?;
    if let FileHandle::RegularFile(file, _) = &handle {
        let metadata = file
            .metadata()
            .await
            .inspect_err(|err| error!("Failed to open regular file (metadata): {err:?}"))
            .map_err(sftp_err)?;
        if !metadata.is_file() {
            debug!("Tried to open a non-regular file");
            return Err(StatusCode::OpUnsupported);
        }
    }
    session
        .file_handles
        .insert(sftp_handle.clone(), (handle, notify));
    Ok(sftp_handle)
}

pub async fn open_handle(
    session: &DaemonSftpSession,
    path: String,
    options: &OpenOptions,
    required: BackendAuthServerPermissions,
) -> Result<(SftpHandle, FileHandle, Option<Sender<StorageNotification>>), StatusCode> {
    let ResolvedPath {
        storage,
        temp_prefix,
        temp_suffix,
    } = session.resolve_path(path)?;
    match storage {
        None => open_internal(session, &temp_prefix).map(|(name, handle)| (name, handle, None)),
        Some((dir, permissions, notify)) => {
            if !permissions.contains(required) {
                debug!("Tried to open a file with less permissions than required");
                return Err(StatusCode::PermissionDenied);
            }
            open_regular(dir, options, permissions, &temp_suffix)
                .await
                .map(|(sftp_handle, handle)| (sftp_handle, handle, notify))
        }
    }
}

#[inline(always)]
fn open_internal(
    session: &DaemonSftpSession,
    path: &[String],
) -> Result<(SftpHandle, FileHandle), StatusCode> {
    let mut entries = IndexSet::new();
    for entry in session.access.keys() {
        let Some(cmp) = entry.get(0..path.len()) else {
            continue;
        };
        if *cmp == *path
            && let Some(entry) = entry.get(path.len())
        {
            entries.insert(entry.clone());
        }
    }
    if entries.is_empty() {
        if path.is_empty() {
            Ok((SftpHandle::from(Vec::new()), FileHandle::Empty))
        } else {
            debug!("Tried to open non-existent virtual path: {path:?}");
            Err(StatusCode::NoSuchFile)
        }
    } else {
        let entries: IndexMap<_, _> = entries
            .into_iter()
            .map(|name| (name, internal_directory_attributes()))
            .collect();
        Ok((
            SftpHandle::from(Uuid::new_v4().to_bytes_le().to_vec()),
            FileHandle::Internal(entries, false, BackendAuthServerPermissions::all()),
        ))
    }
}

#[inline(always)]
async fn open_regular(
    storage: Arc<Dir>,
    options: &OpenOptions,
    permissions: BackendAuthServerPermissions,
    path_components: &[String],
) -> Result<(SftpHandle, FileHandle), StatusCode> {
    let mut path = if path_components.is_empty() {
        PathBuf::from(".")
    } else {
        PathBuf::new()
    };
    for comp in path_components {
        path = path.join(comp);
    }

    let (fd, handle) = if storage.is_dir(&path).await {
        let dir = storage
            .open_dir(&path)
            .await
            .inspect_err(|err| match err.kind() {
                ErrorKind::NotFound | ErrorKind::PermissionDenied => {
                    debug!("Failed to open regular dir (final): {err:?}");
                }
                _ => error!("Failed to open regular dir (final): {err:?}"),
            })
            .map_err(sftp_err)?;
        let fd_num = dir.as_raw_fd() as i32;
        let read_dir = dir
            .read_dir(".")
            .await
            .inspect_err(|err| error!("Failed to open regular dir (readdir): {err:?}"))
            .map_err(sftp_err)?;
        (
            fd_num,
            FileHandle::RegularDir(dir, read_dir, false, permissions),
        )
    } else {
        let file = storage
            .open_with(&path, options)
            .await
            .inspect_err(|err| match err.kind() {
                ErrorKind::NotFound | ErrorKind::PermissionDenied => {
                    debug!("Failed to open regular file (final): {err:?}");
                }
                _ => error!("Failed to open regular file (final): {err:?}"),
            })
            .map_err(sftp_err)?;
        let fd: OwnedFd = file.into_std().into();
        let fd_num = fd.as_raw_fd() as i32;
        let file = tokio::fs::File::from_std(std::fs::File::from(fd));
        (fd_num, FileHandle::RegularFile(file, permissions))
    };
    Ok((SftpHandle::from(fd.to_le_bytes().to_vec()), handle))
}
