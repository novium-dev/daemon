// SPDX-License-Identifier: AGPL-3.0-only
use crate::files::{IntoFileEntry as _, is_archive_blocking, nonblocking_read, storage_path};
use crate::storage::StorageIdentifier;
use crate::storage::sync::{StorageLockData, storage_read_timeout};
use crate::{Daemon, DaemonExtra};
use daemon_common::service::error_storage_failure::FromStorageFailure;
use daemon_common::service::error_storage_mutex_locked::FromStorageMutexLocked;
use daemon_common::service::error_storage_not_found::FromStorageNotFound;
use daemon_common::service::files::FileEntry;
use daemon_common::service::files::error_file_not_found::FromFileNotFound;
use daemon_common::service::files::task::{FileOperationKind, StorageTask};
use std::io;
use std::io::ErrorKind;
use tracing::{debug, error};

/// Cancel safe
#[inline(always)]
pub async fn stat_file<
    E: From<io::Error>
        + From<sqlx::Error>
        + FromStorageNotFound
        + FromStorageMutexLocked
        + FromStorageFailure
        + FromFileNotFound,
>(
    daemon: &Daemon<impl DaemonExtra>,
    id: StorageIdentifier,
    path: String,
) -> Result<FileEntry, E> {
    let StorageLockData {
        lock,
        storage,
        tokens,
        ..
    } = storage_read_timeout::<E>(
        &daemon.config,
        &*daemon.conn,
        &daemon.storages,
        id,
        StorageTask::FileOperation {
            kind: FileOperationKind::Stat,
        },
    )
    .await?;
    let (storage, path) = storage_path(id, &storage, path, &tokens).await?;
    let metadata = storage
        .symlink_metadata(&path)
        .await
        .inspect_err(|err| match err.kind() {
            ErrorKind::NotFound | ErrorKind::PermissionDenied => {
                debug!("Failed to stat file (metadata): {err:?}");
            }
            _ => error!("Failed to stat file (metadata): {err:?}"),
        })?;

    let filename = match path.file_name() {
        None => {
            return Err(<E as FromFileNotFound>::from());
        }
        Some(filename) => filename.to_string_lossy().to_string(),
    };
    let mut link_path = None;
    let mut archive = false;
    if metadata.is_symlink() {
        link_path = Some(
            storage
                .read_link(path.clone())
                .await
                .inspect_err(|err| error!("Failed to stat file (read_link): {err:?}"))?
                .to_string_lossy()
                .to_string(),
        );
    }
    if metadata.is_file() {
        let file = storage
            .open_with(&path, &nonblocking_read())
            .await
            .inspect_err(|err| error!("Failed to stat file (open): {err:?}"))?;
        archive =
            tokio::task::spawn_blocking(move || Ok::<_, io::Error>(is_archive_blocking(file)))
                .await
                .inspect_err(|err| error!("Failed to stat file (detect): {err:?}"))
                .map_err(io::Error::from)?
                .inspect_err(|err| error!("Failed to stat file (detect): {err:?}"))?;
    }

    drop(lock);
    Ok(metadata.into_fileentry(filename, link_path, archive))
}
