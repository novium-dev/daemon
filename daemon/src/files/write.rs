// SPDX-License-Identifier: AGPL-3.0-only
use crate::download::is_public_url;
use crate::files::{into_regular_file, storage_path};
use crate::storage::StorageIdentifier;
use crate::storage::sync::{StorageLockData, storage_read_timeout};
use crate::utils::storage_parent_ino;
use crate::{Daemon, DaemonExtra, StorageNotification};
use cap_async_std::fs::{Dir, MetadataExt as _, OpenOptions, OpenOptionsExt as _};
use daemon_common::service::DataStream;
use daemon_common::service::error_http_request_failed::FromHttpRequestFailed;
use daemon_common::service::error_http_request_not_success::FromHttpRequestNotSuccess;
use daemon_common::service::error_http_request_read_failed::FromHttpRequestReadFailed;
use daemon_common::service::error_storage_failure::FromStorageFailure;
use daemon_common::service::error_storage_mutex_locked::FromStorageMutexLocked;
use daemon_common::service::error_storage_not_found::FromStorageNotFound;
use daemon_common::service::error_storage_patch_failed::FromStoragePatchFailed;
use daemon_common::service::error_storage_quota_reached::FromStorageQuotaReached;
use daemon_common::service::files::task::{FileOperationKind, StorageTask};
use daemon_common::service::server::ServerFileWrite;
use std::io;
use std::io::ErrorKind;
use std::path::PathBuf;
use tokio::io::{AsyncWriteExt as _, BufWriter};
use tokio::sync::broadcast::Sender;
use tokio::task::JoinError;
use tracing::{debug, error, warn};
use url::Url;

/// Cancel safe
pub async fn write_file<
    E: From<io::Error>
        + From<sqlx::Error>
        + FromStorageNotFound
        + FromStorageMutexLocked
        + FromStorageFailure,
>(
    daemon: &Daemon<impl DaemonExtra>,
    id: StorageIdentifier,
    path: String,
    stream: DataStream,
) -> Result<(), E> {
    let StorageLockData {
        lock,
        storage,
        notify,
        tokens,
        ..
    } = storage_read_timeout::<E>(
        &daemon.config,
        &*daemon.conn,
        &daemon.storages,
        id,
        StorageTask::FileOperation {
            kind: FileOperationKind::Write,
        },
    )
    .await?;
    let (storage, path) = storage_path(id, &storage, path, &tokens).await?;

    let parent_ino = storage_parent_ino(&storage, &path).await;

    let mut reader = stream.reader();
    let file = storage
        .open_with(
            &path,
            OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .custom_flags(libc::O_NONBLOCK),
        )
        .await
        .and_then(into_regular_file)
        .inspect_err(|err| match err.kind() {
            ErrorKind::NotFound
            | ErrorKind::PermissionDenied
            | ErrorKind::IsADirectory
            | ErrorKind::QuotaExceeded => debug!("Failed to write file (open): {err:?}"),
            _ => error!("Failed to write file (open): {err:?}"),
        })?;

    let ino = storage.metadata(path).await.map(|meta| meta.ino());

    let mut writer = BufWriter::new(tokio::fs::File::from_std(file));
    tokio::io::copy(&mut reader, &mut writer)
        .await
        .inspect_err(|err| match err.kind() {
            ErrorKind::QuotaExceeded => debug!("Failed to write file: {err:?}"),
            _ => error!("Failed to write file: {err:?}"),
        })?;

    let _ = notify.send(StorageNotification::Update {
        parent_inode: parent_ino
            .inspect_err(|err| {
                warn!("Write was successful, but unable to trigger storage notification: {err:?}");
            })
            .ok(),
        inode: ino
            .inspect_err(|err| {
                warn!("Write was successful, but unable to trigger storage notification: {err:?}");
            })
            .ok(),
    });
    drop(lock);
    Ok(())
}

/// Cancel safe
#[inline(always)]
pub async fn write_file_by_template<
    E: From<io::Error>
        + From<sqlx::Error>
        + FromStorageNotFound
        + FromStorageMutexLocked
        + FromStorageFailure
        + FromStorageQuotaReached
        + FromStoragePatchFailed
        + Send
        + 'static,
>(
    daemon: &Daemon<impl DaemonExtra>,
    id: StorageIdentifier,
    path: String,
    template: ServerFileWrite,
) -> Result<(), E> {
    let StorageLockData {
        lock,
        storage,
        notify,
        tokens,
        ..
    } = storage_read_timeout::<E>(
        &daemon.config,
        &*daemon.conn,
        &daemon.storages,
        id,
        StorageTask::FileOperation {
            kind: FileOperationKind::WriteByTemplate,
        },
    )
    .await?;
    let (storage, path) = storage_path(id, &storage, path, &tokens).await?;

    let parent_ino = storage_parent_ino(&storage, &path).await;

    let file = storage
        .open_with(
            &path,
            OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .custom_flags(libc::O_NONBLOCK),
        )
        .await
        .and_then(into_regular_file)
        .inspect_err(|err| match err.kind() {
            ErrorKind::NotFound
            | ErrorKind::PermissionDenied
            | ErrorKind::IsADirectory
            | ErrorKind::QuotaExceeded => {
                debug!("Failed to write file by template (open): {err:?}");
            }
            _ => error!("Failed to write file by template (open): {err:?}"),
        })?;

    let ino = storage.metadata(path).await.map(|meta| meta.ino());

    let file = tokio::fs::File::from_std(file);
    tokio::task::spawn(async move { template.apply::<E>(file).await })
        .await
        .map_err(<io::Error as From<JoinError>>::from)??;

    let _ = notify.send(StorageNotification::Update {
        parent_inode: parent_ino
            .inspect_err(|err| warn!("Write by template was successful, but unable to trigger storage notification: {err:?}"))
            .ok()
        , inode: ino
            .inspect_err(|err| warn!("Write by template was successful, but unable to trigger storage notification: {err:?}"))
            .ok()
    });
    drop(lock);
    Ok(())
}

/// Cancel safe
#[inline(always)]
pub async fn write_file_by_url<
    E: From<io::Error>
        + From<sqlx::Error>
        + FromStorageNotFound
        + FromStorageMutexLocked
        + FromStorageFailure
        + FromHttpRequestFailed
        + FromHttpRequestNotSuccess
        + FromHttpRequestReadFailed
        + Send
        + 'static,
>(
    daemon: &Daemon<impl DaemonExtra>,
    id: StorageIdentifier,
    path: String,
    url: Url,
) -> Result<(), E> {
    let StorageLockData {
        lock,
        storage,
        notify,
        tokens,
        ..
    } = storage_read_timeout::<E>(
        &daemon.config,
        &*daemon.conn,
        &daemon.storages,
        id,
        StorageTask::FileOperation {
            kind: FileOperationKind::WriteByUrl,
        },
    )
    .await?;
    let (storage, path) = storage_path(id, &storage, path, &tokens).await?;
    tokio::task::spawn(write_file_by_url0::<E>(
        daemon.clone(),
        storage,
        path,
        notify,
        url,
    ))
    .await
    .map_err(<io::Error as From<JoinError>>::from)??;
    drop(lock);
    Ok(())
}

#[inline(always)]
async fn write_file_by_url0<
    E: From<io::Error> + FromHttpRequestFailed + FromHttpRequestNotSuccess + FromHttpRequestReadFailed,
>(
    daemon: Daemon<impl DaemonExtra>,
    storage: Dir,
    path: PathBuf,
    notify: Sender<StorageNotification>,
    url: Url,
) -> Result<(), E> {
    if !is_public_url(&url) {
        warn!("Refusing to write file by url {url}: not a public http(s) url");
        return Err(<E as FromHttpRequestFailed>::from());
    }

    let parent_ino = storage_parent_ino(&storage, &path).await;

    let mut response = daemon
        .download_client
        .get(url.clone())
        .send()
        .await
        .inspect_err(|err| warn!("Failed to write file by url {url} (request): {err:?}"))
        .map_err(|_err| <E as FromHttpRequestFailed>::from())?
        .error_for_status()
        .inspect_err(|err| warn!("Failed to write file by url {url} (status): {err:?}"))
        .map_err(|_err| <E as FromHttpRequestNotSuccess>::from())?;

    let file = storage
        .open_with(
            &path,
            OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .custom_flags(libc::O_NONBLOCK),
        )
        .await
        .and_then(into_regular_file)
        .inspect_err(|err| match err.kind() {
            ErrorKind::NotFound
            | ErrorKind::PermissionDenied
            | ErrorKind::IsADirectory
            | ErrorKind::QuotaExceeded => debug!("Failed to write file by url (open): {err:?}"),
            _ => error!("Failed to write file by url (open): {err:?}"),
        })?;

    let ino = storage.metadata(path).await.map(|meta| meta.ino());

    let mut writer = BufWriter::new(tokio::fs::File::from_std(file));
    while let Some(chunk) = response
        .chunk()
        .await
        .inspect_err(|err| warn!("Failed to read by url: {err:?}"))
        .map_err(|_err| <E as FromHttpRequestReadFailed>::from())?
    {
        writer
            .write(&chunk)
            .await
            .inspect_err(|err| match err.kind() {
                ErrorKind::QuotaExceeded => debug!("Failed to write file by url: {err:?}"),
                _ => error!("Failed to write file by url: {err:?}"),
            })?;
    }
    writer.flush().await?;

    let _ = notify.send(StorageNotification::Update {
        parent_inode: parent_ino
            .inspect_err(|err| warn!("Write by url was successful, but unable to trigger storage notification: {err:?}"))
            .ok()
        , inode: ino
            .inspect_err(|err| warn!("Write by url was successful, but unable to trigger storage notification: {err:?}"))
            .ok()
    });

    Ok(())
}
