// SPDX-License-Identifier: AGPL-3.0-only
use crate::files::{
    into_regular_file, nonblocking_read, storage_path, storage_path_base, storage_path_fd_unix,
};
use crate::storage::StorageIdentifier;
use crate::storage::archive::compression::ArchiveCompression;
use crate::storage::archive::format::ArchiveFormat;
use crate::storage::archive::{ArchiveSandboxedUnpackExt as _, TarSandboxedAppendExt as _};
use crate::storage::sync::{StorageLockData, storage_read_timeout};
use crate::utils::storage_parent_ino;
use crate::{Daemon, DaemonExtra, StorageNotification};
use cap_async_std::fs::{Dir, MetadataExt as _, OpenOptions, OpenOptionsExt as _};
use daemon_common::service::error_compression_unsupported::FromCompressionUnsupported;
use daemon_common::service::error_storage_failure::FromStorageFailure;
use daemon_common::service::error_storage_mutex_locked::FromStorageMutexLocked;
use daemon_common::service::error_storage_not_found::FromStorageNotFound;
use daemon_common::service::files::task::{FileOperationKind, StorageTask};
use serde_json::json;
use std::collections::HashSet;
use std::io;
use std::io::ErrorKind;
use std::path::PathBuf;
use std::sync::Arc;
use tar::{Archive, Builder};
use tokio::sync::broadcast::Sender;
use tracing::{debug, error, warn};
use zip::ZipArchive;

/// Cancel safe
#[inline(always)]
pub async fn unpack_archive<
    E: From<io::Error>
        + From<sqlx::Error>
        + FromStorageNotFound
        + FromStorageMutexLocked
        + FromStorageFailure
        + FromCompressionUnsupported,
>(
    daemon: &Daemon<impl DaemonExtra>,
    id: StorageIdentifier,
    path: String,
    dest: String,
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
            kind: FileOperationKind::ArchiveUnpack,
        },
    )
    .await?;
    let (dest_storage, dest_path) = storage_path(id, &storage, dest, &tokens).await?;
    let (src_storage, src_path) = storage_path(id, &storage, path, &tokens).await?;

    let dest_storage_path = storage_path_fd_unix(&dest_storage).unwrap_or_else(
        || storage_path_base(id, &storage), /* unsafe macOS workarround */
    );

    let parent_ino = storage_parent_ino(&dest_storage, &dest_path).await;

    let mut file = src_storage
        .open_with(src_path, &nonblocking_read())
        .await
        .and_then(into_regular_file)
        .inspect_err(|err| match err.kind() {
            ErrorKind::NotFound
            | ErrorKind::PermissionDenied
            | ErrorKind::IsADirectory
            | ErrorKind::NotADirectory => debug!("Failed to unpack archive: {err:?}"),
            _ => error!("Failed to unpack archive: {err:?}"),
        })?;

    match tokio::task::spawn_blocking(move || {
        Ok::<_, io::Error>((ArchiveFormat::detect_blocking(&mut file)?, file))
    })
    .await
    .inspect_err(|err| debug!("Failed to unpack archive (detect): {err:?}"))
    .map_err(io::Error::from)?
    {
        Ok((Some(ArchiveFormat::Tar(compression)), file)) => {
            let archive = Archive::new(compression.create_decoder(file)?);
            archive
                .unpack_sandboxed(dest_storage_path, &dest_path, ())
                .await
                .inspect_err(|err| match err.kind() {
                    ErrorKind::InvalidData | ErrorKind::QuotaExceeded => {
                        debug!("Failed to unpack archive (unpack): {err:?}");
                    }
                    _ => error!("Failed to unpack archive (unpack): {err:?}"),
                })?;
        }
        Ok((Some(ArchiveFormat::Zip), file)) => {
            let archive = match tokio::task::spawn_blocking(move || ZipArchive::new(file))
                .await
                .inspect_err(|err| debug!("Failed to unpack archive (zip open): {err:?}"))
                .map_err(io::Error::from)?
            {
                Ok(archive) => archive,
                // Encrypted, spanned or otherwise malformed zip archives cannot be unpacked
                Err(err) => {
                    debug!("Failed to unpack archive (zip open): {err:?}");
                    return Err(<E as FromCompressionUnsupported>::from());
                }
            };
            if let Err(err) = archive
                .unpack_sandboxed(dest_storage_path, &dest_path, ())
                .await
                .inspect_err(|err| match err.kind() {
                    ErrorKind::InvalidData | ErrorKind::Unsupported | ErrorKind::QuotaExceeded => {
                        debug!("Failed to unpack archive (unpack): {err:?}");
                    }
                    _ => error!("Failed to unpack archive (unpack): {err:?}"),
                })
            {
                // Entries using a compression method or encryption we do not support
                return Err(if err.kind() == ErrorKind::Unsupported {
                    <E as FromCompressionUnsupported>::from()
                } else {
                    <E as From<io::Error>>::from(err)
                });
            }
        }
        Ok(_) => return Err(<E as FromCompressionUnsupported>::from()),
        Err(err) if err.kind() == ErrorKind::UnexpectedEof => {
            return Err(<E as FromCompressionUnsupported>::from());
        }
        Err(err) => {
            match err.kind() {
                ErrorKind::IsADirectory | ErrorKind::NotADirectory | ErrorKind::InvalidData => {
                    debug!("Failed to unpack archive (detect): {err:?}");
                }
                _ => error!("Failed to unpack archive (detect): {err:?}"),
            }
            return Err(<E as From<io::Error>>::from(err));
        }
    }

    let ino = dest_storage
        .metadata(dest_path)
        .await
        .map(|meta| meta.ino());

    if let Ok((inode, parent_inode)) = ino
        .and_then(|ino| parent_ino.map(|parent_ino| (ino, parent_ino)))
        .inspect_err(|err| {
            warn!(
                "Archive unpack was successful, but unable to trigger storage notification: {err:?}"
            );
        })
    {
        let _ = notify.send(StorageNotification::Create {
            parent_inode,
            inode,
        });
    }

    drop(lock);
    Ok(())
}

/// Cancel safe
pub async fn create_archive<
    E: From<io::Error>
        + From<sqlx::Error>
        + FromStorageNotFound
        + FromStorageMutexLocked
        + FromStorageFailure
        + FromCompressionUnsupported
        + Send
        + 'static,
>(
    daemon: &Daemon<impl DaemonExtra>,
    id: StorageIdentifier,
    path: String,
    sources: HashSet<String>,
    exclude: HashSet<String>,
    compression: String,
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
            kind: FileOperationKind::ArchiveCreate,
        },
    )
    .await?;
    let compression: ArchiveCompression = serde_json::from_value(json!({
        "type": compression
    }))
    .map_err(|_err| <E as FromCompressionUnsupported>::from())?;

    // I wish I could use a JoinSet here, but we want to avoid unnecessary allocations and need to
    // check for path errors, before we create the archive.
    let mut sources_processed = Vec::with_capacity(sources.len());
    for source in sources {
        let (src_dir, src_path) = storage_path(id, &storage, source, &tokens).await?;
        let src_storage_path = storage_path_fd_unix(&src_dir).unwrap_or_else(
            || storage_path_base(id, &storage), /* unsafe macOS workarround */
        );
        let is_dir = src_dir.metadata(&src_path).await?.is_dir();
        // Every source keeps its own name inside the archive, otherwise archiving more than one
        // directory would merge their contents together. The storage root has no name, so its
        // contents end up at the archive root.
        let name = src_path.file_name().unwrap_or_default().to_owned();
        sources_processed.push((PathBuf::from(name), src_storage_path, src_path, is_dir));
    }

    let exclude = Arc::new(exclude);

    let (storage, path) = storage_path(id, &storage, path, &tokens).await?;
    tokio::task::spawn(create_archive0::<E>(
        storage,
        path,
        sources_processed,
        exclude,
        compression,
        notify,
    ))
    .await
    .map_err(io::Error::from)??;
    drop(lock);
    Ok(())
}

#[inline(always)]
async fn create_archive0<E: From<io::Error>>(
    storage: Dir,
    path: PathBuf,
    sources: Vec<(PathBuf, PathBuf, PathBuf, bool)>,
    exclude: Arc<HashSet<String>>,
    compression: ArchiveCompression,
    notify: Sender<StorageNotification>,
) -> Result<(), E> {
    let parent_ino = storage_parent_ino(&storage, &path).await;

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
            | ErrorKind::QuotaExceeded => debug!("Failed to create archive (open): {err:?}"),
            _ => error!("Failed to create archive (open): {err:?}"),
        })?;

    let ino = storage.metadata(path).await.map(|meta| meta.ino());

    let mut archive = Builder::new(
        compression
            .create_encoder(file)
            .inspect_err(|err| error!("Failed to create archive (create_encoder): {err:?}"))?,
    );

    for (name, src_storage_path, src_path, is_dir) in sources {
        let result = if is_dir {
            archive
                .append_dir_all_sandboxed(
                    src_storage_path,
                    name,
                    src_path,
                    Arc::clone(&exclude),
                    (),
                    false,
                    false,
                )
                .await
        } else {
            archive
                .append_path_sandboxed(src_storage_path, name, src_path, ())
                .await
        };
        let (archive_return, ()) = result.inspect_err(|err| match err.kind() {
            ErrorKind::QuotaExceeded => debug!("Failed to create archive (append): {err:?}"),
            _ => error!("Failed to create archive (append): {err:?}"),
        })?;
        archive = archive_return;
    }

    tokio::task::spawn_blocking(move || {
        use std::io::Write as _;
        archive.into_inner()?.finish()?.flush()
    })
    .await
    .inspect_err(|err| error!("Failed to create archive (flush): {err:?}"))
    .map_err(io::Error::from)?
    .inspect_err(|err| match err.kind() {
        ErrorKind::QuotaExceeded => debug!("Failed to create archive (flush): {err:?}"),
        _ => error!("Failed to create archive (flush): {err:?}"),
    })?;

    let _ = notify
        .send(StorageNotification::Update {
            parent_inode: parent_ino
                .inspect_err(|err| {
                    warn!(
                        "Archive creation was successful, but unable to trigger storage notification: {err:?}"
                    );
                })
                .ok(),
            inode: ino
                .inspect_err(|err| {
                    warn!(
                        "Archive creation was successful, but unable to trigger storage notification: {err:?}"
                    );
                })
                .ok(),
        })
        .inspect_err(|err| {
            warn!("Archive creation was successful, but unable to trigger storage notification: {err:?}");
        });

    Ok(())
}
