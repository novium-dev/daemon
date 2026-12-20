// SPDX-License-Identifier: AGPL-3.0-only
use crate::storage::StorageIdentifier;
use crate::{Daemon, DaemonExtra, storage};
use async_trait::async_trait;
use daemon_common::activity::{self, ActivityEvent};
use daemon_common::service::FileResponse;
use daemon_common::service::backup::BackupService;
use daemon_common::service::backup::backup_service_error::{
    ServerCreateBackupError, ServerCreateBackupOrderError, ServerDeleteBackupError,
    ServerDownloadBackupError, ServerDownloadBackupUserError, ServerDownloadRealtimeError,
    ServerDownloadRealtimeUserError, ServerListBackupsError, ServerPruneBackupsError,
    ServerRestoreBackupError, ServerUpdateBackupError,
};
use daemon_common::service::backup::{BackupPruneEntry, BackupResponseEntry, BackupRetention};
use daemon_common::user::UserSignature;

#[async_trait]
impl<T: DaemonExtra> BackupService for Daemon<T> {
    async fn server_list_backups(
        &self,
        server_id: u32,
    ) -> Result<Vec<BackupResponseEntry>, ServerListBackupsError> {
        let storage = StorageIdentifier::Primary(server_id);
        storage::backup::list_backups(self, storage).await
    }

    async fn server_create_backup_order(
        &self,
        server_id: u32,
        name: Option<String>,
    ) -> Result<i64, ServerCreateBackupOrderError> {
        let storage = StorageIdentifier::Primary(server_id);
        storage::backup::create_backup_order(self, storage, name).await
    }

    async fn server_create_backup(
        &self,
        server_id: u32,
        backup_storage: String,
        name: Option<String>,
    ) -> Result<i64, ServerCreateBackupError> {
        let storage = StorageIdentifier::Primary(server_id);
        storage::backup::create_backup(self, storage, &backup_storage, name).await
    }

    async fn server_download_backup(
        &self,
        server_id: u32,
        backup_storage: String,
        backup_id: i64,
    ) -> Result<FileResponse, ServerDownloadBackupError> {
        let storage = StorageIdentifier::Primary(server_id);
        storage::backup::backup_to_stream(self, storage, backup_id, &backup_storage).await
    }

    async fn server_download_backup_user(
        &self,
        server_id: u32,
        backup_storage: String,
        backup_id: i64,
        actor: Option<i32>,
        timestamp: i64,
        verify: UserSignature,
    ) -> Result<FileResponse, ServerDownloadBackupUserError> {
        verify.verify_server_backup_download::<ServerDownloadBackupUserError>(
            self.root.user_key.as_ref(),
            timestamp,
            &self.key.id,
            server_id,
            actor,
            &backup_storage,
            backup_id,
        )?;
        let storage = StorageIdentifier::Primary(server_id);
        let response: Result<_, ServerDownloadBackupUserError> =
            storage::backup::backup_to_stream(self, storage, backup_id, &backup_storage).await;
        let response = response?;
        self.record_activity(actor, |actor| {
            ActivityEvent::new(server_id, actor, activity::BACKUP_DOWNLOAD, None)
                .with("storage", backup_storage)
                .with("backup", backup_id.to_string())
        });
        Ok(response)
    }

    async fn server_download_realtime(
        &self,
        server_id: u32,
        compression: String,
    ) -> Result<FileResponse, ServerDownloadRealtimeError> {
        let storage = StorageIdentifier::Primary(server_id);
        storage::backup::stream_realtime(self, storage, compression).await
    }

    async fn server_download_realtime_user(
        &self,
        server_id: u32,
        actor: Option<i32>,
        timestamp: i64,
        verify: UserSignature,
        compression: String,
    ) -> Result<FileResponse, ServerDownloadRealtimeUserError> {
        verify.verify_server_realtime_download::<ServerDownloadRealtimeUserError>(
            self.root.user_key.as_ref(),
            timestamp,
            &self.key.id,
            server_id,
            actor,
            &compression,
        )?;
        let storage = StorageIdentifier::Primary(server_id);
        let response: Result<_, ServerDownloadRealtimeUserError> =
            storage::backup::stream_realtime(self, storage, compression.clone()).await;
        let response = response?;
        self.record_activity(actor, |actor| {
            ActivityEvent::new(server_id, actor, activity::REALTIME_DOWNLOAD, None)
                .with("compression", compression)
        });
        Ok(response)
    }

    async fn server_update_backup(
        &self,
        server_id: u32,
        backup_storage: String,
        backup_id: i64,
        name: Option<String>,
        protected: Option<bool>,
    ) -> Result<(), ServerUpdateBackupError> {
        let storage = StorageIdentifier::Primary(server_id);
        storage::backup::update_backup(self, storage, backup_id, &backup_storage, name, protected)
            .await
    }

    async fn server_prune_backups(
        &self,
        server_id: u32,
        backup_storage: String,
        retention: BackupRetention,
        dry_run: bool,
    ) -> Result<Vec<BackupPruneEntry>, ServerPruneBackupsError> {
        let storage = StorageIdentifier::Primary(server_id);
        storage::backup::prune_backups(self, storage, Some(&backup_storage), retention, dry_run)
            .await
    }

    async fn server_delete_backup(
        &self,
        server_id: u32,
        backup_storage: String,
        backup_id: i64,
    ) -> Result<(), ServerDeleteBackupError> {
        let storage = StorageIdentifier::Primary(server_id);
        storage::backup::delete_backup(self, storage, backup_id, &backup_storage).await
    }

    async fn server_restore_backup(
        &self,
        server_id: u32,
        backup_storage: String,
        backup_id: i64,
    ) -> Result<(), ServerRestoreBackupError> {
        let storage = StorageIdentifier::Primary(server_id);
        storage::backup::restore_backup(self, storage, backup_id, &backup_storage).await
    }
}
