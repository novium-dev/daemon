// SPDX-License-Identifier: AGPL-3.0-only
use crate::ssh::sftp::DaemonSftpSession;
use crate::ssh::sftp::files::{SandboxedPath, close};
use cap_async_std::fs::{OpenOptions, OpenOptionsExt as _};
use daemon_common::activity;
use daemon_common::node::BackendAuthServerPermissions;
use russh_sftp::protocol::*;
use std::collections::HashMap;
use tracing::*;

impl DaemonSftpSession {
    #[expect(
        clippy::unnecessary_wraps,
        reason = "The Result removes boilerplate code"
    )]
    fn success(id: u32) -> Result<Status, StatusCode> {
        Ok(Status {
            id,
            error_message: "Ok".to_owned(),
            status_code: StatusCode::Ok,
            language_tag: "en-US".to_owned(),
        })
    }
}

impl russh_sftp::server::Handler for DaemonSftpSession {
    type Error = StatusCode;

    fn unimplemented(&self) -> Self::Error {
        StatusCode::OpUnsupported
    }

    async fn init(
        &mut self,
        version: u32,
        extensions: HashMap<String, String>,
    ) -> Result<Version, Self::Error> {
        if self.version.is_some() {
            error!("duplicate SSH_FXP_VERSION packet");
            return Err(StatusCode::ConnectionLost);
        }

        self.version = Some(version);

        debug!("version: {:?}, extensions: {:?}", self.version, extensions);
        Ok(Version::new())
    }

    async fn close(&mut self, id: u32, handle: SftpHandle) -> Result<Status, Self::Error> {
        debug!("Close {id} {:?}", handle.as_bytes());
        match self.file_handles.remove(&handle) {
            Some((handle, notify)) => {
                close(handle, notify).await?;
                Self::success(id)
            }
            None => Err(StatusCode::NoSuchFile),
        }
    }

    async fn open(
        &mut self,
        id: u32,
        filename: String,
        pflags: OpenFlags,
        attrs: FileAttributes,
    ) -> Result<Handle, Self::Error> {
        debug!("Open {id} {filename} {}", pflags.bits());

        let mut options = OpenOptions::new();
        let mut options = options
            .read(pflags.intersects(OpenFlags::READ))
            .write(pflags.intersects(OpenFlags::WRITE))
            .append(pflags.intersects(OpenFlags::APPEND))
            .create(pflags.intersects(OpenFlags::CREATE))
            .truncate(pflags.intersects(OpenFlags::TRUNCATE))
            .create_new(pflags.intersects(OpenFlags::EXCLUDE));

        if let Some(mode) = attrs.permissions {
            options = options.mode(mode);
        }

        let writes = pflags.intersects(
            OpenFlags::WRITE | OpenFlags::APPEND | OpenFlags::CREATE | OpenFlags::TRUNCATE,
        );
        let handle = super::files::open(self, filename.clone(), options).await?;
        if writes {
            self.record(&filename, activity::SFTP_WRITE, |event, file| {
                event.with("file", file)
            });
        }
        debug!("Handle: {:?}", handle.as_bytes());
        Ok(Handle { id, handle })
    }

    async fn realpath(&mut self, id: u32, path: String) -> Result<Name, Self::Error> {
        debug!("Realpath {id} {path}");
        super::files::realpath(self, path)
            .await
            .map(|files| Name { id, files })
    }

    async fn opendir(&mut self, id: u32, path: String) -> Result<Handle, Self::Error> {
        debug!("OpenDir {id} {path}");
        let handle = super::files::open(
            self,
            path,
            OpenOptions::new().custom_flags(libc::O_DIRECTORY),
        )
        .await?;
        debug!("Handle: {:?}", handle.as_bytes());
        Ok(Handle { id, handle })
    }

    async fn readdir(&mut self, id: u32, handle: SftpHandle) -> Result<Name, Self::Error> {
        debug!("ReadDir {id} {:?}", handle.as_bytes());
        let (handle, _) = self.handle(&handle, BackendAuthServerPermissions::FILES_READ)?;
        Ok(Name {
            id,
            files: super::files::readdir(handle)?,
        })
    }

    async fn read(
        &mut self,
        id: u32,
        handle: SftpHandle,
        offset: u64,
        len: u32,
    ) -> Result<Data, Self::Error> {
        debug!("Read {id} {:?}", handle.as_bytes());
        let (handle, _) = self.handle(&handle, BackendAuthServerPermissions::FILES_READ)?;
        super::files::read(handle, offset, len)
            .await
            .map(|buf| Data { id, data: buf })
    }

    async fn write(
        &mut self,
        id: u32,
        handle: SftpHandle,
        offset: u64,
        data: Vec<u8>,
    ) -> Result<Status, Self::Error> {
        debug!("Write {} {:?}", id, handle.as_bytes());
        let (handle, _) = self.handle(&handle, BackendAuthServerPermissions::FILES_WRITE)?;
        super::files::write(handle, offset, data).await?;
        Self::success(id)
    }

    async fn fstat(&mut self, id: u32, handle: SftpHandle) -> Result<Attrs, Self::Error> {
        debug!("Fstat {} {:?}", id, handle.as_bytes());
        let (handle, _) = self.handle(&handle, BackendAuthServerPermissions::FILES_READ)?;
        super::files::fstat(handle)
            .await
            .map(|attrs| Attrs { id, attrs })
    }

    async fn fsetstat(
        &mut self,
        id: u32,
        handle: SftpHandle,
        attrs: FileAttributes,
    ) -> Result<Status, Self::Error> {
        debug!("Fsetstat {} {:?}", id, handle.as_bytes());
        let (handle, notify) = self.handle(&handle, BackendAuthServerPermissions::FILES_WRITE)?;
        super::files::fsetstat(handle, attrs.permissions, attrs.size, notify).await?;
        Self::success(id)
    }

    async fn lstat(&mut self, id: u32, path: String) -> Result<Attrs, Self::Error> {
        debug!("Lstat {} {}", id, path);
        let (_, mut handle, _) = super::files::open_handle(
            self,
            path,
            OpenOptions::new().read(true).custom_flags(libc::O_NOFOLLOW),
        )
        .await?;
        super::files::fstat(&mut handle)
            .await
            .map(|attrs| Attrs { id, attrs })
    }

    async fn mkdir(
        &mut self,
        id: u32,
        path: String,
        attrs: FileAttributes,
    ) -> Result<Status, Self::Error> {
        debug!("Mkdir {} {}", id, path);
        let SandboxedPath {
            storage,
            path: sandboxed,
            notify,
        } = self.sandboxed_path(path.clone(), BackendAuthServerPermissions::FILES_WRITE)?;
        super::files::mkdir(storage, sandboxed, attrs.permissions, notify).await?;
        self.record(&path, activity::SFTP_CREATE_DIRECTORY, |event, file| {
            event.with("directory", file)
        });
        Self::success(id)
    }

    async fn stat(&mut self, id: u32, path: String) -> Result<Attrs, Self::Error> {
        debug!("Stat {} {}", id, path);
        let SandboxedPath { storage, path, .. } =
            self.sandboxed_path(path, BackendAuthServerPermissions::FILES_READ)?;
        super::files::stat(storage, path)
            .await
            .map(|attrs| Attrs { id, attrs })
    }

    async fn setstat(
        &mut self,
        id: u32,
        path: String,
        attrs: FileAttributes,
    ) -> Result<Status, Self::Error> {
        debug!("Setstat {} {}", id, path);
        let SandboxedPath {
            storage,
            path,
            notify,
        } = self.sandboxed_path(path, BackendAuthServerPermissions::FILES_WRITE)?;
        super::files::setstat(storage, path, attrs.permissions, attrs.size, notify).await?;
        Self::success(id)
    }

    async fn rename(
        &mut self,
        id: u32,
        oldpath: String,
        newpath: String,
    ) -> Result<Status, Self::Error> {
        debug!("Rename {} {} to {}", id, oldpath, newpath);
        let SandboxedPath {
            storage: from_storage,
            path: from_path,
            notify: from_notify,
        } = self.sandboxed_path(oldpath.clone(), BackendAuthServerPermissions::FILES_WRITE)?;
        let SandboxedPath {
            storage: to_storage,
            path: to_path,
            notify: to_notify,
        } = self.sandboxed_path(newpath.clone(), BackendAuthServerPermissions::FILES_WRITE)?;
        super::files::rename(
            from_storage,
            from_path,
            from_notify,
            to_storage,
            to_path,
            to_notify,
        )
        .await?;
        let to = self.relative_path(&newpath).unwrap_or(newpath);
        self.record(&oldpath, activity::SFTP_RENAME, |event, from| {
            event.with("from", from).with("to", to)
        });
        Self::success(id)
    }

    async fn remove(&mut self, id: u32, filename: String) -> Result<Status, Self::Error> {
        debug!("Remove {} {}", id, filename);
        let SandboxedPath {
            storage,
            path,
            notify,
        } = self.sandboxed_path(filename.clone(), BackendAuthServerPermissions::FILES_WRITE)?;
        super::files::remove(storage, path, notify).await?;
        self.record(&filename, activity::SFTP_DELETE, |event, file| {
            event.with("file", file)
        });
        Self::success(id)
    }

    async fn rmdir(&mut self, id: u32, path: String) -> Result<Status, Self::Error> {
        debug!("rmdir {} {}", id, path);
        let SandboxedPath {
            storage,
            path: sandboxed,
            notify,
        } = self.sandboxed_path(path.clone(), BackendAuthServerPermissions::FILES_WRITE)?;
        super::files::rmdir(storage, sandboxed, notify).await?;
        self.record(&path, activity::SFTP_DELETE, |event, file| {
            event.with("directory", file)
        });
        Self::success(id)
    }

    async fn symlink(
        &mut self,
        id: u32,
        linkpath: String,
        targetpath: String,
    ) -> Result<Status, Self::Error> {
        debug!("Symlink {} {} {}", id, linkpath, targetpath);
        let SandboxedPath {
            storage,
            path,
            notify,
        } = self.sandboxed_path(linkpath.clone(), BackendAuthServerPermissions::FILES_WRITE)?;
        super::files::symlink(storage, path, targetpath.clone(), notify).await?;
        self.record(&linkpath, activity::SFTP_SYMLINK, |event, file| {
            event.with("link", file).with("target", targetpath)
        });
        Self::success(id)
    }

    async fn readlink(&mut self, id: u32, path: String) -> Result<Name, Self::Error> {
        debug!("Readlink {} {}", id, path);
        let SandboxedPath { storage, path, .. } =
            self.sandboxed_path(path, BackendAuthServerPermissions::FILES_READ)?;
        super::files::readlink(storage, path)
            .await
            .map(|filename| Name {
                id,
                files: vec![File {
                    filename,
                    longname: String::new(),
                    attrs: FileAttributes::default(),
                }],
            })
    }
}
