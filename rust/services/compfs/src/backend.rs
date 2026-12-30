// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::io::Cursor;
use std::path::Path;
use std::sync::Arc;

use compio::dispatcher::Dispatcher;
use compio::fs::OpenOptions;

use super::COMPFS_SCHEME;
use super::config::CompfsConfig;
#[cfg(windows)]
use super::core::has_file_ancestor;
use super::core::{CompfsCore, ensure_parent_dir, refine_path_error};
use super::deleter::CompfsDeleter;
use super::reader::*;
use opendal_core::raw::*;
use opendal_core::*;

/// [`compio`]-based file system support.
#[derive(Debug, Default)]
pub struct CompfsBuilder {
    pub(super) config: CompfsConfig,
}

impl CompfsBuilder {
    /// Set root for Compfs
    pub fn root(mut self, root: &str) -> Self {
        self.config.root = if root.is_empty() {
            None
        } else {
            Some(root.to_string())
        };

        self
    }
}

impl Builder for CompfsBuilder {
    type Config = CompfsConfig;

    fn build(self) -> Result<impl Service> {
        let root = match self.config.root {
            Some(root) => Ok(root),
            None => Err(Error::new(
                ErrorKind::ConfigInvalid,
                "root is not specified",
            )),
        }?;

        // If root dir does not exist, we must create it.
        if let Err(e) = std::fs::metadata(&root)
            && e.kind() == std::io::ErrorKind::NotFound
        {
            std::fs::create_dir_all(&root).map_err(|e| {
                Error::new(ErrorKind::Unexpected, "create root dir failed")
                    .with_operation("Builder::build")
                    .with_context("root", root.as_str())
                    .set_source(e)
            })?;
        }

        let dispatcher = Dispatcher::new().map_err(|_| {
            Error::new(
                ErrorKind::Unexpected,
                "failed to initiate compio dispatcher",
            )
        })?;
        let core = CompfsCore {
            info: ServiceInfo::new(COMPFS_SCHEME, &root, ""),
            capability: Capability::new()
                .with_stat(true)
                .with_read(true)
                .with_write(true)
                .with_write_can_empty(true)
                .with_write_can_multi(true)
                .with_create_dir(true)
                .with_delete(true)
                .with_delete_with_recursive(true)
                .with_list(true)
                .with_copy(true)
                .with_rename(true)
                .with_rename_with_if_not_exists(cfg!(target_os = "linux")),
            root: root.into(),
            dispatcher,
            buf_pool: oio::PooledBuf::new(16),
        };
        Ok(CompfsBackend {
            core: Arc::new(core),
        })
    }
}

#[derive(Clone, Debug)]
pub struct CompfsBackend {
    pub(crate) core: Arc<CompfsCore>,
}

impl Service for CompfsBackend {
    type Reader = oio::PositionReader<CompfsReader>;
    type Writer = CompfsLazyWriter;
    type Lister = CompfsLazyLister;
    type Deleter = oio::OneShotDeleter<CompfsDeleter>;
    type Copier = oio::OneShotCopier;
    type Composer = ();

    fn info(&self) -> ServiceInfo {
        self.core.info.clone()
    }

    fn capability(&self) -> Capability {
        self.core.capability
    }

    fn hints(&self) -> Hints {
        Hints::new().with_shared(true).with_dir_stat(true)
    }

    async fn create_dir(
        &self,
        _ctx: &OperationContext,
        path: &str,
        _: OpCreateDir,
    ) -> Result<RpCreateDir> {
        let path = self.core.prepare_path(path)?;

        self.core
            .dispatch(move || async move {
                if let Err(err) = compio::fs::create_dir_all(&path).await {
                    #[cfg(windows)]
                    if matches!(
                        err.kind(),
                        std::io::ErrorKind::NotFound | std::io::ErrorKind::AlreadyExists
                    ) && has_file_ancestor(&path).await
                    {
                        return Err(Error::new(
                            ErrorKind::NotADirectory,
                            "parent is not a directory",
                        )
                        .set_source(err));
                    }
                    return Err(new_std_io_error(err));
                }
                Ok(())
            })
            .await??;

        Ok(RpCreateDir::default())
    }

    async fn stat(&self, _ctx: &OperationContext, path: &str, _: OpStat) -> Result<RpStat> {
        let path = self.core.prepare_path(path)?;
        let meta = self
            .core
            .dispatch(move || async move {
                match compio::fs::metadata(&path).await {
                    Ok(meta) => Ok(meta),
                    Err(err) => {
                        #[cfg(windows)]
                        if err.kind() == std::io::ErrorKind::NotFound
                            && has_file_ancestor(&path).await
                        {
                            return Err(Error::new(
                                ErrorKind::NotADirectory,
                                "parent is not a directory",
                            )
                            .set_source(err));
                        }
                        Err(new_std_io_error(err))
                    }
                }
            })
            .await??;
        let ty = meta.file_type();
        let mode = if ty.is_dir() {
            EntryMode::DIR
        } else if ty.is_file() {
            EntryMode::FILE
        } else {
            EntryMode::Unknown
        };
        let last_mod = Timestamp::try_from(meta.modified().map_err(new_std_io_error)?)
            .map_err(new_timestamp_error)?;
        let mut ret = match mode {
            EntryMode::FILE => MetadataBuilder::file(meta.len()),
            EntryMode::DIR => MetadataBuilder::dir(),
            EntryMode::Unknown => MetadataBuilder::unknown(),
        };
        ret.last_modified(last_mod);
        Ok(RpStat::new(ret.build()))
    }

    fn delete(&self, _ctx: &OperationContext) -> Result<Self::Deleter> {
        Ok(oio::OneShotDeleter::new(CompfsDeleter::new(
            self.core.clone(),
        )))
    }

    fn copy(
        &self,
        _ctx: &OperationContext,
        from: &str,
        to: &str,
        _: OpCopy,
    ) -> Result<Self::Copier> {
        let core = self.core.clone();
        let from = self.core.prepare_path(from)?;
        let to = self.core.prepare_path(to)?;

        Ok(oio::OneShotCopier::new(async move {
            let (from_meta, to_meta) = core
                .exec({
                    let from = from.clone();
                    let to = to.clone();
                    move || async move {
                        let from_meta = match compio::fs::metadata(&from).await {
                            Ok(meta) => meta,
                            Err(err) => return Err(refine_path_error(err, &from).await),
                        };
                        if from_meta.is_dir() {
                            return Ok((from_meta, None));
                        }
                        let to_meta = match compio::fs::metadata(&to).await {
                            Ok(meta) => Some(meta),
                            Err(err) => {
                                let err = refine_path_error(err, &to).await;
                                if err.kind() == std::io::ErrorKind::NotFound {
                                    None
                                } else {
                                    return Err(err);
                                }
                            }
                        };
                        Ok((from_meta, to_meta))
                    }
                })
                .await?;
            if from_meta.is_dir() {
                return Err(Error::new(
                    ErrorKind::IsADirectory,
                    "copy source is a directory",
                ));
            }
            if let Some(to_meta) = to_meta {
                if to_meta.is_dir() {
                    return Err(Error::new(
                        ErrorKind::IsADirectory,
                        "copy target is a directory",
                    ));
                }
                if is_same_file(&core, &from, &from_meta, &to, &to_meta).await? {
                    return Err(Error::new(
                        ErrorKind::IsSameFile,
                        "copy source and destination refer to the same file",
                    ));
                }
            }

            core.exec(move || async move {
                let from_file = match OpenOptions::new().read(true).open(&from).await {
                    Ok(file) => file,
                    Err(err) => return Err(refine_path_error(err, &from).await),
                };
                ensure_parent_dir(&to).await?;
                let to_file = match OpenOptions::new()
                    .write(true)
                    .create(true)
                    .truncate(true)
                    .open(&to)
                    .await
                {
                    Ok(file) => file,
                    Err(err) => return Err(refine_path_error(err, &to).await),
                };

                let (mut from, mut to) = (Cursor::new(from_file), Cursor::new(to_file));
                let size = compio::io::copy(&mut from, &mut to).await?;

                let metadata = MetadataBuilder::file(size);
                Ok(metadata.build())
            })
            .await
        }))
    }

    async fn rename(
        &self,
        _ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        #[cfg(not(target_os = "linux"))]
        if args.if_not_exists() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "Conditional rename is only supported on Linux",
            ));
        }

        let from = self.core.prepare_path(from)?;
        let to = self.core.prepare_path(to)?;

        #[cfg(target_os = "linux")]
        if args.if_not_exists() {
            use rustix::fs::{CWD, RenameFlags, renameat_with};

            self.core
                .exec_blocking(move || {
                    std::fs::metadata(&from).map_err(parse_conditional_rename_path_error)?;
                    if let Some(parent) = to.parent()
                        && let Err(err) = std::fs::create_dir_all(parent)
                    {
                        let err = if err.kind() == std::io::ErrorKind::AlreadyExists
                            && std::fs::metadata(parent).is_ok_and(|meta| !meta.is_dir())
                        {
                            std::io::Error::new(std::io::ErrorKind::NotADirectory, err)
                        } else {
                            err
                        };
                        return Err(parse_conditional_rename_path_error(err));
                    }
                    renameat_with(CWD, &from, CWD, &to, RenameFlags::NOREPLACE)
                        .map_err(parse_conditional_rename_error)
                })
                .await??;

            return Ok(RpRename::default());
        }

        self.core
            .exec(move || async move {
                if let Err(err) = compio::fs::metadata(&from).await {
                    return Err(refine_path_error(err, &from).await);
                }
                ensure_parent_dir(&to).await?;
                if let Err(err) = compio::fs::rename(&from, &to).await {
                    return Err(refine_path_error(err, &to).await);
                }
                Ok(())
            })
            .await?;

        Ok(RpRename::default())
    }
    fn read(&self, _ctx: &OperationContext, path: &str, _: OpRead) -> Result<Self::Reader> {
        Ok(oio::PositionReader::new(CompfsReader::new(
            self.core.clone(),
            self.core.prepare_path(path)?,
        )))
    }

    fn write(&self, _ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        Ok(CompfsLazyWriter::new(
            self.core.clone(),
            self.core.prepare_path(path)?,
            args,
        ))
    }

    fn list(&self, _ctx: &OperationContext, path: &str, _: OpList) -> Result<Self::Lister> {
        Ok(CompfsLazyLister::new(
            self.core.clone(),
            self.core.prepare_path(path)?,
        ))
    }

    async fn presign(
        &self,
        _ctx: &OperationContext,
        _path: &str,
        _args: OpPresign,
    ) -> Result<RpPresign> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }
}

async fn is_same_file(
    core: &CompfsCore,
    from: &Path,
    from_meta: &compio::fs::Metadata,
    to: &Path,
    to_meta: &compio::fs::Metadata,
) -> Result<bool> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let _ = (core, from, to);
        Ok(from_meta.dev() == to_meta.dev() && from_meta.ino() == to_meta.ino())
    }
    #[cfg(windows)]
    {
        let _ = (from_meta, to_meta);
        let from = from.to_path_buf();
        let to = to.to_path_buf();
        core.exec_blocking(move || windows_is_same_file(&from, &to))
            .await
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (from_meta, to_meta);
        let from = from.to_path_buf();
        let to = to.to_path_buf();
        core.exec_blocking(move || {
            matches!(
                (std::fs::canonicalize(from), std::fs::canonicalize(to)),
                (Ok(from_canon), Ok(to_canon)) if from_canon == to_canon
            )
        })
        .await
    }
}

#[cfg(windows)]
fn windows_file_identity_from_raw(
    volume_serial_number: u64,
    file_id: [u8; 16],
) -> Option<(u64, [u8; 16])> {
    // Reject zero volume serials or zero 128-bit file IDs so filesystems without
    // stable file identities fall back to canonical path comparison instead of
    // falsely matching distinct files.
    (volume_serial_number != 0 && file_id != [0u8; 16]).then_some((volume_serial_number, file_id))
}

#[cfg(windows)]
fn windows_file_identity(file: &std::fs::File) -> Option<(u64, [u8; 16])> {
    use std::ffi::c_void;
    use std::mem::{MaybeUninit, size_of};
    use std::os::windows::io::AsRawHandle;

    // `FILE_INFO_BY_HANDLE_CLASS::FileIdInfo` (18) returns the 64-bit volume
    // serial number and full 128-bit file ID, avoiding 64-bit index collisions
    // on ReFS.
    const FILE_ID_INFO_CLASS: i32 = 18;

    #[repr(C)]
    struct FileIdInfo {
        volume_serial_number: u64,
        file_id: [u8; 16],
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetFileInformationByHandleEx(
            h_file: *mut c_void,
            file_information_class: i32,
            lp_file_information: *mut c_void,
            dw_buffer_size: u32,
        ) -> i32;
    }

    let mut info = MaybeUninit::<FileIdInfo>::zeroed();
    // SAFETY: `file` holds a valid open handle and `info` points to writable
    // memory matching Win32 `FILE_ID_INFO` (24 bytes).
    let ok = unsafe {
        GetFileInformationByHandleEx(
            file.as_raw_handle(),
            FILE_ID_INFO_CLASS,
            info.as_mut_ptr().cast(),
            size_of::<FileIdInfo>() as u32,
        )
    };
    if ok == 0 {
        return None;
    }
    // SAFETY: `GetFileInformationByHandleEx` succeeded and initialized `info`.
    let info = unsafe { info.assume_init() };
    windows_file_identity_from_raw(info.volume_serial_number, info.file_id)
}

#[cfg(windows)]
fn windows_is_same_file(from: &Path, to: &Path) -> bool {
    // Keep both handles open simultaneously so Windows cannot reuse a file ID
    // between queries.
    if let (Ok(from_file), Ok(to_file)) = (std::fs::File::open(from), std::fs::File::open(to))
        && let (Some(from_id), Some(to_id)) = (
            windows_file_identity(&from_file),
            windows_file_identity(&to_file),
        )
    {
        return from_id == to_id;
    }

    matches!(
        (std::fs::canonicalize(from), std::fs::canonicalize(to)),
        (Ok(from_canon), Ok(to_canon)) if from_canon == to_canon
    )
}

#[cfg(target_os = "linux")]
fn parse_conditional_rename_path_error(err: std::io::Error) -> Error {
    let kind = match err.kind() {
        std::io::ErrorKind::IsADirectory => ErrorKind::IsADirectory,
        std::io::ErrorKind::NotADirectory => ErrorKind::NotADirectory,
        _ => return new_std_io_error(err),
    };
    Error::new(kind, err.kind().to_string()).set_source(err)
}

#[cfg(target_os = "linux")]
fn parse_conditional_rename_error(err: rustix::io::Errno) -> Error {
    use rustix::io::Errno;

    match err {
        Errno::EXIST => Error::new(
            ErrorKind::ConditionNotMatch,
            "The destination already exists",
        )
        .set_source(std::io::Error::from(err)),
        Errno::NOSYS | Errno::INVAL | Errno::OPNOTSUPP => Error::new(
            ErrorKind::Unsupported,
            "The kernel or filesystem does not support conditional rename",
        )
        .set_source(err),
        _ => parse_conditional_rename_path_error(err.into()),
    }
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use std::time::Duration;

    use super::*;

    #[cfg(unix)]
    #[tokio::test]
    async fn test_copy_same_file_alias_preserves_data() {
        tokio::time::timeout(Duration::from_secs(30), async {
            let temp_dir = tempfile::tempdir().unwrap();
            let root = temp_dir.path();
            std::fs::write(root.join("real.txt"), b"important data").unwrap();
            std::os::unix::fs::symlink("real.txt", root.join("link.txt")).unwrap();
            std::fs::hard_link(root.join("real.txt"), root.join("hard.txt")).unwrap();
            std::fs::create_dir(root.join("nested")).unwrap();
            std::os::unix::fs::symlink("../real.txt", root.join("nested/link.txt")).unwrap();

            let op = Operator::new(CompfsBuilder::default().root(root.to_str().unwrap())).unwrap();

            for (from, to) in [
                ("real.txt", "link.txt"),
                ("link.txt", "real.txt"),
                ("real.txt", "hard.txt"),
                ("hard.txt", "real.txt"),
                ("link.txt", "hard.txt"),
                ("real.txt", "nested/link.txt"),
            ] {
                let err = op.copy(from, to).await.unwrap_err();
                assert_eq!(err.kind(), ErrorKind::IsSameFile, "{from} -> {to}: {err:?}");
                assert!(!err.is_temporary(), "{from} -> {to}: {err:?}");
                assert_eq!(
                    std::fs::read(root.join("real.txt")).unwrap(),
                    b"important data",
                    "{from} -> {to} must preserve data"
                );
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_copy_hard_link_alias_preserves_data() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        std::fs::write(root.join("real.txt"), b"important data").unwrap();
        std::fs::hard_link(root.join("real.txt"), root.join("hard.txt")).unwrap();
        std::fs::create_dir(root.join("nested")).unwrap();
        std::fs::hard_link(root.join("real.txt"), root.join("nested/hard.txt")).unwrap();

        let op = Operator::new(CompfsBuilder::default().root(root.to_str().unwrap())).unwrap();

        for (from, to) in [
            ("real.txt", "hard.txt"),
            ("hard.txt", "real.txt"),
            ("real.txt", "nested/hard.txt"),
            ("nested/hard.txt", "hard.txt"),
        ] {
            let err = op.copy(from, to).await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::IsSameFile, "{from} -> {to}: {err:?}");
            assert!(!err.is_temporary(), "{from} -> {to}: {err:?}");
            assert_eq!(
                std::fs::read(root.join("real.txt")).unwrap(),
                b"important data",
                "{from} -> {to} must preserve data"
            );
        }

        // Copying to a distinct existing file must still overwrite it.
        std::fs::write(root.join("distinct.txt"), b"stale").unwrap();
        op.copy("real.txt", "distinct.txt").await.unwrap();
        assert_eq!(
            std::fs::read(root.join("distinct.txt")).unwrap(),
            b"important data"
        );
    }

    #[cfg(windows)]
    #[test]
    fn test_windows_file_identity_from_raw_rejects_zero_components() {
        assert_eq!(windows_file_identity_from_raw(0, [1u8; 16]), None);
        assert_eq!(windows_file_identity_from_raw(42, [0u8; 16]), None);
        assert_eq!(
            windows_file_identity_from_raw(42, [1u8; 16]),
            Some((42, [1u8; 16]))
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_conditional_rename_errno_mapping() {
        use rustix::io::Errno;

        for (errno, kind) in [
            (Errno::EXIST, ErrorKind::ConditionNotMatch),
            (Errno::NOSYS, ErrorKind::Unsupported),
            (Errno::INVAL, ErrorKind::Unsupported),
            (Errno::OPNOTSUPP, ErrorKind::Unsupported),
            (Errno::NOENT, ErrorKind::NotFound),
            (Errno::NOTDIR, ErrorKind::NotADirectory),
            (Errno::ISDIR, ErrorKind::IsADirectory),
        ] {
            let err = parse_conditional_rename_error(errno);
            assert_eq!(err.kind(), kind, "{errno:?}");
            assert!(!err.is_temporary(), "{err:?}");
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn test_conditional_rename_rejects_file_as_parent() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        std::fs::write(root.join("source"), b"source contents").unwrap();
        std::fs::write(root.join("file"), b"parent contents").unwrap();
        let op = Operator::new(CompfsBuilder::default().root(root.to_str().unwrap())).unwrap();

        for (from, to) in [
            ("file/child", "target"),
            ("source", "file/child"),
            ("source", "file/dir/child"),
        ] {
            let err = op
                .rename_with(from, to)
                .if_not_exists(true)
                .await
                .unwrap_err();
            assert_eq!(
                err.kind(),
                ErrorKind::NotADirectory,
                "{from} -> {to}: {err:?}"
            );
            assert!(!err.is_temporary(), "{err:?}");
        }

        assert_eq!(
            std::fs::read(root.join("source")).unwrap(),
            b"source contents"
        );
        assert_eq!(
            std::fs::read(root.join("file")).unwrap(),
            b"parent contents"
        );
    }

    #[tokio::test]
    async fn test_copy_directory_source_preserves_destination() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        std::fs::create_dir(root.join("dir")).unwrap();
        std::fs::write(root.join("dir/child"), b"source contents").unwrap();
        std::fs::write(root.join("dst"), b"destination contents").unwrap();
        let op = Operator::new(CompfsBuilder::default().root(root.to_str().unwrap())).unwrap();

        let err = op.copy("dir", "dst").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::IsADirectory, "{err:?}");
        assert_eq!(
            std::fs::read(root.join("dst")).unwrap(),
            b"destination contents"
        );
    }

    #[tokio::test]
    async fn test_copy_directory_source_does_not_create_destination() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        std::fs::create_dir(root.join("dir")).unwrap();
        let op = Operator::new(CompfsBuilder::default().root(root.to_str().unwrap())).unwrap();

        let err = op.copy("dir", "new_dir/missing").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::IsADirectory, "{err:?}");
        assert!(!root.join("new_dir").exists());
    }

    #[tokio::test]
    async fn test_rename_missing_source_does_not_create_destination_parent() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        let op = Operator::new(CompfsBuilder::default().root(root.to_str().unwrap())).unwrap();

        let err = op.rename("missing", "ghost/dir/dst").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotFound, "{err:?}");
        assert!(!root.join("ghost").exists());
    }

    #[tokio::test]
    async fn test_copy_target_dir_and_file_ancestor_errors() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        std::fs::write(root.join("src"), b"source contents").unwrap();
        std::fs::write(root.join("file"), b"file contents").unwrap();
        std::fs::create_dir(root.join("dir")).unwrap();
        std::fs::write(root.join("dir/child"), b"keep").unwrap();
        let op = Operator::new(CompfsBuilder::default().root(root.to_str().unwrap())).unwrap();

        let err = op.copy("src", "dir").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::IsADirectory, "{err:?}");
        assert!(!err.is_temporary(), "{err:?}");
        assert_eq!(std::fs::read(root.join("dir/child")).unwrap(), b"keep");

        for (from, to) in [
            ("file/child", "dst"),
            ("src", "file/dst"),
            ("src", "file/dir/dst"),
        ] {
            let err = op.copy(from, to).await.unwrap_err();
            assert_eq!(
                err.kind(),
                ErrorKind::NotADirectory,
                "{from} -> {to}: {err:?}"
            );
            assert!(!err.is_temporary(), "{from} -> {to}: {err:?}");
        }
        assert_eq!(std::fs::read(root.join("file")).unwrap(), b"file contents");
    }

    #[tokio::test]
    async fn test_rename_target_dir_and_file_ancestor_errors() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        std::fs::write(root.join("src"), b"source contents").unwrap();
        std::fs::write(root.join("file"), b"file contents").unwrap();
        std::fs::create_dir(root.join("dir")).unwrap();
        std::fs::write(root.join("dir/child"), b"keep").unwrap();
        let op = Operator::new(CompfsBuilder::default().root(root.to_str().unwrap())).unwrap();

        let err = op.rename("src", "dir").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::IsADirectory, "{err:?}");
        assert!(!err.is_temporary(), "{err:?}");
        assert_eq!(std::fs::read(root.join("src")).unwrap(), b"source contents");
        assert_eq!(std::fs::read(root.join("dir/child")).unwrap(), b"keep");

        for (from, to) in [
            ("file/child", "dst"),
            ("src", "file/dst"),
            ("src", "file/dir/dst"),
        ] {
            let err = op.rename(from, to).await.unwrap_err();
            assert_eq!(
                err.kind(),
                ErrorKind::NotADirectory,
                "{from} -> {to}: {err:?}"
            );
            assert!(!err.is_temporary(), "{from} -> {to}: {err:?}");
        }
        assert_eq!(std::fs::read(root.join("src")).unwrap(), b"source contents");
        assert_eq!(std::fs::read(root.join("file")).unwrap(), b"file contents");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn test_conditional_rename_missing_source_does_not_create_destination_parent() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        std::fs::write(root.join("file"), b"file contents").unwrap();
        let op = Operator::new(CompfsBuilder::default().root(root.to_str().unwrap())).unwrap();

        let err = op
            .rename_with("missing", "ghost/dir/dst")
            .if_not_exists(true)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotFound, "{err:?}");
        assert!(!root.join("ghost").exists());

        let err = op
            .rename_with("missing", "file/target")
            .if_not_exists(true)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotFound, "{err:?}");
        assert_eq!(std::fs::read(root.join("file")).unwrap(), b"file contents");
    }

    #[tokio::test]
    async fn test_create_dir_and_stat_file_ancestor_errors() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        std::fs::write(root.join("file"), b"file contents").unwrap();
        let op = Operator::new(CompfsBuilder::default().root(root.to_str().unwrap())).unwrap();

        for dir in ["file/sub/", "file/a/b/"] {
            let err = op.create_dir(dir).await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::NotADirectory, "{dir}: {err:?}");
            assert!(!err.is_temporary(), "{dir}: {err:?}");
            #[cfg(windows)]
            {
                use std::error::Error as _;
                let source = err
                    .source()
                    .and_then(|s| s.downcast_ref::<std::io::Error>())
                    .expect("original OS error should be preserved as direct source");
                assert!(source.raw_os_error().is_some(), "{dir}: {source:?}");
            }
        }

        let err = op.create_dir("file/").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::AlreadyExists, "{err:?}");
        assert!(!err.is_temporary(), "{err:?}");

        let err = op.stat("file/child").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotADirectory, "{err:?}");
        assert!(!err.is_temporary(), "{err:?}");
        #[cfg(windows)]
        {
            use std::error::Error as _;
            let source = err
                .source()
                .and_then(|s| s.downcast_ref::<std::io::Error>())
                .expect("original OS error should be preserved as direct source");
            assert!(source.raw_os_error().is_some(), "{source:?}");
        }

        let err = op.exists("file/child").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotADirectory, "{err:?}");
        assert!(!err.is_temporary(), "{err:?}");

        let err = op.stat("missing/child").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotFound, "{err:?}");
        assert!(!err.is_temporary(), "{err:?}");
        assert!(!op.exists("missing/child").await.unwrap());

        assert_eq!(std::fs::read(root.join("file")).unwrap(), b"file contents");
    }
}
