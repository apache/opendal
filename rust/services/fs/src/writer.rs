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

#[cfg(unix)]
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Buf;
#[cfg(target_os = "linux")]
use bytes::Bytes;
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

use super::core::{
    ErrorContext, FsCore, parse_error, parse_rename_error, publish_staged_file, refine_path_error,
};
#[cfg(target_os = "linux")]
use super::direct_io::DirectIoAlignment;
use opendal_core::raw::*;
use opendal_core::*;

/// Most filesystems limit a file name to 255 bytes, and a staged file name ends
/// with a dot and 8 random characters.
const MAX_STAGED_BASE_NAME_LENGTH: usize = 255 - 9;

enum FsLazyState {
    Append(FsWriter<Option<tokio::fs::File>>),
    Position {
        writer: oio::PositionWriter<FsWriter<Arc<PositionFile>>>,
        file: Arc<PositionFile>,
        temp_path: Option<PathBuf>,
        #[cfg(target_os = "linux")]
        direct_buffer: Option<DirectWriteBuffer>,
    },
}

pub struct FsLazyWriter {
    core: Arc<FsCore>,
    executor: Executor,
    path: String,
    op: OpWrite,
    inner: Option<FsLazyState>,
}

impl FsLazyWriter {
    pub(super) fn new(core: Arc<FsCore>, executor: Executor, path: &str, op: OpWrite) -> Self {
        Self {
            core,
            executor,
            path: path.to_string(),
            op,
            inner: None,
        }
    }

    async fn open(&mut self) -> Result<()> {
        if self.inner.is_some() {
            return Ok(());
        }

        if self.op.append() {
            let writer = FsWriter::create_append(&self.core, &self.path, &self.op).await?;
            self.inner = Some(FsLazyState::Append(writer));
        } else {
            let writer = FsWriter::create(&self.core, &self.path, &self.op).await?;
            let file = writer.f.clone();
            let temp_path = writer.temp_path.clone();
            #[cfg(target_os = "linux")]
            let direct_buffer = writer.direct_io.map(|alignment| DirectWriteBuffer {
                offset_align: alignment.offset_align,
                tail: Bytes::new(),
                tail_started: false,
            });
            self.inner = Some(FsLazyState::Position {
                writer: oio::PositionWriter::new(
                    self.executor.clone(),
                    writer,
                    self.op.concurrent(),
                ),
                file,
                temp_path,
                #[cfg(target_os = "linux")]
                direct_buffer,
            });
        }
        Ok(())
    }
}

impl oio::Write for FsLazyWriter {
    async fn write(&mut self, bs: Buffer) -> Result<()> {
        self.open().await?;
        match self.inner.as_mut().expect("writer must be initialized") {
            FsLazyState::Append(writer) => writer.write(bs).await,
            FsLazyState::Position {
                writer,
                file,
                temp_path,
                #[cfg(target_os = "linux")]
                direct_buffer,
            } => {
                // Check earlier sync failures before accepting any more bytes.
                if let Err(err) = file.drain_pending_sync().await {
                    return Err(
                        cleanup_staged_file_on_permanent_error(temp_path.as_deref(), err).await,
                    );
                }
                #[cfg(target_os = "linux")]
                if let Some(direct) = direct_buffer {
                    return direct.write(writer, bs).await;
                }
                writer.write(bs).await
            }
        }
    }

    async fn write_source(
        &mut self,
        reader: Arc<dyn oio::ReadDyn>,
        range: Range<u64>,
    ) -> Result<()> {
        if range.start > range.end {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "inverted write source range",
            ));
        }
        // Raw callers must not bypass the factory's reader input checks.
        if self.op.source().is_none() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "filesystem writer was not configured for reader input",
            ));
        }

        self.open().await?;
        let FsLazyState::Position {
            writer,
            file,
            temp_path,
            ..
        } = self.inner.as_mut().expect("writer must be initialized")
        else {
            unreachable!("reader input cannot append");
        };
        if let Err(err) = file.drain_pending_sync().await {
            return Err(cleanup_staged_file_on_permanent_error(temp_path.as_deref(), err).await);
        }
        writer.write_source(reader, range).await
    }

    async fn close(&mut self) -> Result<Metadata> {
        self.open().await?;
        match self.inner.as_mut().expect("writer must be initialized") {
            FsLazyState::Append(writer) => writer.close().await,
            FsLazyState::Position {
                writer,
                file,
                temp_path,
                #[cfg(target_os = "linux")]
                direct_buffer,
            } => {
                if let Err(err) = file.drain_pending_sync().await {
                    return Err(
                        cleanup_staged_file_on_permanent_error(temp_path.as_deref(), err).await,
                    );
                }
                #[cfg(target_os = "linux")]
                if let Some(direct) = direct_buffer
                    && !direct.tail.is_empty()
                {
                    // PositionWriter waits for all write tasks before closing with the
                    // logical byte count, while write_all_at pads the aligned tail.
                    direct.tail_started = true;
                    writer.write(direct.tail.clone().into()).await?;
                    direct.tail = Bytes::new();
                }
                writer.close().await
            }
        }
    }

    async fn abort(&mut self) -> Result<()> {
        if let Some(inner) = &mut self.inner {
            match inner {
                FsLazyState::Append(writer) => writer.abort().await?,
                FsLazyState::Position {
                    writer,
                    #[cfg(target_os = "linux")]
                    direct_buffer,
                    ..
                } => {
                    writer.abort().await?;
                    #[cfg(target_os = "linux")]
                    if let Some(direct) = direct_buffer {
                        direct.tail = Bytes::new();
                        direct.tail_started = false;
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(target_os = "linux")]
struct DirectWriteBuffer {
    offset_align: usize,
    tail: Bytes,
    /// A cancelled close can leave a padded write in flight. Retain the tail
    /// for replay at the same offset and reject new writes once flushing starts.
    tail_started: bool,
}

#[cfg(target_os = "linux")]
impl DirectWriteBuffer {
    async fn write(
        &mut self,
        writer: &mut oio::PositionWriter<FsWriter<Arc<PositionFile>>>,
        bs: Buffer,
    ) -> Result<()> {
        if self.tail_started {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "direct_io writer cannot accept writes after starting an unaligned tail during close",
            ));
        }
        if bs.is_empty() {
            return Ok(());
        }
        let mut pending: Buffer = if self.tail.is_empty() {
            bs
        } else {
            std::iter::once(self.tail.clone()).chain(bs).collect()
        };
        let aligned_len = pending.len() / self.offset_align * self.offset_align;
        if aligned_len > 0 {
            oio::Write::write(writer, pending.split_to(aligned_len)).await?;
        }
        // Own the small tail without retaining the caller's larger allocations.
        self.tail = pending.to_vec().into();
        Ok(())
    }
}

enum SyncState {
    Idle,
    InFlight(JoinHandle<std::io::Result<()>>),
    /// A previous `sync_all` failed with a non-retryable error.
    ///
    /// Linux reports writeback errors only once per open file description, so a
    /// subsequent `sync_all` could succeed after data loss. Keep refusing close
    /// rather than publishing damaged data.
    Failed(String),
}

#[cfg(target_os = "linux")]
enum SetLenState {
    Idle,
    InFlight(JoinHandle<Result<()>>),
}

struct PositionFile {
    file: Arc<File>,
    /// Fast-path flag indicating an in-flight or permanently failed `sync_all`.
    sync_dirty: AtomicBool,
    sync_state: Mutex<SyncState>,
    #[cfg(target_os = "linux")]
    set_len_state: Mutex<SetLenState>,
    /// Serializes `set_len` and `sync_all` against in-flight `spawn_blocking`
    /// positional writes (including ones detached by a cancelled `write`/`close`)
    /// while still allowing concurrent positional writes via shared read locks.
    write_lock: Arc<tokio::sync::RwLock<()>>,
}

impl PositionFile {
    fn new(file: File) -> Self {
        Self {
            file: Arc::new(file),
            sync_dirty: AtomicBool::new(false),
            sync_state: Mutex::new(SyncState::Idle),
            #[cfg(target_os = "linux")]
            set_len_state: Mutex::new(SetLenState::Idle),
            write_lock: Arc::new(tokio::sync::RwLock::new(())),
        }
    }

    async fn drain_pending_sync(&self) -> Result<()> {
        if !self.sync_dirty.load(Ordering::Acquire) {
            return Ok(());
        }

        let mut state = self.sync_state.lock().await;
        match &mut *state {
            SyncState::Failed(message) => Err(Error::new(ErrorKind::Unexpected, message.clone())),
            SyncState::InFlight(handle) => {
                let res = handle.await;
                finish_sync(&self.sync_dirty, &mut state, res)
            }
            SyncState::Idle => Ok(()),
        }
    }

    async fn sync_all_with(
        &self,
        op: impl FnOnce(&File) -> std::io::Result<()> + Send + 'static,
    ) -> Result<()> {
        let mut state = self.sync_state.lock().await;
        match &mut *state {
            SyncState::Failed(message) => {
                return Err(Error::new(ErrorKind::Unexpected, message.clone()));
            }
            SyncState::InFlight(handle) => {
                // Observe the retained result before issuing a fresh sync so a
                // cancelled writeback error is never lost while subsequent
                // writes still get flushed.
                let res = handle.await;
                finish_sync(&self.sync_dirty, &mut state, res)?;
            }
            SyncState::Idle => {}
        }

        // Wait for every spawned positional write (including any detached by a
        // cancelled write/close) before syncing and publishing, and hold the
        // exclusive lock until sync completes.
        let write_guard = self.write_lock.clone().write_owned().await;
        self.sync_dirty.store(true, Ordering::Release);
        let f = self.file.clone();
        let handle = tokio::task::spawn_blocking(move || {
            let _guard = write_guard;
            op(&f)
        });
        *state = SyncState::InFlight(handle);
        let SyncState::InFlight(handle) = &mut *state else {
            unreachable!("sync state must be InFlight");
        };
        let res = handle.await;
        finish_sync(&self.sync_dirty, &mut state, res)
    }

    #[cfg(target_os = "linux")]
    async fn wait_pending_set_len(&self) -> Result<()> {
        let mut state = self.set_len_state.lock().await;
        if let SetLenState::InFlight(handle) = &mut *state {
            let res = handle.await;
            *state = SetLenState::Idle;
            res.map_err(|e| {
                Error::new(ErrorKind::Unexpected, "tokio task join failed").set_source(e)
            })??;
        }
        Ok(())
    }

    #[cfg(target_os = "linux")]
    async fn set_len_with(
        &self,
        op: impl FnOnce(&File) -> std::io::Result<()> + Send + 'static,
    ) -> Result<()> {
        let mut state = self.set_len_state.lock().await;
        if let SetLenState::InFlight(handle) = &mut *state {
            let res = handle.await;
            *state = SetLenState::Idle;
            res.map_err(|e| {
                Error::new(ErrorKind::Unexpected, "tokio task join failed").set_source(e)
            })??;
        }

        // Wait for every spawned direct-I/O write (including any detached by a
        // cancelled write/close) before truncating the aligned padding, and
        // hold the exclusive lock until truncation finishes.
        let write_guard = self.write_lock.clone().write_owned().await;
        let f = self.file.clone();
        let handle = tokio::task::spawn_blocking(move || {
            let _guard = write_guard;
            op(&f).map_err(new_std_io_error)
        });
        *state = SetLenState::InFlight(handle);
        let SetLenState::InFlight(handle) = &mut *state else {
            unreachable!("set_len state must be InFlight");
        };
        let res = handle.await;
        *state = SetLenState::Idle;
        res.map_err(|e| Error::new(ErrorKind::Unexpected, "tokio task join failed").set_source(e))?
    }
}

fn is_retryable_sync_error(err: &std::io::Error) -> bool {
    matches!(
        err.kind(),
        std::io::ErrorKind::Interrupted
            | std::io::ErrorKind::TimedOut
            | std::io::ErrorKind::WouldBlock
    )
}

fn finish_sync(
    sync_dirty: &AtomicBool,
    state: &mut SyncState,
    res: std::result::Result<std::io::Result<()>, tokio::task::JoinError>,
) -> Result<()> {
    match res {
        Ok(Ok(())) => {
            *state = SyncState::Idle;
            sync_dirty.store(false, Ordering::Release);
            Ok(())
        }
        Ok(Err(err)) if is_retryable_sync_error(&err) => {
            *state = SyncState::Idle;
            sync_dirty.store(false, Ordering::Release);
            Err(new_std_io_error(err))
        }
        Ok(Err(err)) => {
            // Treat writeback and storage failures (such as EIO/ENOSPC/EDQUOT)
            // as terminal immediately: kernels like Linux report page-cache
            // writeback failures via one-shot `errseq_t`, so retrying `fsync`
            // could return `Ok(())` and publish damaged data.
            let err = new_std_io_error(err).set_permanent();
            *state = SyncState::Failed(err.to_string());
            sync_dirty.store(true, Ordering::Release);
            Err(err)
        }
        Err(join_err) => {
            let err = Error::new(ErrorKind::Unexpected, "tokio task join failed")
                .set_source(join_err)
                .set_permanent();
            *state = SyncState::Failed(err.to_string());
            sync_dirty.store(true, Ordering::Release);
            Err(err)
        }
    }
}

struct PreparedWrite {
    target_path: PathBuf,
    temp_path: Option<PathBuf>,
    #[cfg(unix)]
    user_metadata: Option<HashMap<String, String>>,
    #[cfg(unix)]
    overwrite_in_place: bool,
}

async fn prepare_write(core: &FsCore, path: &str, op: &OpWrite) -> Result<PreparedWrite> {
    let target_path = core.ensure_write_abs_path(&core.root, path).await?;

    #[cfg(unix)]
    let user_metadata = op.user_metadata().map(|metadata| {
        metadata
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value.to_owned()))
            .collect()
    });

    let mut temp_path = None;
    if let Some(atomic_write_dir) = &core.atomic_write_dir {
        // Fail fast on an existing destination instead of staging content
        // that the conditional commit must reject.
        if op.if_not_exists()
            && tokio::fs::try_exists(&target_path)
                .await
                .map_err(new_std_io_error)?
        {
            return Err(Error::new(
                ErrorKind::ConditionNotMatch,
                "file already exists, doesn't match the condition if_not_exists",
            ));
        }
        // Unconditional append always opens the target directly so
        // concurrent writers cannot overwrite each other when closing.
        let append_in_place = op.append() && !op.if_not_exists();
        if !append_in_place {
            // Leave room for the suffix that `build_tmp_path_of` appends.
            let name = get_basename(path);
            let name = &name[..name.floor_char_boundary(MAX_STAGED_BASE_NAME_LENGTH)];
            temp_path = Some(
                core.ensure_write_abs_path(atomic_write_dir, &build_tmp_path_of(name))
                    .await?,
            );
        }
    }

    // Opening an existing file without appending truncates it in place,
    // keeping the old inode and its user metadata.
    #[cfg(unix)]
    let overwrite_in_place = !op.append() && temp_path.is_none();

    Ok(PreparedWrite {
        target_path,
        temp_path,
        #[cfg(unix)]
        user_metadata,
        #[cfg(unix)]
        overwrite_in_place,
    })
}

async fn open_tokio_file(
    open_path: &Path,
    op: &OpWrite,
    is_staged: bool,
) -> Result<tokio::fs::File> {
    let mut options = OpenOptions::new();
    options.write(true);
    let operation = if is_staged {
        options.create_new(true);
        ServiceOperation("OpenTemporaryFile")
    } else {
        options
            .create_new(op.if_not_exists())
            .create(!op.if_not_exists());
        options.append(op.append());
        ServiceOperation("OpenForWrite")
    };

    options.truncate(!op.append() || is_staged);
    match tokio::fs::OpenOptions::from(options).open(open_path).await {
        Ok(f) => Ok(f),
        Err(err) => {
            let mut err = refine_path_error(err, open_path).await;
            // Unix fails `O_CREAT | O_EXCL` on a directory with `EEXIST`.
            if op.if_not_exists() && err.kind() == std::io::ErrorKind::IsADirectory {
                err = std::io::Error::new(std::io::ErrorKind::AlreadyExists, err);
            }
            Err(parse_error(ErrorContext::new(operation), err))
        }
    }
}

pub struct FsWriter<F> {
    target_path: PathBuf,
    /// The staging path for a write that publishes the file on close.
    temp_path: Option<PathBuf>,
    if_not_exists: bool,
    f: F,
    #[cfg(target_os = "linux")]
    direct_io: Option<DirectIoAlignment>,
    /// User metadata to be written to xattr on Unix systems.
    #[cfg(unix)]
    user_metadata: Option<HashMap<String, String>>,
    /// Whether close must replace user metadata on an existing inode.
    #[cfg(unix)]
    overwrite_in_place: bool,
    /// Whether `update_user_metadata` already succeeded for this writer so a
    /// retried `close()` after a cancelled sync does not reapply pathname
    /// xattrs onto a replacement file.
    #[cfg(unix)]
    user_metadata_applied: AtomicBool,
}

impl FsWriter<Option<tokio::fs::File>> {
    async fn create_append(core: &FsCore, path: &str, op: &OpWrite) -> Result<Self> {
        let prepared = prepare_write(core, path, op).await?;
        let open_path = prepared
            .temp_path
            .as_deref()
            .unwrap_or(&prepared.target_path);
        let f = open_tokio_file(open_path, op, prepared.temp_path.is_some()).await?;
        Ok(Self {
            target_path: prepared.target_path,
            temp_path: prepared.temp_path,
            if_not_exists: op.if_not_exists(),
            f: Some(f),
            #[cfg(target_os = "linux")]
            direct_io: None,
            #[cfg(unix)]
            user_metadata: prepared.user_metadata,
            #[cfg(unix)]
            overwrite_in_place: prepared.overwrite_in_place,
            #[cfg(unix)]
            user_metadata_applied: AtomicBool::new(false),
        })
    }

    // Taking the file prevents reuse if cancellation leaves a write running
    // or discards the only report of a writeback error.
    fn take_append_file(&mut self) -> Result<tokio::fs::File> {
        self.f.take().ok_or_else(|| {
            Error::new(
                ErrorKind::Unexpected,
                "append writer is closed or a previous operation did not complete",
            )
        })
    }
}

impl FsWriter<Arc<PositionFile>> {
    async fn create(core: &FsCore, path: &str, op: &OpWrite) -> Result<Self> {
        let prepared = prepare_write(core, path, op).await?;
        let open_path = prepared
            .temp_path
            .as_deref()
            .unwrap_or(&prepared.target_path);

        #[cfg(target_os = "linux")]
        if core.direct_io {
            let open_path = open_path.to_path_buf();
            let create_new = prepared.temp_path.is_some() || op.if_not_exists();
            let operation = if prepared.temp_path.is_some() {
                ServiceOperation("OpenTemporaryFile")
            } else {
                ServiceOperation("OpenForWrite")
            };
            let (f, alignment) = tokio::task::spawn_blocking(move || {
                DirectIoAlignment::open_for_write(&open_path, operation, create_new)
            })
            .await
            .map_err(|e| {
                Error::new(ErrorKind::Unexpected, "tokio task join failed").set_source(e)
            })??;
            return Ok(Self {
                target_path: prepared.target_path,
                temp_path: prepared.temp_path,
                if_not_exists: op.if_not_exists(),
                f: Arc::new(PositionFile::new(f)),
                direct_io: Some(alignment),
                #[cfg(unix)]
                user_metadata: prepared.user_metadata,
                #[cfg(unix)]
                overwrite_in_place: prepared.overwrite_in_place,
                #[cfg(unix)]
                user_metadata_applied: AtomicBool::new(false),
            });
        }

        let f = open_tokio_file(open_path, op, prepared.temp_path.is_some())
            .await?
            .into_std()
            .await;
        Ok(Self {
            target_path: prepared.target_path,
            temp_path: prepared.temp_path,
            if_not_exists: op.if_not_exists(),
            f: Arc::new(PositionFile::new(f)),
            #[cfg(target_os = "linux")]
            direct_io: None,
            #[cfg(unix)]
            user_metadata: prepared.user_metadata,
            #[cfg(unix)]
            overwrite_in_place: prepared.overwrite_in_place,
            #[cfg(unix)]
            user_metadata_applied: AtomicBool::new(false),
        })
    }

    async fn close_with_sync(
        &self,
        _size: u64,
        sync_op: impl FnOnce(&File) -> std::io::Result<()> + Send + 'static,
    ) -> Result<Metadata> {
        if let Err(err) = self.f.drain_pending_sync().await {
            return Err(self.cleanup_staged_on_permanent_error(err).await);
        }

        #[cfg(target_os = "linux")]
        if self.direct_io.is_some()
            && let Err(err) = self.f.set_len_with(move |f| f.set_len(_size)).await
        {
            return Err(self.cleanup_staged_on_permanent_error(err).await);
        }

        #[cfg(unix)]
        if let Err(err) = self.update_user_metadata() {
            return Err(self.cleanup_staged_on_permanent_error(err).await);
        }

        if let Err(err) = self.f.sync_all_with(sync_op).await {
            return Err(self.cleanup_staged_on_permanent_error(err).await);
        }

        self.commit_staged_file().await?;

        let file_meta = self.f.file.metadata().map_err(new_std_io_error)?;
        let mode = if file_meta.is_file() {
            EntryMode::FILE
        } else if file_meta.is_dir() {
            EntryMode::DIR
        } else {
            EntryMode::Unknown
        };
        let mut meta = match mode {
            EntryMode::FILE => MetadataBuilder::file(file_meta.len()),
            EntryMode::DIR => MetadataBuilder::dir(),
            EntryMode::Unknown => MetadataBuilder::unknown(),
        };
        meta.last_modified(
            Timestamp::try_from(file_meta.modified().map_err(new_std_io_error)?)
                .map_err(new_timestamp_error)?,
        );
        Ok(meta.build())
    }
}

/// Discard a staged file on a permanent failure while keeping it intact
/// for temporary errors so retry layers can retry `close()`.
async fn cleanup_staged_file_on_permanent_error(temp_path: Option<&Path>, err: Error) -> Error {
    if err.is_temporary() {
        return err;
    }
    let Some(temp_path) = temp_path else {
        return err;
    };

    match tokio::fs::remove_file(temp_path).await {
        Ok(()) => err,
        Err(cleanup_err) if cleanup_err.kind() == std::io::ErrorKind::NotFound => err,
        Err(cleanup_err) => err.with_context("staging_cleanup", cleanup_err),
    }
}

impl<F> FsWriter<F> {
    /// Write the final user metadata for this write.
    ///
    /// A non-append write without staging truncates the existing file in place,
    /// so user metadata from the previous content must be replaced. Staged
    /// writes attach metadata to the staging file before publishing the new
    /// inode, while appends keep the metadata already attached to the file.
    #[cfg(unix)]
    fn update_user_metadata(&self) -> Result<()> {
        if self.user_metadata_applied.load(Ordering::Acquire) {
            return Ok(());
        }
        let res = if self.overwrite_in_place {
            FsCore::replace_user_metadata(&self.target_path, self.user_metadata.as_ref())
        } else if let Some(user_metadata) = &self.user_metadata {
            let path = self.temp_path.as_deref().unwrap_or(&self.target_path);
            FsCore::set_user_metadata(path, user_metadata)
        } else {
            Ok(())
        };
        if res.is_ok() {
            self.user_metadata_applied.store(true, Ordering::Release);
        }
        res
    }

    async fn cleanup_staged_on_permanent_error(&self, err: Error) -> Error {
        cleanup_staged_file_on_permanent_error(self.temp_path.as_deref(), err).await
    }

    async fn commit_staged_file(&self) -> Result<()> {
        let Some(temp_path) = &self.temp_path else {
            return Ok(());
        };

        let result = if self.if_not_exists {
            let temp_path = temp_path.clone();
            let target_path = self.target_path.clone();
            tokio::task::spawn_blocking(move || publish_staged_file(&temp_path, &target_path))
                .await
                .map_err(|e| {
                    Error::new(ErrorKind::Unexpected, "tokio task join failed").set_source(e)
                })?
        } else {
            match tokio::fs::rename(temp_path, &self.target_path).await {
                Ok(()) => Ok(()),
                Err(err) => Err(parse_rename_error(
                    refine_path_error(err, &self.target_path).await,
                )),
            }
        };

        match result {
            Ok(()) => Ok(()),
            Err(err) => {
                let err = if self.if_not_exists {
                    err.set_permanent()
                } else {
                    err
                };
                Err(self.cleanup_staged_on_permanent_error(err).await)
            }
        }
    }
}

impl oio::Write for FsWriter<Option<tokio::fs::File>> {
    async fn write(&mut self, mut bs: Buffer) -> Result<()> {
        let mut f = self.take_append_file()?;
        let result = async {
            // `write_all_buf` builds an `IoSlice` for each whole chunk, which panics
            // on Windows for chunks above `u32::MAX` bytes.
            while bs.has_remaining() {
                let n = f.write(bs.chunk()).await?;
                bs.advance(n);
            }
            // Tokio reports the error of the last background write on flush.
            f.flush().await
        }
        .await;
        if let Err(err) = result {
            drop(f);
            // Part of the data may be stored, so a retry could append it twice.
            let err = new_std_io_error(err).set_permanent();
            return Err(self.cleanup_staged_on_permanent_error(err).await);
        }

        self.f = Some(f);
        Ok(())
    }

    async fn close(&mut self) -> Result<Metadata> {
        let f = self.take_append_file()?;
        let result: Result<Metadata> = async {
            #[cfg(unix)]
            self.update_user_metadata()?;
            f.sync_all().await.map_err(|err| {
                let permanent = !is_retryable_sync_error(&err);
                new_std_io_error(err).with_permanent(permanent)
            })?;

            // Read metadata before publication so a retry still has a staging file.
            let file_meta = f.metadata().await.map_err(new_std_io_error)?;
            let mut meta = MetadataBuilder::file(file_meta.len());
            meta.last_modified(
                Timestamp::try_from(file_meta.modified().map_err(new_std_io_error)?)
                    .map_err(new_timestamp_error)?,
            );
            Ok(meta.build())
        }
        .await;

        match result {
            Ok(meta) => {
                drop(f);
                self.commit_staged_file().await?;
                Ok(meta)
            }
            Err(err) if err.is_temporary() => {
                self.f = Some(f);
                Err(err)
            }
            Err(err) => {
                drop(f);
                Err(self.cleanup_staged_on_permanent_error(err).await)
            }
        }
    }

    async fn abort(&mut self) -> Result<()> {
        if let Some(temp_path) = &self.temp_path {
            self.f = None;
            match tokio::fs::remove_file(temp_path).await {
                Ok(()) => Ok(()),
                // A permanent failure may already have removed the staged file.
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(err) => Err(new_std_io_error(err)),
            }
        } else {
            Err(Error::new(
                ErrorKind::Unsupported,
                "Fs doesn't support abort for non-staged writes",
            ))
        }
    }
}

impl oio::PositionWrite for FsWriter<Arc<PositionFile>> {
    async fn write_all_at(&self, offset: u64, buf: Buffer) -> Result<()> {
        if let Err(err) = self.f.drain_pending_sync().await {
            return Err(self.cleanup_staged_on_permanent_error(err).await);
        }
        if buf.is_empty() {
            return Ok(());
        }

        #[cfg(target_os = "linux")]
        if self.direct_io.is_some() {
            self.f.wait_pending_set_len().await?;
        }

        let write_permit = self.f.write_lock.clone().read_owned().await;
        let f = self.f.file.clone();
        #[cfg(target_os = "linux")]
        let direct_io = self.direct_io;
        tokio::task::spawn_blocking(move || {
            let _permit = write_permit;
            #[cfg(target_os = "linux")]
            if let Some(alignment) = direct_io {
                return alignment.write_all_at(&f, offset, buf);
            }
            let mut buf = buf;
            let mut offset = offset;
            while !buf.is_empty() {
                let chunk = buf.chunk();
                write_all_at(&f, chunk, offset)?;
                let written = chunk.len();
                buf.advance(written);
                offset += written as u64;
            }
            Ok(())
        })
        .await
        .map_err(|e| Error::new(ErrorKind::Unexpected, "tokio task join failed").set_source(e))?
    }

    async fn close(&self, size: u64) -> Result<Metadata> {
        self.close_with_sync(size, |f| f.sync_all()).await
    }

    async fn abort(&self) -> Result<()> {
        if let Some(temp_path) = &self.temp_path {
            match tokio::fs::remove_file(temp_path).await {
                Ok(()) => Ok(()),
                // A permanent failure may already have removed the staged file.
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(err) => Err(new_std_io_error(err)),
            }
        } else {
            Err(Error::new(
                ErrorKind::Unsupported,
                "Fs doesn't support abort if atomic_write_dir is not set",
            ))
        }
    }
}

#[cfg(windows)]
fn write_all_at(f: &File, mut buf: &[u8], mut offset: u64) -> Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        match f.seek_write(buf, offset) {
            Ok(0) => {
                return Err(new_std_io_error(std::io::Error::from(
                    std::io::ErrorKind::WriteZero,
                )));
            }
            Ok(n) => {
                buf = &buf[n..];
                offset += n as u64;
            }
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
            Err(err) => return Err(new_std_io_error(err)),
        }
    }
    Ok(())
}

#[cfg(unix)]
fn write_all_at(f: &File, buf: &[u8], offset: u64) -> Result<()> {
    use std::os::unix::fs::FileExt;
    f.write_all_at(buf, offset).map_err(new_std_io_error)
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use std::collections::HashMap;
    use std::path::Path;

    use opendal_core::Operator;

    use super::*;

    #[cfg(unix)]
    fn xattrs_supported(dir: &Path) -> bool {
        let probe = dir.join(".xattr-probe");
        if std::fs::write(&probe, b"probe").is_err() {
            return false;
        }
        let supported = xattr::set(&probe, "user.opendal_probe", b"1").is_ok();
        let _ = std::fs::remove_file(&probe);
        supported
    }

    fn staging_is_empty(staging: &Path) -> bool {
        std::fs::read_dir(staging).unwrap().next().is_none()
    }

    fn operator(root: &Path, atomic_write_dir: Option<&Path>) -> Operator {
        let builder = crate::Fs::default().root(root.to_str().unwrap());
        let builder = match atomic_write_dir {
            Some(dir) => builder.atomic_write_dir(dir.to_str().unwrap()),
            None => builder,
        };
        Operator::new(builder).unwrap()
    }

    #[tokio::test]
    async fn test_abort_succeeds_after_close_lost_if_not_exists_race() {
        let dir = tempfile::tempdir().unwrap();
        let staging = dir.path().join("staging");
        let op = operator(&dir.path().join("root"), Some(&staging));

        let mut writer = op.writer_with("file").if_not_exists(true).await.unwrap();
        writer.write("first").await.unwrap();
        op.write("file", "second").await.unwrap();

        let err = writer.close().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
        writer.abort().await.unwrap();

        assert!(staging_is_empty(&staging));
        assert_eq!(op.read("file").await.unwrap().to_vec(), b"second");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn test_append_keeps_write_failure() {
        // Every write to /dev/full fails with ENOSPC.
        let op = operator(Path::new("/dev"), None);
        let mut writer = op.writer_with("full").append(true).await.unwrap();

        let err = writer.write("data").await.unwrap_err();
        let kind = std::error::Error::source(&err)
            .and_then(|e| e.downcast_ref::<std::io::Error>())
            .map(std::io::Error::kind);
        assert_eq!(kind, Some(std::io::ErrorKind::StorageFull));
        assert!(err.is_permanent(), "{err:?}");
        writer.write("data").await.unwrap_err();
        writer.close().await.unwrap_err();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn test_append_keeps_sync_failure() {
        // Syncing /dev/full fails with EINVAL.
        let op = operator(Path::new("/dev"), None);
        let mut writer = op.writer_with("full").append(true).await.unwrap();

        let err = writer.close().await.unwrap_err();
        let kind = std::error::Error::source(&err)
            .and_then(|e| e.downcast_ref::<std::io::Error>())
            .map(std::io::Error::kind);
        assert_eq!(kind, Some(std::io::ErrorKind::InvalidInput));
        assert!(err.is_permanent(), "{err:?}");
        let err = writer.close().await.unwrap_err();
        assert!(err.is_permanent(), "{err:?}");
    }

    #[cfg(unix)]
    async fn overwrite_replaces_user_metadata(atomic_write: bool) {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let root = temp_dir.path().join("root");
        std::fs::create_dir(&root).unwrap();
        if !xattrs_supported(&root) {
            return;
        }
        let staging = atomic_write.then(|| {
            let dir = temp_dir.path().join("staging");
            std::fs::create_dir(&dir).unwrap();
            dir
        });
        let op = operator(&root, staging.as_deref());

        op.write_with("file", "first")
            .user_metadata([("old".to_string(), "value".to_string())])
            .await
            .unwrap();
        let file = root.join("file");
        assert_eq!(
            FsCore::get_user_metadata(&file).unwrap(),
            HashMap::from([("old".to_string(), "value".to_string())])
        );

        // A non-empty to non-empty overwrite must drop the old key and keep
        // only the new one.
        op.write_with("file", "second")
            .user_metadata([("new".to_string(), "value".to_string())])
            .await
            .unwrap();
        assert_eq!(
            FsCore::get_user_metadata(&file).unwrap(),
            HashMap::from([("new".to_string(), "value".to_string())])
        );

        // A write without user metadata must clear the previous keys.
        op.write("file", "third").await.unwrap();
        assert!(FsCore::get_user_metadata(&file).unwrap().is_empty());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_overwrite_replaces_user_metadata() {
        overwrite_replaces_user_metadata(false).await;
        overwrite_replaces_user_metadata(true).await;
    }

    #[cfg(unix)]
    async fn append_preserves_user_metadata(atomic_write: bool) {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let root = temp_dir.path().join("root");
        std::fs::create_dir(&root).unwrap();
        if !xattrs_supported(&root) {
            return;
        }
        let staging = atomic_write.then(|| {
            let dir = temp_dir.path().join("staging");
            std::fs::create_dir(&dir).unwrap();
            dir
        });
        let op = operator(&root, staging.as_deref());

        let metadata = HashMap::from([
            ("first".to_string(), "one".to_string()),
            ("second".to_string(), "two".to_string()),
        ]);
        op.write_with("file", "first")
            .user_metadata(metadata.clone())
            .await
            .unwrap();

        op.write_with("file", "more").append(true).await.unwrap();

        assert_eq!(
            FsCore::get_user_metadata(&root.join("file")).unwrap(),
            metadata
        );
        assert_eq!(op.read("file").await.unwrap().to_vec(), b"firstmore");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_append_preserves_user_metadata() {
        append_preserves_user_metadata(false).await;
        append_preserves_user_metadata(true).await;
    }

    #[tokio::test]
    async fn test_staged_write_cleans_up_on_is_a_directory() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let root = temp_dir.path().join("root");
        let staging = temp_dir.path().join("staging");
        std::fs::create_dir(&root).unwrap();
        std::fs::create_dir(&staging).unwrap();
        std::fs::create_dir(root.join("target")).unwrap();

        let op = operator(&root, Some(&staging));
        let err = op.write("target", "data").await.unwrap_err();
        assert!(!err.is_temporary(), "{err:?}");
        assert_eq!(err.kind(), ErrorKind::IsADirectory, "{err:?}");
        assert!(staging_is_empty(&staging));
    }

    #[tokio::test]
    async fn test_staged_write_cleans_up_on_not_a_directory() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let root = temp_dir.path().join("root");
        let staging = temp_dir.path().join("staging");
        std::fs::create_dir(&root).unwrap();
        std::fs::create_dir(&staging).unwrap();

        let op = operator(&root, Some(&staging));
        let mut writer = op.writer("sub/file").await.unwrap();
        writer.write("data").await.unwrap();
        assert!(!staging_is_empty(&staging));

        // Replace the parent directory with a regular file before commit so
        // rename fails permanently with ENOTDIR.
        std::fs::remove_dir(root.join("sub")).unwrap();
        std::fs::write(root.join("sub"), b"blocker").unwrap();

        let err = writer.close().await.unwrap_err();
        assert!(!err.is_temporary(), "{err:?}");
        assert_eq!(err.kind(), ErrorKind::NotADirectory, "{err:?}");
        assert!(staging_is_empty(&staging));
    }

    #[tokio::test]
    async fn test_staged_conditional_write_cleans_up_on_not_a_directory() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let root = temp_dir.path().join("root");
        let staging = temp_dir.path().join("staging");
        std::fs::create_dir(&root).unwrap();
        std::fs::create_dir(&staging).unwrap();

        let op = operator(&root, Some(&staging));
        let mut writer = op
            .writer_with("sub/file")
            .if_not_exists(true)
            .await
            .unwrap();
        writer.write("data").await.unwrap();
        assert!(!staging_is_empty(&staging));

        // Replace the parent directory with a regular file before commit so
        // the conditional publish fails permanently.
        std::fs::remove_dir(root.join("sub")).unwrap();
        std::fs::write(root.join("sub"), b"blocker").unwrap();

        let err = writer.close().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotADirectory, "{err:?}");
        assert!(!err.is_temporary(), "{err:?}");
        assert!(staging_is_empty(&staging));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_staged_write_cleans_up_on_permission_denied() {
        use std::os::unix::fs::PermissionsExt;

        // Root bypasses directory write permission checks.
        if unsafe { libc::geteuid() } == 0 {
            return;
        }

        let temp_dir = tempfile::TempDir::new().unwrap();
        let root = temp_dir.path().join("root");
        let staging = temp_dir.path().join("staging");
        let ro_dir = root.join("ro");
        std::fs::create_dir_all(&ro_dir).unwrap();
        std::fs::create_dir(&staging).unwrap();
        std::fs::set_permissions(&ro_dir, std::fs::Permissions::from_mode(0o555)).unwrap();

        let op = operator(&root, Some(&staging));
        let result = op.write("ro/file", "data").await;

        std::fs::set_permissions(&ro_dir, std::fs::Permissions::from_mode(0o755)).unwrap();

        let err = result.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PermissionDenied, "{err:?}");
        assert!(!err.is_temporary(), "{err:?}");
        assert!(staging_is_empty(&staging));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn test_staged_write_cleans_up_on_cross_device_rename() {
        use std::os::unix::fs::MetadataExt;

        let shm = Path::new("/dev/shm");
        let Ok(staging_dir) = tempfile::tempdir_in(shm) else {
            return;
        };
        let root_dir = tempfile::tempdir().unwrap();
        if std::fs::metadata(root_dir.path()).unwrap().dev()
            == std::fs::metadata(staging_dir.path()).unwrap().dev()
        {
            return;
        }

        let op = operator(root_dir.path(), Some(staging_dir.path()));
        let err = op.write("file", "data").await.unwrap_err();
        assert!(!err.is_temporary(), "{err:?}");
        assert!(staging_is_empty(staging_dir.path()));
    }

    #[tokio::test]
    async fn test_cleanup_staged_preserves_temp_file_on_temporary_error() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let root = temp_dir.path().join("root");
        let staging = temp_dir.path().join("staging");
        std::fs::create_dir(&root).unwrap();
        std::fs::create_dir(&staging).unwrap();

        let core = Arc::new(FsCore {
            info: ServiceInfo::new(crate::FS_SCHEME, root.to_string_lossy(), ""),
            capability: Capability::default(),
            root: root.clone(),
            atomic_write_dir: Some(staging.clone()),
            direct_io: false,
            buf_pool: crate::pooled_buf::PooledBuf::new(1),
        });

        let writer = FsWriter::create(&core, "file", &OpWrite::default())
            .await
            .unwrap();
        oio::PositionWrite::write_all_at(&writer, 0, Buffer::from("data"))
            .await
            .unwrap();
        let temp_path = writer.temp_path.clone().unwrap();
        assert!(temp_path.exists());

        // Temporary errors must leave the staging file intact for retry.
        let transient = Error::new(ErrorKind::Unexpected, "transient").set_temporary();
        let returned = writer.cleanup_staged_on_permanent_error(transient).await;
        assert!(returned.is_temporary());
        assert!(temp_path.exists());

        // A retried close must publish the preserved staging file cleanly.
        oio::PositionWrite::close(&writer, 4).await.unwrap();
        assert_eq!(std::fs::read(root.join("file")).unwrap(), b"data");
        assert!(staging_is_empty(&staging));
    }

    #[tokio::test]
    async fn test_staged_write_supports_longest_file_names() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let root = temp_dir.path().join("root");
        let staging = temp_dir.path().join("staging");
        let op = Operator::new(
            crate::Fs::default()
                .root(root.to_str().unwrap())
                .atomic_write_dir(staging.to_str().unwrap()),
        )
        .unwrap();

        // The second name has a multi-byte character across the cut position.
        for name in ["a".repeat(255), format!("a{}", "é".repeat(127))] {
            op.write(&name, "content").await.unwrap();
            assert_eq!(op.read(&name).await.unwrap().to_bytes(), "content");
        }
        assert_eq!(std::fs::read_dir(&staging).unwrap().count(), 0);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_staged_write_applies_user_metadata_before_commit() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let root = temp_dir.path().join("root");
        let staging = temp_dir.path().join("staging");
        std::fs::create_dir(&root).unwrap();
        std::fs::create_dir(&staging).unwrap();
        if !xattrs_supported(&root) {
            return;
        }

        let core = Arc::new(FsCore {
            info: ServiceInfo::new(crate::FS_SCHEME, root.to_string_lossy(), ""),
            capability: Capability::default(),
            root: root.clone(),
            atomic_write_dir: Some(staging.clone()),
            direct_io: false,
            buf_pool: crate::pooled_buf::PooledBuf::new(1),
        });

        let expected = HashMap::from([("key".to_string(), "value".to_string())]);
        let capability = Capability::new().with_write_with_user_metadata(true);
        let (op_write, _) = OpWrite::from_options(&capability, {
            let mut options = options::WriteOptions::default();
            options.user_metadata = Some(expected.clone());
            options
        })
        .unwrap();
        let writer = FsWriter::create(&core, "file", &op_write).await.unwrap();
        oio::PositionWrite::write_all_at(&writer, 0, Buffer::from("data"))
            .await
            .unwrap();

        let temp_path = writer.temp_path.clone().unwrap();
        writer.update_user_metadata().unwrap();
        assert!(!root.join("file").exists());
        assert_eq!(FsCore::get_user_metadata(&temp_path).unwrap(), expected);

        writer.commit_staged_file().await.unwrap();
        assert_eq!(
            FsCore::get_user_metadata(&root.join("file")).unwrap(),
            expected
        );
        assert!(staging_is_empty(&staging));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_staged_conditional_write_loss_preserves_winner_user_metadata() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let root = temp_dir.path().join("root");
        let staging = temp_dir.path().join("staging");
        std::fs::create_dir(&root).unwrap();
        std::fs::create_dir(&staging).unwrap();
        if !xattrs_supported(&root) {
            return;
        }

        let op = operator(&root, Some(&staging));
        for append in [false, true] {
            let path = if append { "race_append" } else { "race" };
            let mut loser = op
                .writer_with(path)
                .if_not_exists(true)
                .append(append)
                .user_metadata([("owner".to_string(), "loser".to_string())])
                .await
                .unwrap();
            loser.write("loser").await.unwrap();

            op.write_with(path, "winner")
                .user_metadata([("owner".to_string(), "winner".to_string())])
                .await
                .unwrap();

            let err = loser.close().await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ConditionNotMatch, "{err:?}");
            assert_eq!(op.read(path).await.unwrap().to_bytes(), "winner");
            assert_eq!(
                FsCore::get_user_metadata(&root.join(path)).unwrap(),
                HashMap::from([("owner".to_string(), "winner".to_string())])
            );
            assert!(staging_is_empty(&staging));
            if append {
                loser.write("more").await.unwrap_err();
                loser.abort().await.unwrap();
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_staged_write_user_metadata_failure_does_not_publish_or_leak() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let root = temp_dir.path().join("root");
        let staging = temp_dir.path().join("staging");
        std::fs::create_dir(&root).unwrap();
        std::fs::create_dir(&staging).unwrap();

        let op = operator(&root, Some(&staging));
        // A NUL byte in the xattr key fails deterministically on all Unix
        // platforms before or at setxattr without depending on filesystem
        // xattr configuration.
        let invalid_metadata = [("bad\0key".to_string(), "v".to_string())];

        // New file must not be published and staged file must be removed for
        // both PositionWrite::close and oio::Write::close (append + if_not_exists).
        for (name, append, if_not_exists) in
            [("new_file", false, false), ("new_append", true, true)]
        {
            let err = op
                .write_with(name, "payload")
                .append(append)
                .if_not_exists(if_not_exists)
                .user_metadata(invalid_metadata.clone())
                .await
                .unwrap_err();
            assert!(!err.is_temporary(), "{err:?}");
            assert!(!root.join(name).exists());
            assert!(staging_is_empty(&staging));
        }

        // Overwriting an existing file must leave it untouched if setting
        // user metadata on the staged file fails.
        std::fs::write(root.join("existing"), b"original").unwrap();
        let err = op
            .write_with("existing", "updated")
            .user_metadata(invalid_metadata)
            .await
            .unwrap_err();
        assert!(!err.is_temporary(), "{err:?}");
        assert_eq!(std::fs::read(root.join("existing")).unwrap(), b"original");
        assert!(staging_is_empty(&staging));
    }

    fn poll_once<F: std::future::Future + Unpin>(fut: &mut F) -> std::task::Poll<F::Output> {
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        std::pin::Pin::new(fut).poll(&mut cx)
    }

    fn test_core(root: &Path, atomic_write_dir: Option<&Path>) -> Arc<FsCore> {
        Arc::new(FsCore {
            info: ServiceInfo::new(crate::FS_SCHEME, root.to_string_lossy(), ""),
            capability: Capability::default(),
            root: root.to_path_buf(),
            atomic_write_dir: atomic_write_dir.map(Path::to_path_buf),
            direct_io: false,
            buf_pool: crate::pooled_buf::PooledBuf::new(1),
        })
    }

    #[test]
    fn test_cancelled_append_requires_abort() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let root = tempfile::tempdir().unwrap();
            let staging = root.path().join("staging");
            let op = operator(root.path(), Some(&staging));
            for (path, cancel_close) in [("close", true), ("write", false)] {
                let mut writer = op
                    .writer_with(path)
                    .append(true)
                    .if_not_exists(true)
                    .await
                    .unwrap();
                writer.write("first").await.unwrap();

                // Poll on the only blocking worker so the file operation stays queued.
                let mut writer = tokio::task::spawn_blocking(move || {
                    if cancel_close {
                        assert!(poll_once(&mut Box::pin(writer.close())).is_pending());
                    } else {
                        assert!(poll_once(&mut Box::pin(writer.write("more"))).is_pending());
                    }
                    writer
                })
                .await
                .unwrap();

                assert!(writer.close().await.unwrap_err().is_permanent());
                assert!(writer.write("more").await.unwrap_err().is_permanent());
                writer.abort().await.unwrap();
                assert!(!root.path().join(path).exists());
                assert!(staging_is_empty(&staging));
            }
        });
    }

    #[test]
    fn test_cancelled_sync_error_is_retained_and_prevents_publish() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async {
            let temp_dir = tempfile::TempDir::new().unwrap();
            let root = temp_dir.path().join("root");
            let staging = temp_dir.path().join("staging");
            std::fs::create_dir(&root).unwrap();
            std::fs::create_dir(&staging).unwrap();

            let core = test_core(&root, Some(&staging));
            let writer = FsWriter::create(&core, "file", &OpWrite::default())
                .await
                .unwrap();
            oio::PositionWrite::write_all_at(&writer, 0, Buffer::from("data"))
                .await
                .unwrap();

            // Occupy the sole blocking worker so the first sync stays queued.
            let (entered_tx, entered_rx) = std::sync::mpsc::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            });
            entered_rx.recv().unwrap();

            {
                let mut close_fut = Box::pin(writer.close_with_sync(4, |_| {
                    Err(std::io::Error::other("simulated writeback failure"))
                }));
                assert!(poll_once(&mut close_fut).is_pending());
            }

            release_tx.send(()).unwrap();
            blocker.await.unwrap();
            tokio::task::spawn_blocking(|| ()).await.unwrap();

            // First retry must observe the retained writeback failure as
            // terminal (permanent), clean up the staged file immediately, and
            // never publish damaged data even if a new fsync would succeed.
            let err = writer.close_with_sync(4, |_| Ok(())).await.unwrap_err();
            assert!(!err.is_temporary(), "{err:?}");
            assert!(!root.join("file").exists());
            assert!(staging_is_empty(&staging));

            // Subsequent writes and closes must also fail permanently without
            // mutating the writer's file.
            let write_err = oio::PositionWrite::write_all_at(&writer, 0, Buffer::from("more"))
                .await
                .unwrap_err();
            assert!(!write_err.is_temporary(), "{write_err:?}");

            let close_err = writer.close_with_sync(0, |_| Ok(())).await.unwrap_err();
            assert!(!close_err.is_temporary(), "{close_err:?}");
            assert!(!root.join("file").exists());
            assert_eq!(writer.f.file.metadata().unwrap().len(), 4);
        });
    }

    #[test]
    fn test_cancelled_sync_success_still_runs_fresh_sync_for_subsequent_writes() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async {
            let temp_dir = tempfile::TempDir::new().unwrap();
            let root = temp_dir.path().join("root");
            let staging = temp_dir.path().join("staging");
            std::fs::create_dir(&root).unwrap();
            std::fs::create_dir(&staging).unwrap();

            let core = test_core(&root, Some(&staging));
            let writer = FsWriter::create(&core, "file", &OpWrite::default())
                .await
                .unwrap();
            oio::PositionWrite::write_all_at(&writer, 0, Buffer::from("first"))
                .await
                .unwrap();

            let (entered_tx, entered_rx) = std::sync::mpsc::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            });
            entered_rx.recv().unwrap();

            {
                let mut close_fut = Box::pin(writer.close_with_sync(5, |_| Ok(())));
                assert!(poll_once(&mut close_fut).is_pending());
            }

            release_tx.send(()).unwrap();
            blocker.await.unwrap();
            tokio::task::spawn_blocking(|| ()).await.unwrap();

            // Write additional bytes after the cancelled close's sync finished.
            oio::PositionWrite::write_all_at(&writer, 5, Buffer::from("_more"))
                .await
                .unwrap();

            // Close must drain the old sync and still execute a fresh sync.
            let err = writer
                .close_with_sync(10, |_| Err(std::io::Error::other("fresh sync failed")))
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unexpected, "{err:?}");
            assert!(!root.join("file").exists());
        });
    }

    #[test]
    fn test_cancelled_staged_close_does_not_publish_and_retry_succeeds() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async {
            let temp_dir = tempfile::TempDir::new().unwrap();
            let root = temp_dir.path().join("root");
            let staging = temp_dir.path().join("staging");
            std::fs::create_dir(&root).unwrap();
            std::fs::create_dir(&staging).unwrap();

            let core = test_core(&root, Some(&staging));
            let writer = FsWriter::create(&core, "file", &OpWrite::default())
                .await
                .unwrap();
            oio::PositionWrite::write_all_at(&writer, 0, Buffer::from("staged"))
                .await
                .unwrap();
            let temp_path = writer.temp_path.clone().unwrap();

            let (entered_tx, entered_rx) = std::sync::mpsc::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            });
            entered_rx.recv().unwrap();

            {
                let mut close_fut = Box::pin(oio::PositionWrite::close(&writer, 6));
                assert!(poll_once(&mut close_fut).is_pending());
            }

            release_tx.send(()).unwrap();
            blocker.await.unwrap();
            tokio::task::spawn_blocking(|| ()).await.unwrap();

            // Cancellation during sync must not publish the staged file.
            assert!(!root.join("file").exists());
            assert!(temp_path.exists());

            // Retrying close publishes cleanly.
            oio::PositionWrite::close(&writer, 6).await.unwrap();
            assert_eq!(std::fs::read(root.join("file")).unwrap(), b"staged");
            assert!(staging_is_empty(&staging));
        });
    }

    #[cfg(unix)]
    #[test]
    fn test_cancelled_non_staged_close_preserves_replacement_xattrs() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async {
            let temp_dir = tempfile::TempDir::new().unwrap();
            let root = temp_dir.path().join("root");
            std::fs::create_dir(&root).unwrap();
            if !xattrs_supported(&root) {
                return;
            }

            let core = test_core(&root, None);
            let capability = Capability::new().with_write_with_user_metadata(true);
            let (with_meta, _) = OpWrite::from_options(&capability, {
                let mut options = options::WriteOptions::default();
                options.user_metadata =
                    Some(HashMap::from([("owner".to_string(), "old".to_string())]));
                options
            })
            .unwrap();

            for (name, op_write) in [
                ("with_meta", with_meta),
                ("without_meta", OpWrite::default()),
            ] {
                let writer = FsWriter::create(&core, name, &op_write).await.unwrap();
                oio::PositionWrite::write_all_at(&writer, 0, Buffer::from("old"))
                    .await
                    .unwrap();

                let (entered_tx, entered_rx) = std::sync::mpsc::channel();
                let (release_tx, release_rx) = std::sync::mpsc::channel();
                let blocker = tokio::task::spawn_blocking(move || {
                    entered_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                });
                entered_rx.recv().unwrap();

                {
                    let mut close_fut = Box::pin(oio::PositionWrite::close(&writer, 3));
                    assert!(poll_once(&mut close_fut).is_pending());
                }

                // Replace the path with a distinct inode and xattrs before the
                // queued sync runs.
                let target = root.join(name);
                std::fs::remove_file(&target).unwrap();
                std::fs::write(&target, b"new").unwrap();
                let expected = HashMap::from([("owner".to_string(), "new".to_string())]);
                FsCore::set_user_metadata(&target, &expected).unwrap();

                release_tx.send(()).unwrap();
                blocker.await.unwrap();
                tokio::task::spawn_blocking(|| ()).await.unwrap();

                // Retrying the cancelled close must not reapply or clear
                // pathname xattrs on the replacement file.
                oio::PositionWrite::close(&writer, 3).await.unwrap();

                assert_eq!(std::fs::read(&target).unwrap(), b"new");
                assert_eq!(FsCore::get_user_metadata(&target).unwrap(), expected);
            }
        });
    }

    #[test]
    fn test_retryable_sync_errors_preserve_staging_and_allow_retry() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async {
            let temp_dir = tempfile::TempDir::new().unwrap();
            let root = temp_dir.path().join("root");
            let staging = temp_dir.path().join("staging");
            std::fs::create_dir(&root).unwrap();
            std::fs::create_dir(&staging).unwrap();

            let core = test_core(&root, Some(&staging));

            // 1. Direct retryable sync errors (TimedOut, WouldBlock, Interrupted)
            // stay temporary, keep the staging file intact, and let close retry.
            for (name, io_kind) in [
                ("direct_timeout", std::io::ErrorKind::TimedOut),
                ("direct_would_block", std::io::ErrorKind::WouldBlock),
                ("direct_interrupted", std::io::ErrorKind::Interrupted),
            ] {
                let writer = FsWriter::create(&core, name, &OpWrite::default())
                    .await
                    .unwrap();
                oio::PositionWrite::write_all_at(&writer, 0, Buffer::from("data"))
                    .await
                    .unwrap();
                let temp_path = writer.temp_path.clone().unwrap();

                let err = writer
                    .close_with_sync(4, move |_| Err(std::io::Error::from(io_kind)))
                    .await
                    .unwrap_err();
                assert!(err.is_temporary(), "{io_kind:?}: {err:?}");
                assert!(temp_path.exists(), "{io_kind:?} must keep staging file");
                assert!(!root.join(name).exists());

                writer.close_with_sync(4, |f| f.sync_all()).await.unwrap();
                assert_eq!(std::fs::read(root.join(name)).unwrap(), b"data");
                assert!(staging_is_empty(&staging));
            }

            // 2. A TimedOut observed after cancelling close() must also stay
            // temporary, keep the staging file intact, and allow a fresh retry.
            let writer = FsWriter::create(&core, "cancelled_timeout", &OpWrite::default())
                .await
                .unwrap();
            oio::PositionWrite::write_all_at(&writer, 0, Buffer::from("staged"))
                .await
                .unwrap();
            let temp_path = writer.temp_path.clone().unwrap();

            let (entered_tx, entered_rx) = std::sync::mpsc::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            });
            entered_rx.recv().unwrap();

            {
                let mut close_fut = Box::pin(writer.close_with_sync(6, |_| {
                    Err(std::io::Error::from(std::io::ErrorKind::TimedOut))
                }));
                assert!(poll_once(&mut close_fut).is_pending());
            }

            release_tx.send(()).unwrap();
            blocker.await.unwrap();
            tokio::task::spawn_blocking(|| ()).await.unwrap();

            let err = writer
                .close_with_sync(6, |f| f.sync_all())
                .await
                .unwrap_err();
            assert!(err.is_temporary(), "{err:?}");
            assert!(temp_path.exists());
            assert!(!root.join("cancelled_timeout").exists());

            writer.close_with_sync(6, |f| f.sync_all()).await.unwrap();
            assert_eq!(
                std::fs::read(root.join("cancelled_timeout")).unwrap(),
                b"staged"
            );
            assert!(staging_is_empty(&staging));
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_direct_io_write_observes_pending_set_len_error() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async {
            let temp_dir = tempfile::TempDir::new().unwrap();
            let root = temp_dir.path().join("root");
            std::fs::create_dir(&root).unwrap();

            let core = test_core(&root, None);
            let mut writer = FsWriter::create(&core, "file", &OpWrite::default())
                .await
                .unwrap();
            writer.direct_io = Some(DirectIoAlignment::new_for_test(4096, 4096));

            let initial = vec![b'a'; 4096];
            oio::PositionWrite::write_all_at(&writer, 0, Buffer::from(initial.clone()))
                .await
                .unwrap();

            let (entered_tx, entered_rx) = std::sync::mpsc::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            });
            entered_rx.recv().unwrap();

            {
                let mut set_len_fut = Box::pin(
                    writer
                        .f
                        .set_len_with(|_| Err(std::io::Error::other("truncate failed"))),
                );
                assert!(poll_once(&mut set_len_fut).is_pending());
            }

            release_tx.send(()).unwrap();
            blocker.await.unwrap();
            tokio::task::spawn_blocking(|| ()).await.unwrap();

            // Production write_all_at must observe the pending truncation error
            // before issuing the write.
            let err = oio::PositionWrite::write_all_at(&writer, 0, Buffer::from(vec![b'b'; 4096]))
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unexpected, "{err:?}");
            assert_eq!(std::fs::read(root.join("file")).unwrap(), initial);
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_direct_io_write_waits_for_pending_set_len() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(2)
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async {
            let temp_dir = tempfile::TempDir::new().unwrap();
            let root = temp_dir.path().join("root");
            std::fs::create_dir(&root).unwrap();

            let core = test_core(&root, None);
            let mut writer = FsWriter::create(&core, "file", &OpWrite::default())
                .await
                .unwrap();
            writer.direct_io = Some(DirectIoAlignment::new_for_test(4096, 4096));

            let initial = vec![b'a'; 4096];
            let replacement = vec![b'b'; 4096];
            oio::PositionWrite::write_all_at(&writer, 0, Buffer::from(initial.clone()))
                .await
                .unwrap();

            let (entered_tx, entered_rx) = std::sync::mpsc::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            {
                let mut set_len_fut = Box::pin(writer.f.set_len_with(move |f| {
                    entered_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                    f.set_len(0)
                }));
                assert!(poll_once(&mut set_len_fut).is_pending());
                entered_rx.recv().unwrap();
            }

            // Worker #1 holds the paused set_len(0); worker #2 is free.
            let mut write_fut = Box::pin(oio::PositionWrite::write_all_at(
                &writer,
                0,
                Buffer::from(replacement.clone()),
            ));
            assert!(poll_once(&mut write_fut).is_pending());

            // Tokio's blocking pool uses a FIFO queue, so awaiting an empty
            // blocking task on worker #2 guarantees any prematurely submitted
            // write task would have already executed.
            tokio::task::spawn_blocking(|| ()).await.unwrap();
            assert_eq!(std::fs::read(root.join("file")).unwrap(), initial);

            release_tx.send(()).unwrap();
            write_fut.await.unwrap();
            assert_eq!(std::fs::read(root.join("file")).unwrap(), replacement);
        });
    }

    #[tokio::test]
    async fn test_write_source_ranges_and_conditions() -> Result<()> {
        let root = tempfile::tempdir().unwrap();
        let staging = root.path().join("staging");
        let op = operator(root.path(), Some(&staging));
        let ctx = op.base_context().with_executor(Executor::with(
            opendal_executor_tokio::TokioExecutor::default(),
        ));
        let op = op.with_context(ctx);
        let memory = Operator::new(services::Memory::default())?;
        memory.write("input", "__abcdefghij__").await?;
        let reader = memory.reader_with("input").chunk(2).await?;
        let meta = op
            .write_with("file", (reader.clone(), 2..12))
            .chunk(3)
            .concurrent(2)
            .if_not_exists(true)
            .await?;
        assert_eq!(meta.content_length(), 10);
        assert_eq!(reader.metadata().unwrap().content_length(), 14);
        assert_eq!(
            std::fs::read(root.path().join("file")).unwrap(),
            b"abcdefghij"
        );

        let err = op
            .write_with("file", (reader, 0..2))
            .if_not_exists(true)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
        let dst = operator(root.path(), None);
        let meta = dst.write("copy", (op.reader("file").await?, 1..9)).await?;
        assert_eq!(meta.content_length(), 8);
        assert_eq!(
            std::fs::read(root.path().join("copy")).unwrap(),
            b"bcdefghi"
        );

        let meta = op
            .write("empty", (op.reader("missing").await?, 0..0))
            .await?;
        assert_eq!(meta.content_length(), 0);
        assert!(std::fs::read(root.path().join("empty")).unwrap().is_empty());
        assert!(staging_is_empty(&staging));
        Ok(())
    }

    #[tokio::test]
    async fn test_staged_write_retries_partial_source_range() -> Result<()> {
        use opendal_layer_retry::{RetryEvent, RetryLayer};
        use std::sync::atomic::AtomicUsize;

        #[derive(Clone, Debug, Default)]
        struct FailSecondRead(Arc<AtomicUsize>);

        impl oio::StreamRead for FailSecondRead {
            async fn open(
                &self,
                range: BytesRange,
            ) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
                if self.0.fetch_add(1, Ordering::Relaxed) == 1 {
                    return Err(
                        Error::new(ErrorKind::Unexpected, "source interrupted").set_temporary()
                    );
                }
                let data = Buffer::from("_abcdef");
                let chunk = data.slice(range.to_content_range(data.len())?);
                Ok((RpRead::default(), Box::new(chunk)))
            }
        }

        impl Service for FailSecondRead {
            type Reader = oio::StreamReader<Self>;
            type Writer = ();
            type Lister = ();
            type Deleter = ();
            type Copier = ();
            type Composer = ();

            fn info(&self) -> ServiceInfo {
                ServiceInfo::with_scheme("source")
            }
            fn capability(&self) -> Capability {
                Capability::new().with_read(true)
            }
            fn hints(&self) -> Hints {
                Hints::new()
            }
            fn read(&self, _: &OperationContext, _: &str, _: OpRead) -> Result<Self::Reader> {
                Ok(oio::StreamReader::new(self.clone()))
            }
            async fn create_dir(
                &self,
                _: &OperationContext,
                _: &str,
                _: OpCreateDir,
            ) -> Result<RpCreateDir> {
                unreachable!()
            }
            async fn stat(&self, _: &OperationContext, _: &str, _: OpStat) -> Result<RpStat> {
                unreachable!()
            }
            fn write(&self, _: &OperationContext, _: &str, _: OpWrite) -> Result<()> {
                unreachable!()
            }
            fn delete(&self, _: &OperationContext) -> Result<()> {
                unreachable!()
            }
            fn list(&self, _: &OperationContext, _: &str, _: OpList) -> Result<()> {
                unreachable!()
            }
            fn copy(&self, _: &OperationContext, _: &str, _: &str, _: OpCopy) -> Result<()> {
                unreachable!()
            }
            async fn rename(
                &self,
                _: &OperationContext,
                _: &str,
                _: &str,
                _: OpRename,
            ) -> Result<RpRename> {
                unreachable!()
            }
            async fn presign(
                &self,
                _: &OperationContext,
                _: &str,
                _: OpPresign,
            ) -> Result<RpPresign> {
                unreachable!()
            }
        }

        let root = tempfile::tempdir().unwrap();
        let staging = root.path().join("staging");
        let op = operator(root.path(), Some(&staging));
        let ctx = op.base_context().with_executor(Executor::with(
            opendal_executor_tokio::TokioExecutor::default(),
        ));
        let retries = Arc::new(AtomicUsize::new(0));
        let observed = retries.clone();
        let op = op.with_context(ctx).layer(
            RetryLayer::new()
                .with_min_delay(Duration::ZERO)
                .with_max_times(1)
                .with_notify(move |event: RetryEvent<'_>| {
                    assert_eq!(event.err.message(), "source interrupted");
                    observed.fetch_add(1, Ordering::Relaxed);
                }),
        );
        let source =
            Operator::from_parts(OperationContext::new(), Arc::new(FailSecondRead::default()));
        let reader = source.reader_with("input").chunk(3).await?;

        let meta = op.write("out", (reader, 1..7)).await?;
        assert_eq!(retries.load(Ordering::Relaxed), 1);
        assert_eq!(meta.content_length(), 6);
        assert_eq!(std::fs::read(root.path().join("out")).unwrap(), b"abcdef");
        assert!(staging_is_empty(&staging));
        Ok(())
    }

    #[tokio::test]
    async fn test_unstaged_source_failure_leaves_partial_file() -> Result<()> {
        let root = tempfile::tempdir().unwrap();
        let op = operator(root.path(), None);
        op.write("short", "abc").await?;
        op.write("out", "original").await?;

        let err = op
            .write("out", (op.reader("short").await?, 0..4))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_permanent());
        assert_eq!(std::fs::read(root.path().join("out")).unwrap(), b"abc");
        Ok(())
    }

    #[tokio::test]
    async fn test_write_source_failure_discards_staged_file() -> Result<()> {
        let root = tempfile::tempdir().unwrap();
        let staging = root.path().join("staging");
        let op = operator(root.path(), Some(&staging));
        op.write("short", "abc").await?;
        let err = op
            .write("out", (op.reader("short").await?, 0..4))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_permanent());
        assert!(!root.path().join("out").exists());
        assert!(staging_is_empty(&staging));

        op.write("out", "original").await?;
        let err = op
            .write("out", (op.reader("missing").await?, 0..1))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotFound);
        assert!(err.is_permanent());
        assert_eq!(std::fs::read(root.path().join("out")).unwrap(), b"original");
        assert!(staging_is_empty(&staging));
        Ok(())
    }

    #[tokio::test]
    async fn test_position_write_concurrent_multi_chunk_and_empty() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let root = temp_dir.path().join("root");
        std::fs::create_dir(&root).unwrap();

        let op = operator(&root, None);
        let ctx = op.base_context().with_executor(Executor::with(
            opendal_executor_tokio::TokioExecutor::default(),
        ));
        let op = op.with_context(ctx);

        let mut writer = op.writer_with("multi").concurrent(4).await.unwrap();
        let mut expected = Vec::new();
        for i in 0u8..32 {
            let chunk: Buffer = [
                bytes::Bytes::from(vec![i; 1024]),
                bytes::Bytes::from(vec![i.wrapping_add(1); 1536]),
            ]
            .into_iter()
            .collect();
            expected.extend_from_slice(&vec![i; 1024]);
            expected.extend_from_slice(&vec![i.wrapping_add(1); 1536]);
            writer.write(chunk).await.unwrap();
        }
        writer.write(Buffer::new()).await.unwrap();
        let meta = writer.close().await.unwrap();
        assert_eq!(meta.content_length(), expected.len() as u64);
        assert_eq!(std::fs::read(root.join("multi")).unwrap(), expected);

        op.write("empty", Buffer::new()).await.unwrap();
        assert!(std::fs::read(root.join("empty")).unwrap().is_empty());

        // Exercise PositionWrite::write_all_at directly with an empty buffer.
        let core = test_core(&root, None);
        let raw_writer = FsWriter::create(&core, "raw_empty", &OpWrite::default())
            .await
            .unwrap();
        oio::PositionWrite::write_all_at(&raw_writer, 0, Buffer::new())
            .await
            .unwrap();
        let meta = oio::PositionWrite::close(&raw_writer, 0).await.unwrap();
        assert_eq!(meta.content_length(), 0);
        assert!(std::fs::read(root.join("raw_empty")).unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_lazy_writer_rejects_writes_after_permanent_sync_failure() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let root = temp_dir.path().join("root");
        let atomic = temp_dir.path().join("atomic");
        std::fs::create_dir(&root).unwrap();
        std::fs::create_dir(&atomic).unwrap();

        // 1. Non-direct writes must report a permanent sync failure.
        let core = test_core(&root, None);
        let mut lazy = FsLazyWriter::new(
            core,
            Executor::with(opendal_executor_tokio::TokioExecutor::default()),
            "plain",
            OpWrite::default(),
        );
        oio::Write::write(&mut lazy, Buffer::from("first"))
            .await
            .unwrap();
        oio::Write::close(&mut lazy).await.unwrap();

        let file = match lazy.inner.as_ref().unwrap() {
            FsLazyState::Position { file, .. } => file.clone(),
            FsLazyState::Append(_) => unreachable!(),
        };
        let err = file
            .sync_all_with(|_| Err(std::io::Error::other("injected sync eio")))
            .await
            .unwrap_err();
        assert!(!err.is_temporary());

        let err = oio::Write::write(&mut lazy, Buffer::from("after-fail"))
            .await
            .unwrap_err();
        assert!(!err.is_temporary());
        let err = oio::Write::write(&mut lazy, Buffer::new())
            .await
            .unwrap_err();
        assert!(!err.is_temporary());
        let err = oio::Write::close(&mut lazy).await.unwrap_err();
        assert!(!err.is_temporary());
        assert_eq!(std::fs::read(root.join("plain")).unwrap(), b"first");

        // 2. Staged FsLazyWriter with a cancelled in-flight sync failure must
        // reject subsequent writes and clean up the staging file.
        let staged_core = test_core(&root, Some(&atomic));
        let mut staged = FsLazyWriter::new(
            staged_core,
            Executor::with(opendal_executor_tokio::TokioExecutor::default()),
            "staged",
            OpWrite::default(),
        );
        oio::Write::write(&mut staged, Buffer::from("staged-data"))
            .await
            .unwrap();
        let (staged_file, temp_path) = match staged.inner.as_ref().unwrap() {
            FsLazyState::Position {
                file, temp_path, ..
            } => (file.clone(), temp_path.clone().unwrap()),
            FsLazyState::Append(_) => unreachable!(),
        };
        assert!(temp_path.exists());

        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(std::sync::Barrier::new(2));
        {
            let started_sync = started.clone();
            let release_sync = release.clone();
            let sync_fut = staged_file.sync_all_with(move |_| {
                started_sync.notify_one();
                release_sync.wait();
                Err(std::io::Error::other("cancelled sync eio"))
            });
            tokio::pin!(sync_fut);
            tokio::select! {
                _ = &mut sync_fut => unreachable!("sync must wait on barrier"),
                _ = started.notified() => {}
            }
        }
        release.wait();

        let err = oio::Write::write(&mut staged, Buffer::from("more"))
            .await
            .unwrap_err();
        assert!(!err.is_temporary());
        assert!(!temp_path.exists(), "staged temp file must be cleaned up");
        assert!(
            !root.join("staged").exists(),
            "target must not be published"
        );

        // 3. Linux direct-I/O FsLazyWriter must reject sub-alignment tails,
        // empty buffers, aligned chunks, and close before buffering.
        #[cfg(target_os = "linux")]
        {
            let direct_core = test_core(&root, None);
            let mut writer = FsWriter::create(&direct_core, "direct_tail", &OpWrite::default())
                .await
                .unwrap();
            writer.direct_io = Some(DirectIoAlignment::new_for_test(4096, 4096));
            let direct_file = writer.f.clone();
            let mut direct_lazy = FsLazyWriter {
                core: direct_core,
                executor: Executor::with(opendal_executor_tokio::TokioExecutor::default()),
                path: "direct_tail".to_string(),
                op: OpWrite::default(),
                inner: Some(FsLazyState::Position {
                    writer: oio::PositionWriter::new(
                        Executor::with(opendal_executor_tokio::TokioExecutor::default()),
                        writer,
                        1,
                    ),
                    file: direct_file.clone(),
                    temp_path: None,
                    direct_buffer: Some(DirectWriteBuffer {
                        offset_align: 4096,
                        tail: Bytes::new(),
                        tail_started: false,
                    }),
                }),
            };

            oio::Write::write(&mut direct_lazy, Buffer::from("hello"))
                .await
                .unwrap();
            oio::Write::close(&mut direct_lazy).await.unwrap();
            assert_eq!(std::fs::read(root.join("direct_tail")).unwrap(), b"hello");

            let err = direct_file
                .sync_all_with(|_| Err(std::io::Error::other("direct sync eio")))
                .await
                .unwrap_err();
            assert!(!err.is_temporary());

            // Sub-alignment tail (< 4096 bytes) must fail immediately.
            let err = oio::Write::write(&mut direct_lazy, Buffer::from("tail"))
                .await
                .unwrap_err();
            assert!(!err.is_temporary());
            // Empty write must also fail immediately.
            let err = oio::Write::write(&mut direct_lazy, Buffer::new())
                .await
                .unwrap_err();
            assert!(!err.is_temporary());
            // Aligned write must fail immediately.
            let err = oio::Write::write(&mut direct_lazy, Buffer::from(vec![b'x'; 4096]))
                .await
                .unwrap_err();
            assert!(!err.is_temporary());
            // Close must fail immediately without mutating the file.
            let err = oio::Write::close(&mut direct_lazy).await.unwrap_err();
            assert!(!err.is_temporary());
            assert_eq!(std::fs::read(root.join("direct_tail")).unwrap(), b"hello");
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn test_direct_io_cancelled_close_rejects_further_writes_and_allows_close_retry() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let root = temp_dir.path().join("root");
        std::fs::create_dir(&root).unwrap();

        let core = Arc::new(FsCore {
            info: ServiceInfo::new(crate::FS_SCHEME, root.to_string_lossy(), ""),
            capability: Capability::default(),
            root: root.clone(),
            atomic_write_dir: None,
            direct_io: true,
            buf_pool: crate::pooled_buf::PooledBuf::new(1),
        });
        let mut lazy = FsLazyWriter::new(
            core,
            Executor::with(opendal_executor_tokio::TokioExecutor::default()),
            "direct_real",
            OpWrite::default(),
        );

        match oio::Write::write(&mut lazy, Buffer::from("hello")).await {
            Ok(()) => {}
            // Skip gracefully on filesystems without O_DIRECT support (e.g. tmpfs).
            Err(err) if err.kind() == ErrorKind::Unsupported => return,
            Err(err) => panic!("unexpected O_DIRECT open/write error: {err:?}"),
        }

        let direct_file = match lazy.inner.as_ref().unwrap() {
            FsLazyState::Position { file, .. } => file.clone(),
            FsLazyState::Append(_) => unreachable!(),
        };

        // Cancel close while set_len blocks the unaligned tail write.
        let set_len_started = Arc::new(tokio::sync::Notify::new());
        let set_len_release = Arc::new(std::sync::Barrier::new(2));
        {
            let started = set_len_started.clone();
            let release = set_len_release.clone();
            let set_len_fut = direct_file.set_len_with(move |_| {
                started.notify_one();
                release.wait();
                Ok(())
            });
            tokio::pin!(set_len_fut);
            tokio::select! {
                _ = &mut set_len_fut => unreachable!("set_len must wait on barrier"),
                _ = set_len_started.notified() => {}
            }
        }
        {
            let close_fut = oio::Write::close(&mut lazy);
            tokio::pin!(close_fut);
            // The first poll starts the tail write and waits for set_len.
            let poll =
                std::future::poll_fn(|cx| std::task::Poll::Ready(close_fut.as_mut().poll(cx)))
                    .await;
            assert!(
                poll.is_pending(),
                "close must pause while pending set_len holds write_all_at"
            );
        }
        set_len_release.wait();

        // Further writes (unaligned, empty, or aligned) must be rejected before
        // buffering or issuing an unaligned O_DIRECT pwrite (EINVAL).
        for buf in [
            Buffer::from("more"),
            Buffer::new(),
            Buffer::from(vec![b'x'; 4096]),
        ] {
            let err = oio::Write::write(&mut lazy, buf).await.unwrap_err();
            assert!(!err.is_temporary());
        }

        // Cancel the retry after truncation but before sync_all so the tail
        // has advanced the logical offset and the writer is still open.
        {
            let _guard = direct_file.sync_state.lock().await;
            let mut close = Box::pin(oio::Write::close(&mut lazy));
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    assert!(poll_once(&mut close).is_pending());
                    if direct_file.file.metadata().unwrap().len() == 5 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }
        assert_eq!(std::fs::read(root.join("direct_real")).unwrap(), b"hello");

        // Simulate cancellation during a successful sync_all.
        let sync_started = Arc::new(tokio::sync::Notify::new());
        let sync_release = Arc::new(std::sync::Barrier::new(2));
        {
            let started = sync_started.clone();
            let release = sync_release.clone();
            let sync_fut = direct_file.sync_all_with(move |_| {
                started.notify_one();
                release.wait();
                Ok(())
            });
            tokio::pin!(sync_fut);
            tokio::select! {
                _ = &mut sync_fut => unreachable!("sync must wait on barrier"),
                _ = sync_started.notified() => {}
            }
        }
        sync_release.wait();

        // Draining the cancelled sync must not reopen the writer for new data.
        let err = oio::Write::write(&mut lazy, Buffer::from("after-sync"))
            .await
            .unwrap_err();
        assert!(!err.is_temporary());
        let err = oio::Write::write(&mut lazy, Buffer::from(vec![b'y'; 4096]))
            .await
            .unwrap_err();
        assert!(!err.is_temporary());

        let meta = oio::Write::close(&mut lazy).await.unwrap();
        assert_eq!(meta.content_length(), 5);
        assert_eq!(std::fs::read(root.join("direct_real")).unwrap(), b"hello");
        let err = oio::Write::close(&mut lazy).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_direct_io_detached_tail_write_cannot_extend_file_after_set_len() {
        let rt_a = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let rt_b = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();

        let temp_dir = tempfile::TempDir::new().unwrap();
        let root = temp_dir.path().join("root");
        std::fs::create_dir(&root).unwrap();

        let core = Arc::new(FsCore {
            info: ServiceInfo::new(crate::FS_SCHEME, root.to_string_lossy(), ""),
            capability: Capability::default(),
            root: root.clone(),
            atomic_write_dir: None,
            direct_io: true,
            buf_pool: crate::pooled_buf::PooledBuf::new(1),
        });
        let mut lazy = FsLazyWriter::new(
            core,
            Executor::with(opendal_executor_tokio::TokioExecutor::default()),
            "direct_detached",
            OpWrite::default(),
        );

        let opened = rt_a.block_on(async {
            match oio::Write::write(&mut lazy, Buffer::from("hello")).await {
                Ok(()) => true,
                // Skip gracefully on filesystems without O_DIRECT support (e.g. tmpfs).
                Err(err) if err.kind() == ErrorKind::Unsupported => false,
                Err(err) => panic!("unexpected O_DIRECT open/write error: {err:?}"),
            }
        });
        if !opened {
            return;
        }

        let direct_file = match lazy.inner.as_ref().unwrap() {
            FsLazyState::Position { file, .. } => file.clone(),
            FsLazyState::Append(_) => unreachable!(),
        };

        // Occupy runtime A's only blocking worker before submitting close().
        let (blocker_started_tx, blocker_started_rx) = std::sync::mpsc::channel();
        let (blocker_release_tx, blocker_release_rx) = std::sync::mpsc::channel();
        let mut blocker_release = ReleaseOnDrop(Some(blocker_release_tx));
        let blocker_task = rt_a.spawn_blocking(move || {
            let _ = blocker_started_tx.send(());
            let _ = blocker_release_rx.recv();
        });
        blocker_started_rx.recv().unwrap();

        // Poll close() on runtime A until the unaligned 5-byte tail write task
        // has acquired its write_lock read permit and queued its padded pwrite
        // behind the occupied blocking worker, then cancel close().
        rt_a.block_on(async {
            let close_fut = oio::Write::close(&mut lazy);
            tokio::pin!(close_fut);
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            loop {
                let poll =
                    std::future::poll_fn(|cx| std::task::Poll::Ready(close_fut.as_mut().poll(cx)))
                        .await;
                assert!(
                    poll.is_pending(),
                    "close on runtime A must wait while blocking worker is busy"
                );
                if direct_file.write_lock.try_write().is_err() {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "timed out waiting for runtime A tail write to acquire write_lock"
                );
                tokio::task::yield_now().await;
            }
        });

        // Retry close() on runtime B: FsLazyWriter re-submits the 5-byte tail
        // on runtime B, then set_len(5) must wait until runtime A's detached
        // padded write finishes so it cannot re-extend the file after truncation.
        let (close_b_parked_tx, close_b_parked_rx) = std::sync::mpsc::channel();
        let close_b_finished = Arc::new(AtomicBool::new(false));
        let close_b_thread = {
            let finished = close_b_finished.clone();
            let direct_file = direct_file.clone();
            std::thread::spawn(move || {
                rt_b.block_on(async move {
                    let close_fut = oio::Write::close(&mut lazy);
                    tokio::pin!(close_fut);
                    // Drive runtime B until T2 completes and close_fut queues
                    // its exclusive write_owned() waiter (blocking try_read()).
                    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                    loop {
                        let poll = std::future::poll_fn(|cx| {
                            std::task::Poll::Ready(close_fut.as_mut().poll(cx))
                        })
                        .await;
                        assert!(
                            poll.is_pending(),
                            "close on runtime B must wait for detached padded write on runtime A"
                        );
                        if direct_file.write_lock.try_read().is_err() {
                            break;
                        }
                        assert!(
                            std::time::Instant::now() < deadline,
                            "timed out waiting for runtime B set_len to queue write_lock waiter"
                        );
                        tokio::task::spawn_blocking(|| {}).await.unwrap();
                        tokio::task::yield_now().await;
                    }
                    assert!(direct_file.write_lock.try_write().is_err());
                    assert!(direct_file.write_lock.try_read().is_err());
                    let _ = close_b_parked_tx.send(());
                    let meta = close_fut.await.unwrap();
                    finished.store(true, Ordering::Release);
                    meta
                })
            })
        };

        close_b_parked_rx.recv().unwrap();
        assert!(!close_b_finished.load(Ordering::Acquire));

        // Release runtime A so the detached padded write runs and finishes,
        // allowing runtime B's set_len(5) and sync_all() to complete afterward.
        blocker_release.release();
        rt_a.block_on(blocker_task).unwrap();
        // Drain runtime A's blocking pool to ensure every detached task finished.
        rt_a.block_on(async { tokio::task::spawn_blocking(|| {}).await.unwrap() });

        let meta = close_b_thread.join().unwrap();
        assert_eq!(meta.content_length(), 5);
        assert_eq!(
            std::fs::read(root.join("direct_detached")).unwrap(),
            b"hello"
        );
    }

    struct ReleaseOnDrop(Option<std::sync::mpsc::Sender<()>>);

    impl ReleaseOnDrop {
        fn release(&mut self) {
            if let Some(tx) = self.0.take() {
                let _ = tx.send(());
            }
        }
    }

    impl Drop for ReleaseOnDrop {
        fn drop(&mut self) {
            self.release();
        }
    }

    #[test]
    fn test_ordinary_detached_write_cannot_corrupt_subsequent_overwrite() {
        let rt_a = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let rt_b = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();

        let temp_dir = tempfile::TempDir::new().unwrap();
        let root = temp_dir.path().join("root");
        std::fs::create_dir(&root).unwrap();

        let core = test_core(&root, None);
        let mut lazy = FsLazyWriter::new(
            core,
            Executor::with(opendal_executor_tokio::TokioExecutor::default()),
            "ordinary_detached",
            OpWrite::default(),
        );

        rt_a.block_on(lazy.open()).unwrap();

        let position_file = match lazy.inner.as_ref().unwrap() {
            FsLazyState::Position { file, .. } => file.clone(),
            FsLazyState::Append(_) => unreachable!(),
        };

        // 1. Occupy runtime A's only blocking worker before submitting the write.
        let (blocker_started_tx, blocker_started_rx) = std::sync::mpsc::channel();
        let (blocker_release_tx, blocker_release_rx) = std::sync::mpsc::channel();
        let mut blocker_release = ReleaseOnDrop(Some(blocker_release_tx));
        let blocker_task = rt_a.spawn_blocking(move || {
            let _ = blocker_started_tx.send(());
            let _ = blocker_release_rx.recv();
        });
        blocker_started_rx.recv().unwrap();

        // Poll write() on runtime A until it holds a
        // write_lock read permit and is queued behind the blocker, then cancel.
        rt_a.block_on(async {
            let write_fut = oio::Write::write(&mut lazy, Buffer::from("hello"));
            tokio::pin!(write_fut);
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            loop {
                let poll =
                    std::future::poll_fn(|cx| std::task::Poll::Ready(write_fut.as_mut().poll(cx)))
                        .await;
                assert!(
                    poll.is_pending(),
                    "write on runtime A must wait while blocking worker is busy"
                );
                if position_file.write_lock.try_write().is_err() {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "timed out waiting for runtime A write to acquire write_lock"
                );
                tokio::task::yield_now().await;
            }
        });

        // 2. Retry write() and close() on runtime B: sync_all must wait for runtime A's
        // detached write before completing close().
        let (close_b_parked_tx, close_b_parked_rx) = std::sync::mpsc::channel();
        let close_b_finished = Arc::new(AtomicBool::new(false));
        let close_b_thread =
            {
                let finished = close_b_finished.clone();
                let position_file = position_file.clone();
                std::thread::spawn(move || {
                    rt_b.block_on(async move {
                    oio::Write::write(&mut lazy, Buffer::from("hello")).await.unwrap();
                    let close_fut = oio::Write::close(&mut lazy);
                    tokio::pin!(close_fut);
                    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                    loop {
                        let poll = std::future::poll_fn(|cx| {
                            std::task::Poll::Ready(close_fut.as_mut().poll(cx))
                        })
                        .await;
                        assert!(
                            poll.is_pending(),
                            "close on runtime B must wait for detached write on runtime A"
                        );
                        if position_file.write_lock.try_read().is_err() {
                            break;
                        }
                        assert!(
                            std::time::Instant::now() < deadline,
                            "timed out waiting for runtime B sync_all to queue write_lock waiter"
                        );
                        tokio::task::spawn_blocking(|| {}).await.unwrap();
                        tokio::task::yield_now().await;
                    }
                    assert!(position_file.write_lock.try_write().is_err());
                    assert!(position_file.write_lock.try_read().is_err());
                    let _ = close_b_parked_tx.send(());
                    let meta = close_fut.await.unwrap();
                    finished.store(true, Ordering::Release);
                    meta
                })
                })
            };

        close_b_parked_rx.recv().unwrap();
        assert!(!close_b_finished.load(Ordering::Acquire));

        // 3. Release runtime A, let runtime B finish close(), then overwrite
        // the file in place with "new" and confirm no detached write restores "hello".
        blocker_release.release();
        rt_a.block_on(blocker_task).unwrap();
        let meta = close_b_thread.join().unwrap();
        assert_eq!(meta.content_length(), 5);
        assert_eq!(
            std::fs::read(root.join("ordinary_detached")).unwrap(),
            b"hello"
        );

        let op = operator(&root, None);
        rt_a.block_on(async {
            op.write("ordinary_detached", "new").await.unwrap();
            tokio::task::spawn_blocking(|| {}).await.unwrap();
        });
        assert_eq!(
            std::fs::read(root.join("ordinary_detached")).unwrap(),
            b"new"
        );
    }
}
