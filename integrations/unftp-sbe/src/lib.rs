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

//! `unftp-sbe-opendal` is an [unftp](https://crates.io/crates/unftp) `StorageBackend` implementation using opendal.
//!
//! This crate can help you to access ANY storage services with the same ftp API.
//!
//! # Example
//!
//! This example demonstrates how to use `unftp-sbe-opendal` with the `S3` service.
//!
//! ```no_run
//! use anyhow::Result;
//! use opendal::Operator;
//! use opendal::services;
//! use unftp_sbe_opendal::OpendalStorage;
//!
//! #[tokio::main]
//! async fn main() -> Result<()> {
//!     // Create any service desired
//!     let op = opendal::Operator::from_iter::<services::S3>(
//!         [
//!             ("bucket".to_string(), "my_bucket".to_string()),
//!             ("access_key_id".to_string(), "my_access_key".to_string()),
//!             ("secret_access_key".to_string(), "my_secret_key".to_string()),
//!             ("endpoint".to_string(), "my_endpoint".to_string()),
//!             ("region".to_string(), "my_region".to_string()),
//!         ],
//!     )?;
//!
//!     // Wrap the operator with `OpendalStorage`
//!     let backend = OpendalStorage::new(op);
//!
//!     // Build the actual unftp server
//!     let server = libunftp::ServerBuilder::new(Box::new(move || backend.clone())).build()?;
//!
//!     // Start the server
//!     server.listen("0.0.0.0:0").await?;
//!
//!     Ok(())
//! }
//! ```

use std::fmt::Debug;
use std::path::{Path, PathBuf};

use opendal::Operator;
use unftp_core::auth::UserDetail;
use unftp_core::storage::{self, Error, Metadata, StorageBackend};

use futures::StreamExt;
use tokio::io::AsyncReadExt;
use tokio_util::compat::FuturesAsyncReadCompatExt;

#[derive(Debug, Clone)]
pub struct OpendalStorage {
    op: Operator,
}

impl OpendalStorage {
    pub fn new(op: Operator) -> Self {
        Self { op }
    }
}

/// A wrapper around [`opendal::Metadata`] to implement [`storage::Metadata`].
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct OpendalMetadata(opendal::Metadata);

impl storage::Metadata for OpendalMetadata {
    fn len(&self) -> u64 {
        self.0.content_length()
    }

    fn is_dir(&self) -> bool {
        self.0.is_dir()
    }

    fn is_file(&self) -> bool {
        self.0.is_file()
    }

    fn is_symlink(&self) -> bool {
        false
    }

    fn modified(&self) -> storage::Result<std::time::SystemTime> {
        // A backend that reports no modification time stays unknown here.
        // Listing output renders such entries without a timestamp instead.
        self.0
            .last_modified()
            .map(Into::into)
            .ok_or_else(|| storage::ErrorKind::LocalError.into())
    }

    fn gid(&self) -> u32 {
        0
    }

    fn uid(&self) -> u32 {
        0
    }
}

fn convert_err(err: opendal::Error) -> Error {
    let kind = match err.kind() {
        opendal::ErrorKind::NotFound | opendal::ErrorKind::AlreadyExists => {
            storage::ErrorKind::PermanentFileNotAvailable
        }
        opendal::ErrorKind::PermissionDenied => storage::ErrorKind::PermissionDenied,
        _ => storage::ErrorKind::LocalError,
    };
    Error::new(kind, err)
}

/// Format one listing entry for `LIST` and `STAT`.
///
/// Entries with a known modification time use the `ls`-style line from
/// [`storage::Fileinfo`]. Entries without one use the MLST fact line instead
/// (`type=file;size=5; f.txt`, with `modify` omitted), so the line stays
/// parseable without inventing a timestamp.
fn format_entry(fi: &storage::Fileinfo<PathBuf, OpendalMetadata>) -> String {
    if fi.metadata.modified().is_ok() {
        return fi.to_string();
    }

    let kind = if fi.metadata.is_dir() {
        "type=dir"
    } else {
        "type=file"
    };
    let name = fi
        .path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    format!("{kind};size={}; {name}", fi.metadata.len())
}

/// Convert an FTP path into a lexically normalized OpenDAL path.
///
/// Collapses `.` and `..` segments and clamps `..` at the FTP root (`/`).
/// Returns `"/"` for the root; otherwise returns a relative path without a
/// leading `/` and with a trailing `/` preserved for directory paths
/// (including paths ending in `.` or `..`).
fn convert_path(path: &Path) -> storage::Result<String> {
    let raw = path.to_str().ok_or_else(|| {
        Error::new(
            storage::ErrorKind::LocalError,
            "Path is not a valid UTF-8 string",
        )
    })?;

    let mut segments = Vec::new();
    let mut is_dir = false;

    for segment in raw.split('/') {
        match segment {
            "" => {}
            "." => {
                is_dir = true;
            }
            ".." => {
                segments.pop();
                is_dir = true;
            }
            name => {
                segments.push(name);
                is_dir = false;
            }
        }
    }

    if segments.is_empty() {
        return Ok("/".to_string());
    }

    let mut normalized = segments.join("/");
    if is_dir || raw.ends_with('/') {
        normalized.push('/');
    }
    Ok(normalized)
}

async fn copy_read_write_loop<R>(
    input: &mut R,
    output: &mut opendal::Writer,
) -> storage::Result<u64>
where
    R: tokio::io::AsyncRead + Unpin + ?Sized,
{
    const COPY_BUFFER_SIZE: usize = 256 * 1024;

    let mut copied = 0u64;
    let mut buf = vec![0u8; COPY_BUFFER_SIZE];
    let mut filled = 0;

    loop {
        let n = input.read(&mut buf[filled..]).await.map_err(|err| {
            Error::new(
                storage::ErrorKind::LocalError,
                format!("Failed to read data: {err}"),
            )
        })?;
        if n == 0 {
            if filled > 0 {
                output.write(buf[..filled].to_vec()).await.map_err(|err| {
                    Error::new(
                        storage::ErrorKind::LocalError,
                        format!("Failed to write data: {err}"),
                    )
                })?;
                copied += filled as u64;
            }
            return Ok(copied);
        }

        filled += n;
        if filled == buf.len() {
            output.write(buf[..filled].to_vec()).await.map_err(|err| {
                Error::new(
                    storage::ErrorKind::LocalError,
                    format!("Failed to write data: {err}"),
                )
            })?;
            copied += filled as u64;
            filled = 0;
        }
    }
}

#[async_trait::async_trait]
impl<User: UserDetail> StorageBackend<User> for OpendalStorage {
    type Metadata = OpendalMetadata;

    async fn metadata<P: AsRef<Path> + Send + Debug>(
        &self,
        _: &User,
        path: P,
    ) -> storage::Result<Self::Metadata> {
        use opendal::ErrorKind::*;

        let path = convert_path(path.as_ref())?;
        let directory = format!("{}/", path.trim_end_matches('/'));

        // Try the path as a file first. Object stores only address directories
        // with a trailing `/`, so fall back to the directory form below.
        let mut stat_error = match self.op.stat(&path).await {
            Ok(metadata) => return Ok(OpendalMetadata(metadata)),
            Err(e) if matches!(e.kind(), NotFound | NotADirectory | IsADirectory) => e,
            Err(e) => return Err(convert_err(e)),
        };

        if !path.ends_with('/') {
            match self.op.stat(&directory).await {
                Ok(metadata) if metadata.is_dir() => return Ok(OpendalMetadata(metadata)),
                Ok(_) => {}
                Err(e) if matches!(e.kind(), NotFound | NotADirectory | IsADirectory) => {
                    stat_error = e;
                }
                Err(e) => return Err(convert_err(e)),
            }
        }

        // Object stores can serve implicit prefix directories that have no
        // directory entry of their own; probing needs the list capability.
        if !self.op.info().capability().list() {
            return Err(convert_err(stat_error));
        }
        match self.op.lister(&directory).await {
            Ok(mut entries) => match entries.next().await {
                Some(Ok(_)) => Ok(OpendalMetadata(opendal::MetadataBuilder::dir().build())),
                Some(Err(e)) if matches!(e.kind(), NotFound | NotADirectory | Unsupported) => {
                    Err(convert_err(stat_error))
                }
                Some(Err(e)) => Err(convert_err(e)),
                None => Err(convert_err(stat_error)),
            },
            Err(e) if matches!(e.kind(), NotFound | NotADirectory | Unsupported) => {
                Err(convert_err(stat_error))
            }
            Err(e) => Err(convert_err(e)),
        }
    }

    async fn list<P: AsRef<Path> + Send + Debug>(
        &self,
        _: &User,
        path: P,
    ) -> storage::Result<Vec<storage::Fileinfo<PathBuf, Self::Metadata>>>
    where
        Self::Metadata: storage::Metadata,
    {
        let path = convert_path(path.as_ref())?;
        let directory = format!("{}/", path.trim_end_matches('/'));
        let mut entries = self.op.list(&directory).await.map_err(convert_err)?;
        if entries.is_empty() && path != directory {
            // A listing can also name a single file.
            entries = self.op.list(&path).await.map_err(convert_err)?;
            entries.retain(|entry| entry.path() == path);
        } else {
            // OpenDAL can include the directory entry itself in a prefix listing.
            entries.retain(|entry| entry.path() != directory);
        }
        let ret = entries
            .into_iter()
            .map(|x| {
                let (path, metadata) = x.into_parts();
                storage::Fileinfo {
                    path: path.into(),
                    metadata: OpendalMetadata(metadata),
                }
            })
            .collect();
        Ok(ret)
    }

    async fn list_fmt<P: AsRef<Path> + Send + Debug>(
        &self,
        user: &User,
        path: P,
    ) -> storage::Result<std::io::Cursor<Vec<u8>>>
    where
        Self::Metadata: storage::Metadata + 'static,
    {
        let list = self.list(user, path).await?;
        let mut buffer = String::new();
        for fi in &list {
            buffer.push_str(&format_entry(fi));
            buffer.push_str("\r\n");
        }
        Ok(std::io::Cursor::new(buffer.into_bytes()))
    }

    async fn list_vec<P: AsRef<Path> + Send + Debug>(
        &self,
        user: &User,
        path: P,
    ) -> storage::Result<Vec<String>>
    where
        Self::Metadata: storage::Metadata + 'static,
    {
        let list = self.list(user, path.as_ref()).await?;
        if !list.is_empty() {
            return Ok(list.iter().map(format_entry).collect());
        }
        // `STAT` can name a single entry. An empty listing means the path
        // names an empty directory, whose own entry `list` filters out.
        // Fall back to the entry itself so the client can stat it.
        if path.as_ref().file_name().is_none() {
            return Ok(vec![]);
        }
        let metadata = self.metadata(user, path.as_ref()).await?;
        let entry = storage::Fileinfo {
            path: path.as_ref().to_path_buf(),
            metadata,
        };
        Ok(vec![format_entry(&entry)])
    }

    async fn get<P: AsRef<Path> + Send + Debug>(
        &self,
        _: &User,
        path: P,
        start_pos: u64,
    ) -> storage::Result<Box<dyn tokio::io::AsyncRead + Send + Sync + Unpin>> {
        let path = convert_path(path.as_ref())?;
        let reader = self
            .op
            .reader(&path)
            .await
            .map_err(convert_err)?
            .into_futures_async_read(start_pos..)
            .await
            .map_err(convert_err)?
            .compat();
        Ok(Box::new(reader))
    }

    async fn put<
        P: AsRef<Path> + Send + Debug,
        R: tokio::io::AsyncRead + Send + Sync + Unpin + 'static,
    >(
        &self,
        _: &User,
        mut input: R,
        path: P,
        start_pos: u64,
    ) -> storage::Result<u64> {
        let path = convert_path(path.as_ref())?;

        // libunftp sends nonzero `start_pos` for APPE, where it equals the
        // current file size. Silently overwriting there would corrupt data,
        // so writes at an offset require an append-capable backend and must
        // land exactly at the end of the existing file.
        let append = start_pos > 0;
        if append {
            if !self.op.info().capability().write_can_append() {
                return Err(Error::new(
                    storage::ErrorKind::CommandNotImplemented,
                    "the storage service does not support appending to an existing file",
                ));
            }
            match self.op.stat(&path).await {
                Ok(meta) if meta.content_length() == start_pos => {}
                Ok(_) => {
                    return Err(Error::new(
                        storage::ErrorKind::PermanentFileNotAvailable,
                        format!("start position {start_pos} does not match the size of {path}"),
                    ));
                }
                Err(err) => return Err(convert_err(err)),
            }
        }

        let writer = if append {
            self.op.writer_with(&path).append(true).await
        } else {
            self.op.writer(&path).await
        }
        .map_err(convert_err)?;

        let mut writer = writer;
        match copy_read_write_loop(&mut input, &mut writer).await {
            Ok(len) => match writer.close().await {
                Ok(_) => Ok(len),
                Err(close_err) => {
                    // A failed close can leave staged or multipart data behind.
                    // Abort it, but return the original close error.
                    let _ = writer.abort().await;
                    Err(convert_err(close_err))
                }
            },
            Err(copy_err) => {
                // The writer is still open, so abort it to discard buffered
                // and uploaded data. Some services do not support abort;
                // report that failure without hiding the original error.
                match writer.abort().await {
                    Ok(()) => Err(copy_err),
                    Err(abort_err) => Err(Error::new(
                        copy_err.kind(),
                        format!("{copy_err} AND failed to abort writer: {abort_err}"),
                    )),
                }
            }
        }
    }

    async fn del<P: AsRef<Path> + Send + Debug>(&self, _: &User, path: P) -> storage::Result<()> {
        let path = convert_path(path.as_ref())?;
        if path.ends_with('/') {
            return Err(Error::new(
                storage::ErrorKind::PermanentFileNotAvailable,
                format!("{path} is a directory"),
            ));
        }

        let meta = self.op.stat(&path).await.map_err(convert_err)?;
        if meta.is_dir() {
            return Err(Error::new(
                storage::ErrorKind::PermanentFileNotAvailable,
                format!("{path} is a directory"),
            ));
        }

        self.op.delete(&path).await.map_err(convert_err)
    }

    async fn mkd<P: AsRef<Path> + Send + Debug>(
        &self,
        user: &User,
        path: P,
    ) -> storage::Result<()> {
        let path = convert_path(path.as_ref())?;
        let name = path.trim_end_matches('/');

        // `create_dir` succeeds on an existing directory, and services that
        // keep `foo` and `foo/` as separate keys also create a directory next
        // to a file of the same name. MKD must fail in both cases.
        match self.metadata(user, name).await {
            Ok(_) => {
                return Err(Error::new(
                    storage::ErrorKind::PermanentFileNotAvailable,
                    format!("{path} already exists"),
                ));
            }
            Err(e) if e.kind() == storage::ErrorKind::PermanentFileNotAvailable => {}
            Err(e) => return Err(e),
        }

        self.op
            .create_dir(&format!("{name}/"))
            .await
            .map_err(convert_err)
    }

    async fn rename<P: AsRef<Path> + Send + Debug>(
        &self,
        _: &User,
        from: P,
        to: P,
    ) -> storage::Result<()> {
        let from = convert_path(from.as_ref())?;
        let to = convert_path(to.as_ref())?;

        if from == "/" || to == "/" {
            return Err(Error::new(
                storage::ErrorKind::PermanentFileNotAvailable,
                "cannot rename the FTP root directory",
            ));
        }

        let (from, to) = if from.ends_with('/') || to.ends_with('/') {
            let from_trimmed = from.trim_end_matches('/');
            let to_trimmed = to.trim_end_matches('/');
            // OpenDAL's `Operator::rename` rejects trailing slashes with
            // `IsADirectory`. Allow stripping trailing slashes only when the
            // source is a directory so file renames do not silently accept
            // directory-style paths.
            let from_dir = format!("{from_trimmed}/");
            let meta = self.op.stat(&from_dir).await.map_err(convert_err)?;
            if !meta.is_dir() {
                return Err(Error::new(
                    storage::ErrorKind::PermanentFileNotAvailable,
                    format!("{from} is not a directory"),
                ));
            }
            (from_trimmed, to_trimmed)
        } else {
            (from.as_str(), to.as_str())
        };

        self.op.rename(from, to).await.map_err(convert_err)
    }

    async fn rmd<P: AsRef<Path> + Send + Debug>(
        &self,
        user: &User,
        path: P,
    ) -> storage::Result<()> {
        let path = convert_path(path.as_ref())?;
        if path == "/" {
            return Err(Error::new(
                storage::ErrorKind::PermissionDenied,
                "cannot remove the FTP root directory",
            ));
        }

        // Recursive deletion without a trailing slash is a prefix match on
        // services such as memory and can remove siblings like `dd/`.
        let directory = format!("{}/", path.trim_end_matches('/'));
        self.cwd(user, directory.as_str()).await?;
        self.op
            .delete_with(&directory)
            .recursive(true)
            .await
            .map_err(convert_err)
    }

    async fn cwd<P: AsRef<Path> + Send + Debug>(&self, _: &User, path: P) -> storage::Result<()> {
        use opendal::ErrorKind::*;

        // Object stores only address directories with a trailing `/`.
        // Normalizing to root yields "/", which `trim_end_matches('/')`
        // preserves.
        let path = convert_path(path.as_ref())?;
        let directory = format!("{}/", path.trim_end_matches('/'));

        // The FTP root always exists; some backends cannot stat it.
        if directory == "/" {
            return Ok(());
        }

        match self.op.stat(&directory).await {
            Ok(meta) if meta.is_dir() => Ok(()),
            Ok(_) => Err(Error::new(
                storage::ErrorKind::PermanentDirectoryNotAvailable,
                format!("{directory} is not a directory"),
            )),
            Err(e) if matches!(e.kind(), NotFound | NotADirectory | Unsupported) => {
                // Object stores can serve implicit prefix directories that
                // have no directory entry of their own; probing needs the
                // list capability. The probe only reads the first entry.
                if !self.op.info().capability().list() {
                    return Err(Error::new(
                        storage::ErrorKind::PermanentDirectoryNotAvailable,
                        e,
                    ));
                }
                match self.op.lister(&directory).await {
                    Ok(mut entries) => match entries.next().await {
                        Some(Ok(_)) => Ok(()),
                        Some(Err(e))
                            if matches!(e.kind(), NotFound | NotADirectory | Unsupported) =>
                        {
                            Err(Error::new(
                                storage::ErrorKind::PermanentDirectoryNotAvailable,
                                e,
                            ))
                        }
                        Some(Err(e)) => Err(convert_err(e)),
                        None => Err(Error::new(
                            storage::ErrorKind::PermanentDirectoryNotAvailable,
                            e,
                        )),
                    },
                    Err(e) if matches!(e.kind(), NotFound | NotADirectory | Unsupported) => Err(
                        Error::new(storage::ErrorKind::PermanentDirectoryNotAvailable, e),
                    ),
                    Err(e) => Err(convert_err(e)),
                }
            }
            Err(e) => Err(convert_err(e)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_last_modified_returns_error() {
        let dir = OpendalMetadata(opendal::MetadataBuilder::dir().build());
        assert!(dir.modified().is_err());
        let file = OpendalMetadata(opendal::MetadataBuilder::file(5).build());
        assert!(file.modified().is_err());
    }

    #[test]
    fn known_last_modified_returns_time() {
        let ts = opendal::raw::Timestamp::new(1_700_000_000, 0).unwrap();
        let mut builder = opendal::MetadataBuilder::file(5);
        builder.last_modified(ts);
        let file = OpendalMetadata(builder.build());
        assert_eq!(file.modified().unwrap(), std::time::SystemTime::from(ts));
    }

    #[test]
    fn convert_err_maps_opendal_error_kinds() {
        let cases = [
            (
                opendal::ErrorKind::NotFound,
                storage::ErrorKind::PermanentFileNotAvailable,
            ),
            (
                opendal::ErrorKind::AlreadyExists,
                storage::ErrorKind::PermanentFileNotAvailable,
            ),
            (
                opendal::ErrorKind::PermissionDenied,
                storage::ErrorKind::PermissionDenied,
            ),
            (
                opendal::ErrorKind::Unexpected,
                storage::ErrorKind::LocalError,
            ),
            (
                opendal::ErrorKind::RateLimited,
                storage::ErrorKind::LocalError,
            ),
        ];

        for (input, expected) in cases {
            let err = convert_err(opendal::Error::new(input, "test error"));
            assert_eq!(err.kind(), expected, "opendal error kind {input:?}");
        }
    }

    #[test]
    fn convert_path_normalizes_dot_and_parent_segments() {
        let cases = [
            ("", "/"),
            ("/", "/"),
            ("///", "/"),
            (".", "/"),
            ("/.", "/"),
            ("/./", "/"),
            ("..", "/"),
            ("/..", "/"),
            ("/../..", "/"),
            ("/dir/..", "/"),
            ("/dir/../", "/"),
            ("/dir/../top.txt", "top.txt"),
            ("/../../escape.txt", "escape.txt"),
            ("/a/b/..", "a/"),
            ("/a/b/.", "a/b/"),
            ("/a/./b", "a/b"),
            ("/a/b/../c/", "a/c/"),
            ("/a/.hidden", "a/.hidden"),
            ("/a/..hidden", "a/..hidden"),
            ("dir/file.txt", "dir/file.txt"),
            ("dir/", "dir/"),
        ];

        for (input, expected) in cases {
            let actual = convert_path(Path::new(input)).expect("valid UTF-8 path");
            assert_eq!(actual, expected, "input path {input:?}");
        }
    }
}
