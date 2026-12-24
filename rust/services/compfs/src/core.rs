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

use std::future::Future;
use std::path::{Path, PathBuf};

use compio::buf::{IoBuf, IoVectoredBuf};
use compio::dispatcher::Dispatcher;

use opendal_core::raw::*;
use opendal_core::*;

// Wrapper type to avoid orphan rules
#[derive(Debug, Clone)]
pub struct CompfsBuffer(pub Vec<compio::bytes::Bytes>);

impl IoBuf for CompfsBuffer {
    fn as_init(&self) -> &[u8] {
        self.0.first().map_or(&[], |b| b.as_ref())
    }
}

impl From<CompfsBuffer> for opendal_core::Buffer {
    fn from(buf: CompfsBuffer) -> Self {
        buf.0.into()
    }
}

impl From<opendal_core::Buffer> for CompfsBuffer {
    fn from(mut buf: opendal_core::Buffer) -> Self {
        Self(buf.by_ref().collect())
    }
}

impl IoVectoredBuf for CompfsBuffer {
    fn iter_slice(&self) -> impl Iterator<Item = &[u8]> {
        self.0.iter().map(|b| b.as_ref())
    }
}

#[derive(Debug)]
pub(super) struct CompfsCore {
    pub info: ServiceInfo,
    pub capability: Capability,

    pub root: PathBuf,
    pub dispatcher: Dispatcher,
    pub buf_pool: oio::PooledBuf,
}

impl CompfsCore {
    pub fn prepare_path(&self, path: &str) -> Result<PathBuf> {
        confined_join(&self.root, path)
    }

    pub async fn dispatch<Fn, Fut, R>(&self, f: Fn) -> opendal_core::Result<R>
    where
        Fn: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = R> + 'static,
        R: Send + 'static,
    {
        self.dispatcher
            .dispatch(f)
            .map_err(|_| Error::new(ErrorKind::Unexpected, "compio spawn io task failed"))?
            .await
            .map_err(|_| Error::new(ErrorKind::Unexpected, "compio task cancelled"))
    }

    pub async fn exec<Fn, Fut, R>(&self, f: Fn) -> opendal_core::Result<R>
    where
        Fn: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = std::io::Result<R>> + 'static,
        R: Send + 'static,
    {
        self.dispatch(f).await?.map_err(new_std_io_error)
    }

    pub async fn exec_blocking<Fn, R>(&self, f: Fn) -> Result<R>
    where
        Fn: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        self.dispatcher
            .dispatch_blocking(f)
            .map_err(|_| Error::new(ErrorKind::Unexpected, "compio spawn blocking task failed"))?
            .await
            .map_err(|_| Error::new(ErrorKind::Unexpected, "compio task cancelled"))
    }
}

/// Ensure all parent directories of `path` exist.
///
/// `create_dir_all` returns `AlreadyExists` on both Unix and Windows when the
/// immediate parent exists as a non-directory. On Windows, a non-directory
/// higher up in the parent chain also surfaces as `NotFound` or `AlreadyExists`.
/// Reclassify those failures as `NotADirectory` while preserving the original
/// error as the source.
pub(crate) async fn ensure_parent_dir(path: &Path) -> std::io::Result<()> {
    let Some(parent) = path.parent() else {
        return Ok(());
    };
    if let Err(err) = compio::fs::create_dir_all(parent).await {
        let not_a_dir = (err.kind() == std::io::ErrorKind::AlreadyExists
            && compio::fs::metadata(parent)
                .await
                .is_ok_and(|meta| !meta.is_dir()))
            || {
                #[cfg(windows)]
                {
                    matches!(
                        err.kind(),
                        std::io::ErrorKind::NotFound | std::io::ErrorKind::AlreadyExists
                    ) && has_file_ancestor(parent).await
                }
                #[cfg(not(windows))]
                {
                    false
                }
            };
        if not_a_dir {
            return Err(std::io::Error::new(std::io::ErrorKind::NotADirectory, err));
        }
        return Err(err);
    }
    Ok(())
}

/// Classify an already-failed filesystem call on Windows.
///
/// The failed call is never retried. Windows reports a directory target as
/// `ERROR_ACCESS_DENIED`, and a regular file in a parent component as
/// `ERROR_PATH_NOT_FOUND` or, from `create_dir_all`, `ERROR_ALREADY_EXISTS`.
/// Unix reports these as `EISDIR` and `ENOTDIR`. A read-only metadata probe
/// after the failure tells us what the path is, so the error kind can be
/// mapped. The original error is kept as the source.
pub(crate) async fn refine_path_error(err: std::io::Error, path: &Path) -> std::io::Error {
    #[cfg(windows)]
    {
        use std::io::ErrorKind as IoKind;

        let kind = match err.kind() {
            IoKind::PermissionDenied
                if compio::fs::metadata(path)
                    .await
                    .is_ok_and(|meta| meta.is_dir()) =>
            {
                Some(IoKind::IsADirectory)
            }
            IoKind::NotFound | IoKind::AlreadyExists if has_file_ancestor(path).await => {
                Some(IoKind::NotADirectory)
            }
            _ => None,
        };
        if let Some(kind) = kind {
            return std::io::Error::new(kind, err);
        }
    }

    #[cfg(not(windows))]
    let _ = path;
    err
}

/// Returns whether the nearest existing ancestor of `path` is not a directory.
#[cfg(windows)]
pub(crate) async fn has_file_ancestor(path: &Path) -> bool {
    for ancestor in path.ancestors().skip(1) {
        if let Ok(meta) = compio::fs::metadata(ancestor).await {
            return !meta.is_dir();
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use rand::{RngExt, rng};

    use super::*;

    fn setup_buffer() -> (CompfsBuffer, usize, Bytes) {
        let mut rng = rng();

        let bs = (0..100)
            .map(|_| {
                let len = rng.random_range(1..100);
                let mut buf = vec![0; len];
                rng.fill(&mut buf[..]);
                Bytes::from(buf)
            })
            .collect::<Vec<_>>();

        let total_size = bs.iter().map(|b| b.len()).sum::<usize>();
        let total_content = bs.iter().flatten().copied().collect::<Bytes>();
        let buf = Buffer::from(bs);

        (CompfsBuffer::from(buf), total_size, total_content)
    }

    #[test]
    fn test_io_buf() {
        let (buf, _len, _bytes) = setup_buffer();
        let slice = IoBuf::as_init(&buf);

        assert_eq!(slice, buf.0.first().unwrap().as_ref())
    }

    #[test]
    fn test_io_vectored_buf() {
        let (buf, len, bytes) = setup_buffer();
        let collected = buf.iter_slice().flatten().copied().collect::<Bytes>();

        assert_eq!(buf.total_len(), len);
        assert_eq!(collected, bytes);
    }
}
