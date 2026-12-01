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

use std::collections::VecDeque;

use log::debug;
use russh_sftp::client::error::Error as SftpClientError;
use russh_sftp::protocol::File;
use russh_sftp::protocol::Name;
use tokio::task::JoinHandle;

use super::core::OpenHandle;
use super::core::is_eof;
use super::core::parse_sftp_error;
use super::core::to_metadata;
use opendal_core::Error;
use opendal_core::ErrorKind;
use opendal_core::Metadata;
use opendal_core::MetadataBuilder;
use opendal_core::Result;
use opendal_core::raw::oio;
use opendal_core::raw::oio::Entry;

pub struct SftpLister {
    /// `None` once the server has returned the last entry.
    dir: Option<OpenHandle>,
    /// A sent `readdir` request. The server moves past its entries when it
    /// replies, so a call after a cancelled one must wait for this request.
    pending: Option<JoinHandle<Result<Name, SftpClientError>>>,
    prefix: String,
    entries: VecDeque<File>,
    /// Whether the listed directory itself has been returned.
    returned_dir: bool,
}

impl SftpLister {
    pub fn new(dir: OpenHandle, path: &str) -> Self {
        let prefix = if path == "/" { "" } else { path };

        SftpLister {
            dir: Some(dir),
            pending: None,
            prefix: prefix.to_string(),
            entries: VecDeque::new(),
            returned_dir: false,
        }
    }

    /// Reads the next batch of entries. Returns `false` at the end of the directory.
    async fn read_batch(&mut self) -> Result<bool> {
        let Some(dir) = self.dir.as_ref() else {
            return Ok(false);
        };
        let pending = self.pending.get_or_insert_with(|| {
            let conn = dir.connection().clone();
            let handle = dir.handle().clone();
            dir.client()
                .runtime
                .spawn(async move { conn.sftp.readdir(handle).await })
        });
        let result = pending.await.map_err(|err| {
            Error::new(ErrorKind::Unexpected, "sftp readdir task failed").set_source(err)
        });
        self.pending = None;
        match result? {
            Ok(name) => {
                self.entries.extend(name.files);
                Ok(true)
            }
            Err(err) if is_eof(&err) => {
                if let Some(dir) = self.dir.take()
                    && let Err(err) = dir.close().await
                {
                    // All entries have been read, so a failed close loses nothing.
                    debug!("failed to close SFTP directory after listing: {err}");
                }
                Ok(false)
            }
            Err(err) => Err(parse_sftp_error(err)),
        }
    }
}

impl Drop for SftpLister {
    fn drop(&mut self) {
        // The reply would advance the server's position in the directory.
        // Nothing reads it now, so the connection state is unknown.
        if let Some(pending) = self.pending.take()
            && !pending.is_finished()
        {
            pending.abort();
            if let Some(dir) = &self.dir {
                dir.client().retire();
            }
        }
    }
}

impl oio::List for SftpLister {
    async fn next(&mut self) -> Result<Option<Entry>> {
        loop {
            let Some(file) = self.entries.pop_front() else {
                if self.read_batch().await? {
                    continue;
                }
                // OpenSSH for Windows does not return `.`, but a listing
                // must include the directory itself.
                if !self.returned_dir {
                    self.returned_dir = true;
                    return Ok(Some(dir_entry(
                        &self.prefix,
                        MetadataBuilder::dir().build(),
                    )));
                }
                return Ok(None);
            };

            match file.filename.as_bytes() {
                b".." => continue,
                b"." => {
                    self.returned_dir = true;
                    let mut metadata = MetadataBuilder::dir();
                    if let Some(modified) = to_metadata(&file.attrs)?.last_modified() {
                        metadata.last_modified(modified);
                    }
                    return Ok(Some(dir_entry(&self.prefix, metadata.build())));
                }
                _ => return map_entry(&self.prefix, file).map(Some),
            }
        }
    }
}

fn dir_entry(prefix: &str, metadata: Metadata) -> Entry {
    let path = if prefix.is_empty() { "/" } else { prefix };
    Entry::new(path, metadata)
}

fn map_entry(prefix: &str, file: File) -> Result<Entry> {
    let filename = file
        .filename
        .into_string()
        .map_err(|_| Error::new(ErrorKind::Unexpected, "sftp filename is not valid utf-8"))?;
    let suffix = if file.attrs.file_type().is_dir() {
        "/"
    } else {
        ""
    };
    let path = format!("{prefix}{filename}{suffix}");

    Ok(Entry::new(path.as_str(), to_metadata(&file.attrs)?))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use opendal_core::EntryMode;
    use russh_sftp::protocol::FileAttributes;

    use super::*;
    use crate::test_server::{Faults, TestServer};

    fn file(name: &[u8], attrs: FileAttributes) -> File {
        File {
            filename: name.to_vec().into(),
            longname: String::new(),
            attrs,
        }
    }

    #[tokio::test]
    async fn dropping_a_lister_with_a_pending_readdir_retires_the_connection() {
        let server = TestServer::start(Faults {
            stall_readdir: true,
            ..Default::default()
        })
        .await;
        let conn = Arc::new(server.core(None).connect().await.unwrap());
        let dir = OpenHandle::open_dir(conn.clone(), ".".into())
            .await
            .unwrap();
        let mut lister = SftpLister::new(dir, "dir/");

        tokio::time::timeout(Duration::from_millis(100), oio::List::next(&mut lister))
            .await
            .unwrap_err();
        assert!(!conn.is_retired());
        drop(lister);
        assert!(conn.is_retired());
    }

    #[test]
    fn map_entry_handles_missing_permissions() {
        let entry = map_entry("dir/", file(b"entry", FileAttributes::empty())).unwrap();
        assert_eq!(entry.path(), "dir/entry");
        assert_eq!(entry.mode(), EntryMode::Unknown);
    }

    #[test]
    fn map_entry_maps_directory_and_file() {
        let dir = FileAttributes {
            permissions: Some(0o040_755),
            ..FileAttributes::empty()
        };
        let dir_entry = map_entry("prefix/", file(b"sub", dir)).unwrap();
        assert_eq!(dir_entry.path(), "prefix/sub/");
        assert_eq!(dir_entry.mode(), EntryMode::DIR);

        let regular = FileAttributes {
            permissions: Some(0o100_644),
            size: Some(42),
            ..FileAttributes::empty()
        };
        let file_entry = map_entry("prefix/", file(b"data.bin", regular)).unwrap();
        assert_eq!(file_entry.path(), "prefix/data.bin");
        assert_eq!(file_entry.mode(), EntryMode::FILE);
        assert_eq!(file_entry.metadata().content_length(), 42);
    }

    #[test]
    fn map_entry_rejects_non_utf8_filename_without_panic() {
        let err = map_entry("", file(b"bad-\xff-name", FileAttributes::empty()))
            .expect_err("non-utf8 filename must return an error");
        assert_eq!(err.kind(), ErrorKind::Unexpected);
    }

    #[test]
    fn dir_entry_uses_root_for_empty_prefix() {
        assert_eq!(dir_entry("", MetadataBuilder::dir().build()).path(), "/");
        assert_eq!(
            dir_entry("dir/", MetadataBuilder::dir().build()).path(),
            "dir/"
        );
    }
}
