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

use std::sync::Arc;

use super::core::{OpenHandle, SftpCore, is_eof, is_not_found, parse_sftp_error, to_metadata};
use opendal_core::raw::oio;
use opendal_core::raw::oio::Entry;
use opendal_core::{Error, ErrorKind, Metadata, MetadataBuilder, Result};
use russh_sftp::protocol::File;

pub enum SftpLister {
    Pending { core: Arc<SftpCore>, path: String },
    Loaded(std::vec::IntoIter<Entry>),
}

impl SftpLister {
    pub fn new(core: Arc<SftpCore>, path: &str) -> Self {
        Self::Pending {
            core,
            path: path.to_owned(),
        }
    }

    // Recursive and glob walks keep parent listers alive while descending.
    // Release the checkout before yielding so they cannot exhaust the pool.
    async fn load(core: &SftpCore, path: &str) -> Result<Vec<Entry>> {
        let conn = Arc::new(core.connect().await?);
        let dir = match OpenHandle::open_dir(conn, core.remote_path(path).into()).await {
            Ok(dir) => dir,
            Err(err) if is_not_found(&err) => return Ok(Vec::new()),
            Err(err) => return Err(parse_sftp_error(err)),
        };
        let prefix = if path == "/" { "" } else { path };
        let mut entries = Vec::new();
        let mut found_self = false;
        loop {
            let batch = match dir.client().sftp.readdir(dir.handle().clone()).await {
                Ok(batch) => batch,
                Err(err) if is_eof(&err) => break,
                Err(err) => return Err(parse_sftp_error(err)),
            };
            for file in batch.files {
                match file.filename.as_bytes() {
                    b".." => continue,
                    b"." => {
                        found_self = true;
                        let mut metadata = MetadataBuilder::dir();
                        if let Some(modified) = to_metadata(&file.attrs)?.last_modified() {
                            metadata.last_modified(modified);
                        }
                        entries.push(dir_entry(prefix, metadata.build()));
                    }
                    _ => entries.push(map_entry(prefix, file)?),
                }
            }
        }
        dir.close().await?;
        // OpenSSH for Windows omits the directory's own entry.
        if !found_self {
            entries.push(dir_entry(prefix, MetadataBuilder::dir().build()));
        }
        Ok(entries)
    }
}

impl oio::List for SftpLister {
    async fn next(&mut self) -> Result<Option<Entry>> {
        match self {
            Self::Loaded(entries) => Ok(entries.next()),
            Self::Pending { core, path } => {
                // Cancellation drops the unfinished handle and partial results.
                // A retry starts at OPENDIR before any entries have escaped.
                let mut entries = Self::load(core, path).await?.into_iter();
                let first = entries.next();
                *self = Self::Loaded(entries);
                Ok(first)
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
    use crate::test_server::{ControlledReaddir, Faults, TestServer};

    fn file(name: &[u8], attrs: FileAttributes) -> File {
        File {
            filename: name.to_vec().into(),
            longname: String::new(),
            attrs,
        }
    }

    #[tokio::test]
    async fn interrupted_load_restarts_without_exposing_the_first_batch() {
        for cancel in [true, false] {
            let controlled = Arc::new(ControlledReaddir::default());
            let server = TestServer::start(Faults {
                controlled_readdir: Some(controlled.clone()),
                ..Default::default()
            })
            .await;
            let mut lister = SftpLister::new(Arc::new(server.core()), "dir/");
            {
                let mut first = Box::pin(oio::List::next(&mut lister));
                tokio::select! {
                    _ = controlled.started.notified() => {}
                    result = &mut first => panic!("exposed a partial directory: {result:?}"),
                    _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("missing second readdir"),
                }
                if !cancel {
                    controlled.release.notify_one();
                    let err = first.await.unwrap_err();
                    assert_eq!(err.kind(), ErrorKind::PermissionDenied);
                    assert!(!err.is_temporary());
                }
            }
            let mut paths = Vec::new();
            while let Some(entry) = oio::List::next(&mut lister).await.unwrap() {
                paths.push(entry.path().to_owned());
            }
            assert_eq!(paths, ["dir/a", "dir/"]);
            assert_eq!(server.connections(), 2);
        }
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
