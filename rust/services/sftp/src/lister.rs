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

use super::core::OpenHandle;
use super::core::is_eof;
use super::core::parse_sftp_error;
use super::core::to_metadata;
use futures::future::BoxFuture;
use futures::lock::Mutex;
use log::debug;
use opendal_core::MetadataBuilder;
use opendal_core::Result;
use opendal_core::raw::oio;
use opendal_core::raw::oio::Entry;
use opendal_core::{Error, ErrorKind, Metadata};
use russh_sftp::client::rawsession::SftpResult;
use russh_sftp::protocol::File;
use russh_sftp::protocol::Name;

pub struct SftpLister {
    dir: DirState,
    prefix: String,
    entries: VecDeque<File>,
    /// Whether the listed directory itself has been returned.
    returned_dir: bool,
}

enum DirState {
    Idle(OpenHandle),
    /// A `readdir` request owns the handle until its reply arrives.
    // List requires Sync. Only next(&mut self) polls the future via get_mut.
    Reading(Mutex<BoxFuture<'static, (OpenHandle, SftpResult<Name>)>>),
    Done,
}

impl SftpLister {
    pub fn new(dir: OpenHandle, path: &str) -> Self {
        let prefix = if path == "/" { "" } else { path };

        SftpLister {
            dir: DirState::Idle(dir),
            prefix: prefix.to_string(),
            entries: VecDeque::new(),
            returned_dir: false,
        }
    }

    async fn read_batch(&mut self) -> Result<bool> {
        // The server advances its cursor on each request. Keep the same
        // future across cancelled next calls so a retry receives that batch.
        if matches!(self.dir, DirState::Idle(_))
            && let DirState::Idle(dir) = std::mem::replace(&mut self.dir, DirState::Done)
        {
            self.dir = DirState::Reading(Mutex::new(Box::pin(async move {
                let reply = dir.client().sftp.readdir(dir.handle().clone()).await;
                (dir, reply)
            })));
        }
        let DirState::Reading(pending) = &mut self.dir else {
            return Ok(false);
        };
        let (dir, reply) = pending.get_mut().await;
        match reply {
            Ok(name) => {
                self.dir = DirState::Idle(dir);
                self.entries.extend(name.files);
                Ok(true)
            }
            Err(err) if is_eof(&err) => {
                self.dir = DirState::Done;
                if let Err(err) = dir.close().await {
                    // All entries have been read, so a failed close loses nothing.
                    debug!("failed to close SFTP directory after listing: {err}");
                }
                Ok(false)
            }
            Err(err) => {
                dir.client().retire_on_transport_error(&err);
                self.dir = DirState::Idle(dir);
                Err(parse_sftp_error(err))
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
    use crate::test_server::{ControlledReaddir, Faults, TestServer};

    fn file(name: &[u8], attrs: FileAttributes) -> File {
        File {
            filename: name.to_vec().into(),
            longname: String::new(),
            attrs,
        }
    }

    #[tokio::test]
    async fn retried_next_reads_the_batch_of_a_cancelled_readdir() {
        let controlled = Arc::new(ControlledReaddir::default());
        let server = TestServer::start(Faults {
            controlled_readdir: Some(controlled.clone()),
            ..Default::default()
        })
        .await;
        let conn = Arc::new(server.core().connect().await.unwrap());
        let dir = OpenHandle::open_dir(conn, ".".into()).await.unwrap();
        let mut lister = SftpLister::new(dir, "dir/");
        tokio::select! {
            _ = controlled.started.notified() => {}
            result = oio::List::next(&mut lister) => panic!("unexpected reply: {result:?}"),
            _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("missing readdir"),
        }
        assert!(futures::poll!(Box::pin(oio::List::next(&mut lister))).is_pending());
        controlled.release.notify_one();

        let paths: Vec<String> = [
            oio::List::next(&mut lister).await.unwrap(),
            oio::List::next(&mut lister).await.unwrap(),
            oio::List::next(&mut lister).await.unwrap(),
        ]
        .into_iter()
        .map(|entry| entry.map(|e| e.path().to_string()).unwrap_or_default())
        .collect();
        assert_eq!(paths, ["dir/a", "dir/", ""]);
    }

    #[tokio::test]
    async fn dropping_a_pending_listing_releases_its_checkout_immediately() {
        let controlled = Arc::new(ControlledReaddir::default());
        let server = TestServer::start(Faults {
            controlled_readdir: Some(controlled.clone()),
            ..Default::default()
        })
        .await;
        let core = server.core();
        let conn = Arc::new(core.connect().await.unwrap());
        let checkout = Arc::downgrade(&conn);
        let dir = OpenHandle::open_dir(conn, ".".into()).await.unwrap();
        let mut lister = SftpLister::new(dir, "dir/");
        tokio::select! {
            _ = controlled.started.notified() => {}
            result = oio::List::next(&mut lister) => panic!("unexpected reply: {result:?}"),
            _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("missing readdir"),
        }
        drop(lister);
        assert!(checkout.upgrade().is_none());
        let _next = core.connect().await.unwrap();
        assert_eq!(server.connections(), 2);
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
