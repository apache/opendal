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
use std::sync::Arc;

use log::debug;
use russh_sftp::client::error::Error as SftpClientError;
use russh_sftp::protocol::File;
use russh_sftp::protocol::Name;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use super::core::ABANDONED_REQUEST_TIMEOUT;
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
    dir: DirState,
    prefix: String,
    entries: VecDeque<File>,
    /// Whether the listed directory itself has been returned.
    returned_dir: bool,
}

enum DirState {
    Idle(OpenHandle),
    /// A `readdir` request owns the handle until its reply arrives.
    Reading(PendingReaddir),
    /// The server returned the last entry, and the handle is closed.
    Done,
    /// A `readdir` request did not finish, so entries can be missing.
    Interrupted,
}

/// A sent `readdir` request. The server moves past the entries of a batch
/// when it replies, so a call after a cancelled one waits for the same reply.
struct PendingReaddir {
    task: JoinHandle<Option<(OpenHandle, Result<Name, SftpClientError>)>>,
    /// Starts the deadline of the request when no caller waits for it.
    abandoned: Arc<Notify>,
}

impl PendingReaddir {
    fn send(dir: OpenHandle) -> Self {
        let abandoned = Arc::new(Notify::new());
        let deadline = abandoned.clone();
        let runtime = dir.client().runtime.clone();
        let task = runtime.spawn(async move {
            let reply = {
                let request = dir.client().sftp.readdir(dir.handle().clone());
                tokio::select! {
                    reply = request => Some(reply),
                    _ = async {
                        deadline.notified().await;
                        tokio::time::sleep(ABANDONED_REQUEST_TIMEOUT).await;
                    } => None,
                }
            };
            match reply {
                Some(reply) => Some((dir, reply)),
                None => {
                    // Release the connection that the stalled request holds.
                    dir.client().retire();
                    None
                }
            }
        });
        Self { task, abandoned }
    }
}

/// Starts the deadline of a request when the caller stops waiting for it.
struct AbandonOnDrop<'a>(Option<&'a Notify>);

impl AbandonOnDrop<'_> {
    fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for AbandonOnDrop<'_> {
    fn drop(&mut self) {
        if let Some(abandoned) = self.0 {
            abandoned.notify_one();
        }
    }
}

fn incomplete_listing() -> Error {
    Error::new(
        ErrorKind::Unexpected,
        "sftp readdir did not finish, so the listing can miss entries",
    )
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

    /// Returns the `readdir` request to wait for, and sends one if none is pending.
    fn pending(&mut self) -> Result<Option<&mut PendingReaddir>> {
        if let DirState::Idle(_) = self.dir
            && let DirState::Idle(dir) = std::mem::replace(&mut self.dir, DirState::Done)
        {
            self.dir = DirState::Reading(PendingReaddir::send(dir));
        }
        match &mut self.dir {
            DirState::Reading(pending) => Ok(Some(pending)),
            DirState::Idle(_) | DirState::Done => Ok(None),
            DirState::Interrupted => Err(incomplete_listing()),
        }
    }

    /// Reads the next batch of entries. Returns `false` at the end of the directory.
    async fn read_batch(&mut self) -> Result<bool> {
        let Some(pending) = self.pending()? else {
            return Ok(false);
        };
        let abandon = AbandonOnDrop(Some(&pending.abandoned));
        let outcome = (&mut pending.task).await;
        abandon.disarm();

        let (dir, reply) = match outcome {
            Ok(Some(reply)) => reply,
            Ok(None) => {
                self.dir = DirState::Interrupted;
                return Err(incomplete_listing());
            }
            Err(err) => {
                self.dir = DirState::Interrupted;
                return Err(incomplete_listing().set_source(err));
            }
        };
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
                self.dir = DirState::Idle(dir);
                Err(parse_sftp_error(err))
            }
        }
    }
}

impl Drop for SftpLister {
    fn drop(&mut self) {
        // The request keeps the handle until its reply or its deadline.
        if let DirState::Reading(pending) = &self.dir {
            pending.abandoned.notify_one();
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
    async fn retried_next_reads_the_batch_of_a_cancelled_readdir() {
        let server = TestServer::start(Faults {
            readdir_delay: Some(Duration::from_millis(300)),
            ..Default::default()
        })
        .await;
        let conn = Arc::new(server.core(None).connect().await.unwrap());
        let dir = OpenHandle::open_dir(conn, ".".into()).await.unwrap();
        let mut lister = SftpLister::new(dir, "dir/");

        let result =
            tokio::time::timeout(Duration::from_millis(50), oio::List::next(&mut lister)).await;
        assert!(result.is_err(), "the readdir must still be waiting");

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
    async fn waiting_next_outlasts_the_abandon_deadline() {
        let server = TestServer::start(Faults {
            readdir_delay: Some(ABANDONED_REQUEST_TIMEOUT * 2),
            ..Default::default()
        })
        .await;
        let conn = Arc::new(server.core(None).connect().await.unwrap());
        let dir = OpenHandle::open_dir(conn, ".".into()).await.unwrap();
        let mut lister = SftpLister::new(dir, "dir/");

        tokio::time::pause();
        let entry = oio::List::next(&mut lister).await.unwrap().unwrap();
        assert_eq!(entry.path(), "dir/a");
    }

    #[tokio::test]
    async fn stalled_readdir_releases_the_connection_and_fails_the_listing() {
        let server = TestServer::start(Faults {
            stall_readdir: true,
            ..Default::default()
        })
        .await;
        let conn = Arc::new(server.core(None).connect().await.unwrap());
        let checkout = Arc::downgrade(&conn);
        let dir = OpenHandle::open_dir(conn, ".".into()).await.unwrap();
        let mut lister = SftpLister::new(dir, "dir/");

        let result =
            tokio::time::timeout(Duration::from_millis(50), oio::List::next(&mut lister)).await;
        assert!(result.is_err(), "the readdir must still be waiting");

        tokio::time::pause();
        tokio::time::sleep(ABANDONED_REQUEST_TIMEOUT / 2).await;
        assert!(checkout.upgrade().is_some());
        tokio::time::sleep(ABANDONED_REQUEST_TIMEOUT).await;
        assert!(
            checkout.upgrade().is_none(),
            "the lister must release the connection"
        );

        let err = oio::List::next(&mut lister).await.unwrap_err();
        assert!(err.to_string().contains("can miss entries"), "{err}");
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
