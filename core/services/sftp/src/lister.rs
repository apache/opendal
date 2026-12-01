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
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;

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
    /// The deadline of the current idle period. A waiter clears it on entry.
    idle_deadline: watch::Sender<Option<Instant>>,
}

impl PendingReaddir {
    fn send(dir: OpenHandle) -> Self {
        let (idle_deadline, idle) = watch::channel(None);
        let runtime = dir.client().runtime.clone();
        let task = runtime.spawn(async move {
            let reply = {
                let request = dir.client().sftp.readdir(dir.handle().clone());
                tokio::select! {
                    reply = request => Some(reply),
                    _ = wait_until_abandoned(idle) => None,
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
        Self {
            task,
            idle_deadline,
        }
    }
}

async fn wait_until_abandoned(mut idle: watch::Receiver<Option<Instant>>) {
    loop {
        let deadline = *idle.borrow_and_update();
        let changed = match deadline {
            Some(at) => match tokio::time::timeout_at(at, idle.changed()).await {
                Ok(changed) => changed,
                Err(_) => {
                    // A waiter may have resumed or set a new deadline as the timer fired.
                    if *idle.borrow() == Some(at) {
                        return;
                    }
                    continue;
                }
            },
            None => idle.changed().await,
        };
        if changed.is_err() {
            // The lister was dropped. Its last idle deadline still applies.
            if let Some(at) = deadline {
                tokio::time::sleep_until(at).await;
            }
            return;
        }
    }
}

/// Clears the idle deadline while waiting and starts a fresh one on cancellation.
struct AbandonOnDrop<'a>(Option<&'a watch::Sender<Option<Instant>>>);

impl<'a> AbandonOnDrop<'a> {
    fn new(idle_deadline: &'a watch::Sender<Option<Instant>>) -> Self {
        idle_deadline.send_if_modified(|deadline| deadline.take().is_some());
        Self(Some(idle_deadline))
    }

    fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for AbandonOnDrop<'_> {
    fn drop(&mut self) {
        if let Some(idle_deadline) = self.0 {
            idle_deadline.send_replace(Some(Instant::now() + ABANDONED_REQUEST_TIMEOUT));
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
        let abandon = AbandonOnDrop::new(&pending.idle_deadline);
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
    use std::cell::Cell;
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

    async fn pause_clock_and_cancel_first_readdir(
        lister: &mut SftpLister,
        controlled: &ControlledReaddir,
    ) {
        let mut first = Box::pin(oio::List::next(lister));
        tokio::time::timeout(Duration::from_secs(3), async {
            tokio::select! {
                result = &mut first => panic!("first next completed before release: {result:?}"),
                _ = controlled.started.notified() => {}
            }
        })
        .await
        .expect("server must receive the first readdir");
        tokio::time::pause();
        let first_result = tokio::time::timeout(Duration::from_millis(50), first).await;
        assert!(
            first_result.is_err(),
            "first next must time out: {first_result:?}"
        );
    }

    #[tokio::test]
    async fn immediate_retry_reads_a_reply_after_the_abandon_deadline() {
        let controlled = Arc::new(ControlledReaddir::default());
        let server = TestServer::start(Faults {
            controlled_readdir: Some(controlled.clone()),
            ..Default::default()
        })
        .await;
        let conn = Arc::new(server.core(None).connect().await.unwrap());
        let dir = OpenHandle::open_dir(conn, ".".into()).await.unwrap();
        let mut lister = SftpLister::new(dir, "dir/");

        pause_clock_and_cancel_first_readdir(&mut lister, &controlled).await;
        let cancelled_at = tokio::time::Instant::now();

        let retry_finished = Cell::new(false);
        let ((retry, retry_elapsed), (release_elapsed, retry_waiting)) = tokio::join!(
            async {
                let result = tokio::time::timeout(
                    ABANDONED_REQUEST_TIMEOUT + Duration::from_secs(4),
                    oio::List::next(&mut lister),
                )
                .await;
                retry_finished.set(true);
                (result, cancelled_at.elapsed())
            },
            async {
                tokio::time::sleep(ABANDONED_REQUEST_TIMEOUT + Duration::from_secs(1)).await;
                let retry_waiting = !retry_finished.get();
                let release_elapsed = cancelled_at.elapsed();
                controlled.release.notify_one();
                tokio::time::resume();
                tokio::time::timeout(Duration::from_secs(3), controlled.reply_ready.notified())
                    .await
                    .expect("server must generate the successful reply");
                (release_elapsed, retry_waiting)
            },
        );
        assert!(release_elapsed > ABANDONED_REQUEST_TIMEOUT);
        eprintln!(
            "retry finished at {retry_elapsed:?}; successful reply released at {release_elapsed:?}; retry still waiting at release: {retry_waiting}"
        );
        let retry = retry.expect("retry must complete within the probe deadline");
        if let Err(err) = &retry {
            eprintln!(
                "retry reported {:?}, temporary={}: {err}",
                err.kind(),
                err.is_temporary()
            );
        }
        let following = tokio::time::timeout(Duration::from_secs(3), oio::List::next(&mut lister))
            .await
            .expect("following next must complete");
        if let Err(err) = &following {
            eprintln!(
                "following next reported {:?}, temporary={}: {err}",
                err.kind(),
                err.is_temporary()
            );
        }
        let file = retry
            .expect("active retry must receive the late directory batch")
            .unwrap();
        assert!(retry_waiting);
        assert_eq!(file.path(), "dir/a");
        assert_eq!(following.unwrap().unwrap().path(), "dir/");
        assert!(oio::List::next(&mut lister).await.unwrap().is_none());
        assert!(oio::List::next(&mut lister).await.unwrap().is_none());
        eprintln!("retry and following next yielded dir/a, dir/, EOF, EOF");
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

    #[tokio::test]
    async fn cancelling_a_retry_starts_a_fresh_abandon_deadline() {
        let controlled = Arc::new(ControlledReaddir::default());
        let server = TestServer::start(Faults {
            controlled_readdir: Some(controlled.clone()),
            ..Default::default()
        })
        .await;
        let conn = Arc::new(server.core(None).connect().await.unwrap());
        let checkout = Arc::downgrade(&conn);
        let dir = OpenHandle::open_dir(conn, ".".into()).await.unwrap();
        let mut lister = SftpLister::new(dir, "dir/");
        pause_clock_and_cancel_first_readdir(&mut lister, &controlled).await;

        tokio::time::sleep(ABANDONED_REQUEST_TIMEOUT / 2).await;
        let retry =
            tokio::time::timeout(Duration::from_secs(2), oio::List::next(&mut lister)).await;
        assert!(retry.is_err(), "the retry must time out: {retry:?}");

        tokio::time::sleep(ABANDONED_REQUEST_TIMEOUT - Duration::from_secs(1)).await;
        assert!(
            checkout.upgrade().is_some(),
            "the second idle period has not expired"
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert!(
            checkout.upgrade().is_none(),
            "the second idle period has expired"
        );
        let err = oio::List::next(&mut lister).await.unwrap_err();
        assert!(err.to_string().contains("can miss entries"), "{err}");
    }

    #[tokio::test]
    async fn dropping_an_idle_lister_keeps_its_abandon_deadline() {
        let controlled = Arc::new(ControlledReaddir::default());
        let server = TestServer::start(Faults {
            controlled_readdir: Some(controlled.clone()),
            ..Default::default()
        })
        .await;
        let conn = Arc::new(server.core(None).connect().await.unwrap());
        let checkout = Arc::downgrade(&conn);
        let dir = OpenHandle::open_dir(conn, ".".into()).await.unwrap();
        let mut lister = SftpLister::new(dir, "dir/");
        pause_clock_and_cancel_first_readdir(&mut lister, &controlled).await;

        tokio::time::sleep(ABANDONED_REQUEST_TIMEOUT / 2).await;
        drop(lister);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(
            checkout.upgrade().is_some(),
            "the original idle period has not expired"
        );
        tokio::time::sleep(ABANDONED_REQUEST_TIMEOUT / 2).await;
        assert!(
            checkout.upgrade().is_none(),
            "the original idle period has expired"
        );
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
