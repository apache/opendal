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

use hdfs_native::client::FileStatus;
use hdfs_native::client::ListStatusIterator;
use log::warn;
use opendal_core::ErrorKind;
use opendal_core::MetadataBuilder;
use opendal_core::Result;
use opendal_core::raw::*;

use super::core::HdfsNativeCore;
use super::core::parse_hdfs_error;

/// A directory waiting to have its listing opened.
enum PendingDir {
    Initial { path: String, abs_path: String },
    Discovered { entry: oio::Entry, abs_path: String },
}

impl PendingDir {
    fn path(&self) -> &str {
        match self {
            PendingDir::Initial { path, .. } => path,
            PendingDir::Discovered { entry, .. } => entry.path(),
        }
    }

    fn abs_path(&self) -> &str {
        match self {
            PendingDir::Initial { abs_path, .. } => abs_path,
            PendingDir::Discovered { abs_path, .. } => abs_path,
        }
    }

    fn is_discovered(&self) -> bool {
        matches!(self, PendingDir::Discovered { .. })
    }

    fn into_entry(self) -> oio::Entry {
        match self {
            PendingDir::Initial { path, .. } => {
                oio::Entry::new(&path, MetadataBuilder::dir().build())
            }
            PendingDir::Discovered { entry, .. } => entry,
        }
    }
}

struct ActiveDir {
    path: String,
    iter: ListStatusIterator,
    discovered: bool,
    /// First child fetched while probing whether the directory exists and is
    /// readable.
    buffered: Option<FileStatus>,
    /// Directory entry held until all children have been yielded in recursive
    /// mode, keeping bottom-up order for callers such as streaming deletes.
    after_children: Option<oio::Entry>,
}

pub struct HdfsNativeLister {
    core: Arc<HdfsNativeCore>,
    prefix: String,
    recursive: bool,
    next_dir: Option<PendingDir>,
    active: Vec<ActiveDir>,
}

impl HdfsNativeLister {
    pub(super) fn new(core: Arc<HdfsNativeCore>, path: &str, args: OpList) -> Self {
        let directory = if path.ends_with('/') {
            path
        } else {
            get_parent(path)
        };
        let prefix = if path == "/" { "" } else { path };
        let abs_path = build_rooted_absolute_path(&core.root, directory);

        Self {
            core,
            prefix: prefix.to_string(),
            recursive: args.recursive(),
            next_dir: Some(PendingDir::Initial {
                path: directory.to_string(),
                abs_path,
            }),
            active: Vec::new(),
        }
    }
}

fn trim_trailing_slash(path: &str) -> &str {
    if path == "/" {
        "/"
    } else {
        path.trim_end_matches('/')
    }
}

/// HDFS `getListing` on a regular file returns a single status whose path equals
/// the requested path itself. Detect that so a file is never treated as a directory.
fn is_file_self_entry(abs_dir: &str, status: &FileStatus) -> bool {
    !status.isdir && status.path == trim_trailing_slash(abs_dir)
}

impl oio::List for HdfsNativeLister {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        loop {
            if let Some(dir) = &self.next_dir {
                let iter = self.core.client.list_status_iter(dir.abs_path(), false);
                match iter.next().await {
                    Some(Err(err)) => {
                        let err = parse_hdfs_error(err);
                        if matches!(err.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) {
                            if dir.is_discovered() {
                                warn!(
                                    "HDFS recursive listing skipped missing directory: {}",
                                    dir.path()
                                );
                            }
                            self.next_dir = None;
                            continue;
                        }
                        if dir.is_discovered() && err.kind() == ErrorKind::PermissionDenied {
                            warn!(
                                "HDFS recursive listing skipped unreadable directory {}: {err}",
                                dir.path()
                            );
                            self.next_dir = None;
                            continue;
                        }
                        return Err(err);
                    }
                    Some(Ok(first)) if is_file_self_entry(dir.abs_path(), &first) => {
                        self.next_dir = None;
                        continue;
                    }
                    first => {
                        let dir = self.next_dir.take().expect("pending directory exists");
                        let include_dir = dir.path().starts_with(&self.prefix);
                        if let Some(Ok(first)) = first {
                            let path = dir.path().to_string();
                            let discovered = dir.is_discovered();
                            let dir_entry = include_dir.then(|| dir.into_entry());
                            let (emit_now, after_children) = if self.recursive {
                                (None, dir_entry)
                            } else {
                                (dir_entry, None)
                            };
                            self.active.push(ActiveDir {
                                path,
                                iter,
                                discovered,
                                buffered: Some(first),
                                after_children,
                            });
                            if let Some(entry) = emit_now {
                                return Ok(Some(entry));
                            }
                        } else if include_dir {
                            return Ok(Some(dir.into_entry()));
                        }
                    }
                }
            }

            let Some(active) = self.active.last_mut() else {
                return Ok(None);
            };

            let status = if let Some(status) = active.buffered.take() {
                status
            } else {
                match active.iter.next().await {
                    Some(Ok(status)) => status,
                    Some(Err(err)) => {
                        let err = parse_hdfs_error(err);
                        if active.discovered
                            && matches!(
                                err.kind(),
                                ErrorKind::NotFound
                                    | ErrorKind::NotADirectory
                                    | ErrorKind::PermissionDenied
                            )
                        {
                            warn!(
                                "HDFS recursive listing skipped directory {} after error: {err}",
                                active.path
                            );
                            self.active.pop();
                            continue;
                        }
                        return Err(err);
                    }
                    None => {
                        let finished = self.active.pop().expect("active directory exists");
                        if let Some(dir_entry) = finished.after_children {
                            return Ok(Some(dir_entry));
                        }
                        continue;
                    }
                }
            };

            let rel_path = build_relative_path(&self.core.root, &status.path);
            let entry_path = if status.isdir {
                format!("{rel_path}/")
            } else {
                rel_path
            };

            if !entry_path.starts_with(&self.prefix) {
                continue;
            }

            let mut meta = if status.isdir {
                MetadataBuilder::dir()
            } else {
                MetadataBuilder::file(status.length as u64)
            };
            meta.last_modified(Timestamp::from_millisecond(
                status.modification_time as i64,
            )?);
            let entry = oio::Entry::new(&entry_path, meta.build());

            if self.recursive && status.isdir {
                self.next_dir = Some(PendingDir::Discovered {
                    entry,
                    abs_path: status.path,
                });
                continue;
            }

            return Ok(Some(entry));
        }
    }
}
