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

use tokio::task::JoinHandle;

use opendal_core::raw::*;
use opendal_core::*;

use super::core::GitCore;
use super::core::GitEntry;
use super::core::GlobWalk;
use super::core::join_error;

/// Lister returned by the Git service.
pub enum GitLister {
    Dir(DirLister),
    Glob(GlobLister),
}

impl GitLister {
    pub(super) fn new(core: Arc<GitCore>, path: &str, args: OpList) -> Result<Self> {
        match args.glob() {
            Some(glob) => {
                let walk = GlobWalk::new(path, GlobPattern::new(glob)?);
                Ok(Self::Glob(GlobLister {
                    core,
                    walk: Some(walk),
                    task: None,
                    entries: Vec::new().into_iter(),
                    error: None,
                }))
            }
            None => Ok(Self::Dir(DirLister {
                core,
                base_path: path.to_string(),
                entries: None,
                index: 0,
            })),
        }
    }
}

impl oio::List for GitLister {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        match self {
            Self::Dir(lister) => lister.next().await,
            Self::Glob(lister) => lister.next().await,
        }
    }
}

/// Lists the immediate children of a directory.
pub struct DirLister {
    core: Arc<GitCore>,
    base_path: String,
    entries: Option<Vec<(String, GitEntry)>>,
    index: usize,
}

impl DirLister {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        if self.entries.is_none() {
            let core = self.core.clone();
            let path = self.base_path.clone();
            let entries = tokio::task::spawn_blocking(move || core.list_dir_blocking(&path))
                .await
                .map_err(join_error)??;
            self.entries = Some(entries);
        }

        let entries = self
            .entries
            .as_ref()
            .ok_or_else(|| Error::new(ErrorKind::Unexpected, "git lister not initialized"))?;
        if self.index >= entries.len() {
            return Ok(None);
        }

        let (name, entry) = &entries[self.index];
        self.index += 1;

        let full_path = if self.base_path == "/" {
            name.clone()
        } else {
            format!("{}/{}", self.base_path.trim_end_matches('/'), name)
        };
        let path = if entry.is_dir && !full_path.ends_with('/') {
            format!("{full_path}/")
        } else {
            full_path
        };

        Ok(Some(to_oio_entry(&path, entry)))
    }
}

type GlobBatch = (GlobWalk, Vec<(String, GitEntry)>, Result<()>);

/// Walks the Git trees that can contain matches of a glob pattern.
pub struct GlobLister {
    core: Arc<GitCore>,
    /// `None` while a batch runs or after the walk ends.
    walk: Option<GlobWalk>,
    /// Kept across cancelled `next` calls so a batch is never lost.
    task: Option<JoinHandle<GlobBatch>>,
    entries: std::vec::IntoIter<(String, GitEntry)>,
    error: Option<Error>,
}

impl GlobLister {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        loop {
            if let Some((path, entry)) = self.entries.next() {
                return Ok(Some(to_oio_entry(&path, &entry)));
            }
            if let Some(err) = self.error.take() {
                return Err(err);
            }
            if self.task.is_none() {
                let Some(mut walk) = self.walk.take().filter(|walk| !walk.is_done()) else {
                    return Ok(None);
                };
                let core = self.core.clone();
                self.task = Some(tokio::task::spawn_blocking(move || {
                    let mut entries = Vec::new();
                    let result = core.glob_batch_blocking(&mut walk, &mut entries);
                    (walk, entries, result)
                }));
            }
            let task = self.task.as_mut().expect("glob batch task exists");
            let batch = task.await;
            self.task = None;
            let (walk, entries, result) = batch.map_err(join_error)?;
            self.entries = entries.into_iter();
            match result {
                Ok(()) => self.walk = Some(walk),
                Err(err) => self.error = Some(err),
            }
        }
    }
}

fn to_oio_entry(path: &str, entry: &GitEntry) -> oio::Entry {
    let mut builder = if entry.is_dir {
        MetadataBuilder::dir()
    } else {
        MetadataBuilder::file(entry.size)
    };
    if let Ok(timestamp) = Timestamp::from_second(entry.last_modified) {
        builder.last_modified(timestamp);
    }
    if let Some(etag) = &entry.etag {
        builder.etag(etag);
    }
    oio::Entry::new(path, builder.build())
}
