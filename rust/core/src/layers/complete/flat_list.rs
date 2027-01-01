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

use crate::raw::oio::List;
use crate::raw::*;
use crate::*;

// A signing failure can also be PermissionDenied, but the storage service
// did not deny access to the directory. Propagate it to the caller.
pub(super) fn is_directory_permission_denied(error: &Error) -> bool {
    error.kind() == ErrorKind::PermissionDenied && !error.is_request_signing_failure()
}

pub(super) fn is_delete_target(target: &str, key: &str) -> bool {
    key != "/"
        && (target == "/"
            || key == target
            || key
                .strip_prefix(target.trim_end_matches('/'))
                .is_some_and(|suffix| suffix.starts_with('/')))
}

/// A directory waiting to be listed.
///
/// The initial directory comes from the caller and has not been validated yet.
/// `oio::Entry` rejects paths whose metadata exceeds the compact block limit,
/// so materialize it only after listing succeeds and produces entries.
enum PendingDir {
    Initial(String),
    Discovered(oio::Entry),
}

impl PendingDir {
    fn path(&self) -> &str {
        match self {
            PendingDir::Initial(path) => path,
            PendingDir::Discovered(entry) => entry.path(),
        }
    }

    fn is_discovered(&self) -> bool {
        matches!(self, PendingDir::Discovered(_))
    }

    fn try_into_entry(self) -> Result<oio::Entry> {
        match self {
            PendingDir::Initial(path) => {
                // `oio::Entry` stores `path` inside a `CompactValues` block
                // bounded by `u16::MAX` bytes (2-byte bitmap + 2-byte offset + path).
                let encoded_len = 2 * size_of::<u16>() + path.len();
                if encoded_len > u16::MAX as usize {
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        "directory path exceeds compact entry metadata limit",
                    ));
                }
                Ok(oio::Entry::with(path, MetadataBuilder::dir().build()))
            }
            PendingDir::Discovered(entry) => Ok(entry),
        }
    }
}

// Keep the lister in `next_dir` until its first entry arrives so cancelling
// `ServicerFlatLister::next` cannot detach the lister from its directory.
enum NextDir {
    Directory(PendingDir),
    Listing(PendingDir, oio::Lister),
}

struct ActiveLister {
    entry: oio::Entry,
    lister: oio::Lister,
    discovered: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum FlatTraversal<'a> {
    List,
    Delete {
        target: &'a str,
        explicit_markers: bool,
    },
}

pub(super) struct ServicerFlatLister {
    ctx: OperationContext,
    srv: Servicer,
    directory_args: OpList,
    start_after: Option<String>,
    next_dir: Option<NextDir>,
    active_lister: Vec<ActiveLister>,
}

impl ServicerFlatLister {
    pub(super) fn new(
        ctx: OperationContext,
        srv: Servicer,
        path: &str,
        args: OpList,
    ) -> Result<Self> {
        let initial_path = if path.is_empty() {
            "/".to_string()
        } else {
            path.to_string()
        };
        Ok(Self {
            ctx,
            directory_args: OpList::from_options(
                &srv.capability(),
                options::ListOptions {
                    versions: args.versions(),
                    deleted: args.deleted(),
                    ..Default::default()
                },
            )?,
            srv,
            start_after: args.start_after().map(str::to_owned),
            next_dir: Some(NextDir::Directory(PendingDir::Initial(initial_path))),
            active_lister: vec![],
        })
    }

    pub(super) async fn next_entry(
        &mut self,
        traversal: FlatTraversal<'_>,
    ) -> Result<Option<oio::Entry>> {
        let explicit_markers = matches!(
            traversal,
            FlatTraversal::Delete {
                explicit_markers: true,
                ..
            }
        );
        loop {
            if matches!(self.next_dir.as_ref(), Some(NextDir::Directory(_))) {
                let Some(NextDir::Directory(de)) = self.next_dir.take() else {
                    unreachable!("next_dir must contain a directory")
                };
                // A bare delete starts in its parent to find the exact file too.
                // Prune siblings before opening a discovered directory.
                if let FlatTraversal::Delete { target, .. } = traversal
                    && de.is_discovered()
                    && !is_delete_target(target, de.path())
                {
                    continue;
                }
                let lister = match self
                    .srv
                    .list(&self.ctx, de.path(), self.directory_args.clone())
                {
                    Ok(v) => v,
                    Err(e)
                        if traversal == FlatTraversal::List
                            && de.is_discovered()
                            && is_directory_permission_denied(&e) =>
                    {
                        continue;
                    }
                    Err(e) if e.kind() == ErrorKind::NotFound => {
                        continue;
                    }
                    Err(e) => {
                        self.next_dir = Some(NextDir::Directory(de));
                        return Err(e);
                    }
                };
                self.next_dir = Some(NextDir::Listing(de, lister));
            }

            if matches!(self.next_dir.as_ref(), Some(NextDir::Listing(..))) {
                let first = {
                    let Some(NextDir::Listing(_, lister)) = self.next_dir.as_mut() else {
                        unreachable!("next_dir must contain a lister")
                    };
                    lister.next().await
                };

                let Some(NextDir::Listing(de, lister)) = self.next_dir.take() else {
                    unreachable!("next_dir must contain a lister")
                };
                let first = match first {
                    Ok(v) => v,
                    Err(e) if e.kind() == ErrorKind::NotFound => {
                        continue;
                    }
                    Err(e)
                        if traversal == FlatTraversal::List
                            && de.is_discovered()
                            && is_directory_permission_denied(&e) =>
                    {
                        continue;
                    }
                    Err(e) => {
                        // No entry has been yielded from this lister, so restart
                        // the directory when the caller retries after an error.
                        self.next_dir = Some(NextDir::Directory(de));
                        return Err(e);
                    }
                };

                let v = match first {
                    Some(v) => v,
                    // A non-recursive listing may omit the self-entry of an
                    // empty directory. Yield the exhausted directory in
                    // post-order only if a parent listing established its existence.
                    None if de.is_discovered() && explicit_markers => {
                        continue;
                    }
                    None if de.is_discovered() => return de.try_into_entry().map(Some),
                    None => return Ok(None),
                };

                let discovered = de.is_discovered();
                let de = de.try_into_entry()?;
                self.active_lister.push(ActiveLister {
                    entry: de.clone(),
                    lister,
                    discovered,
                });

                if v.mode().is_dir() {
                    if v.path() != de.path() {
                        self.next_dir = Some(NextDir::Directory(PendingDir::Discovered(v)));
                        continue;
                    }
                    if explicit_markers {
                        return Ok(Some(v));
                    }
                } else {
                    return Ok(Some(v));
                }
            }

            let active = match self.active_lister.last_mut() {
                Some(active) => active,
                None => return Ok(None),
            };

            match active.lister.next().await {
                Err(e) if e.kind() == ErrorKind::NotFound => {
                    let _ = self.active_lister.pop();
                    continue;
                }
                Err(e)
                    if traversal == FlatTraversal::List
                        && active.discovered
                        && is_directory_permission_denied(&e) =>
                {
                    let _ = self.active_lister.pop();
                    continue;
                }
                Err(e) => return Err(e),
                Ok(Some(v)) if v.mode().is_dir() => {
                    if v.path() != active.entry.path() {
                        self.next_dir = Some(NextDir::Directory(PendingDir::Discovered(v)));
                        continue;
                    }
                    if explicit_markers {
                        return Ok(Some(v));
                    }
                }
                Ok(Some(v)) => return Ok(Some(v)),
                Ok(None) => {
                    let active = self
                        .active_lister
                        .pop()
                        .expect("the exhausted lister must still be active");
                    if !explicit_markers {
                        return Ok(Some(active.entry));
                    }
                }
            }
        }
    }
}

impl oio::List for ServicerFlatLister {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        // Directories at or before the marker can still contain later entries.
        while let Some(entry) = self.next_entry(FlatTraversal::List).await? {
            if self
                .start_after
                .as_deref()
                .is_none_or(|start_after| entry.path() > start_after)
            {
                return Ok(Some(entry));
            }
        }
        Ok(None)
    }
}
