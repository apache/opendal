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

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;

use asyncband::mutex::Mutex;
use asyncband::singleflight::Group;

use super::core::normalize_dir_path;
use opendal_core::raw::*;
use opendal_core::*;

pub trait GdrivePathQueryer {
    async fn root(&self, ctx: &OperationContext) -> Result<String>;
    async fn query(
        &self,
        ctx: &OperationContext,
        parent_id: &str,
        name: &str,
    ) -> Result<Option<String>>;
    async fn create_dir(
        &self,
        ctx: &OperationContext,
        parent_id: &str,
        name: &str,
    ) -> Result<String>;
}

/// Default maximum number of cached `path -> id` mappings in [`GdrivePathIndex`].
const DEFAULT_MAX_ENTRIES: usize = 4096;

struct GdrivePathEntry {
    id: String,
    seq: u64,
}

struct GdrivePathIndexState {
    entries: HashMap<Arc<str>, GdrivePathEntry>,
    by_seq: BTreeMap<u64, Arc<str>>,
    next_seq: u64,
    max_entries: usize,
}

impl GdrivePathIndexState {
    fn new(max_entries: usize) -> Self {
        Self {
            entries: HashMap::new(),
            by_seq: BTreeMap::new(),
            next_seq: 0,
            max_entries,
        }
    }

    fn next_seq(&mut self) -> u64 {
        let seq = self.next_seq;
        self.next_seq = self
            .next_seq
            .checked_add(1)
            .expect("path index sequence counter overflow");
        seq
    }

    fn remove_exact(&mut self, path: &str) {
        if let Some(entry) = self.entries.remove(path) {
            self.by_seq.remove(&entry.seq);
        }
    }

    fn remove_path_candidates(&mut self, path: &str) {
        self.remove_exact(path);

        let dir_path = normalize_dir_path(path);
        if dir_path != path {
            self.remove_exact(&dir_path);
        }
    }

    fn remove_subtree(&mut self, dir_path: &str) {
        let file_path = dir_path.trim_end_matches('/');
        self.remove_exact(file_path);

        let to_remove: Vec<Arc<str>> = self
            .entries
            .keys()
            .filter(|entry_path| entry_path.starts_with(dir_path))
            .cloned()
            .collect();
        for key in to_remove {
            self.remove_exact(&key);
        }
    }

    fn touch_exact(&mut self, path: &str) -> Option<String> {
        let (shared_key, old_seq, id) = {
            let (key, entry) = self.entries.get_key_value(path)?;
            (key.clone(), entry.seq, entry.id.clone())
        };
        let seq = self.next_seq();
        self.by_seq.remove(&old_seq);
        self.entries
            .get_mut(&shared_key)
            .expect("entry existed above")
            .seq = seq;
        self.by_seq.insert(seq, shared_key);
        Some(id)
    }

    fn lookup_cached_id(&mut self, path: &str) -> Option<String> {
        if let Some(id) = self.touch_exact(path) {
            return Some(id);
        }

        let dir_path = normalize_dir_path(path);
        if dir_path != path {
            return self.touch_exact(&dir_path);
        }

        None
    }

    fn peek_cached_id(&self, path: &str) -> Option<&str> {
        if let Some(entry) = self.entries.get(path) {
            return Some(entry.id.as_str());
        }

        let dir_path = normalize_dir_path(path);
        if dir_path != path {
            return self
                .entries
                .get(dir_path.as_str())
                .map(|entry| entry.id.as_str());
        }

        None
    }

    fn insert(&mut self, path: String, id: String) {
        if self.max_entries == 0 {
            return;
        }

        let seq = self.next_seq();
        let key: Arc<str> = Arc::from(path);
        if let Some(previous) = self
            .entries
            .insert(key.clone(), GdrivePathEntry { id, seq })
        {
            self.by_seq.remove(&previous.seq);
        }
        self.by_seq.insert(seq, key);

        while self.entries.len() > self.max_entries {
            let Some((_, oldest)) = self.by_seq.pop_first() else {
                break;
            };
            self.entries.remove(&oldest);
        }
    }
}

/// A gdrive-local path index that owns all cache semantics for path -> id resolution.
///
/// The index keeps a bounded LRU map of canonical directory paths (`dir/`) and file paths
/// internally, supports exact upserts, can invalidate subtrees, and can refresh ancestor
/// chains before re-resolving stale paths.
pub struct GdrivePathIndex<Q: GdrivePathQueryer> {
    pub(super) query: Q,
    state: Mutex<GdrivePathIndexState>,
    ensure_dirs: Group<(String, String), String>,
}

impl<Q: GdrivePathQueryer> GdrivePathIndex<Q> {
    pub fn new(query: Q) -> Self {
        Self::with_max_entries(query, DEFAULT_MAX_ENTRIES)
    }

    pub(crate) fn with_max_entries(query: Q, max_entries: usize) -> Self {
        Self {
            query,
            state: Mutex::new(GdrivePathIndexState::new(max_entries)),
            ensure_dirs: Group::new(),
        }
    }

    #[cfg(test)]
    pub(crate) async fn len(&self) -> usize {
        self.state.lock().await.entries.len()
    }

    #[cfg(test)]
    pub(crate) async fn contains_cached(&self, path: &str) -> bool {
        self.state.lock().await.peek_cached_id(path).is_some()
    }

    async fn root_id(&self, ctx: &OperationContext) -> Result<String> {
        self.query.root(ctx).await
    }

    fn canonical_dir_path(path: &str) -> String {
        normalize_dir_path(path)
    }

    fn resolution_chain(path: &str) -> Vec<String> {
        let mut chain = VecDeque::new();
        let mut current = path;

        while current != "/" && !current.is_empty() {
            chain.push_front(current.to_string());
            current = get_parent(current);
        }

        chain.into_iter().collect()
    }

    async fn resolve_from_chain(
        &self,
        ctx: &OperationContext,
        chain: Vec<String>,
        start_id: String,
    ) -> Result<Option<String>> {
        let mut current_id = start_id;

        for path in chain {
            let name = get_basename(&path);
            current_id = match self.query.query(ctx, &current_id, name).await? {
                Some(id) => {
                    let cache_path = path;
                    if cache_path.ends_with('/') {
                        self.upsert_dir(&cache_path, &id).await;
                    } else {
                        self.upsert_file(&cache_path, &id).await;
                    }
                    id
                }
                None => return Ok(None),
            };
        }

        Ok(Some(current_id))
    }

    async fn lookup_resolve_plan(
        &self,
        ctx: &OperationContext,
        path: &str,
    ) -> Result<(Option<String>, Vec<String>)> {
        if path.is_empty() || path == "/" {
            return Ok((Some(self.root_id(ctx).await?), Vec::new()));
        }

        let chain = Self::resolution_chain(path);
        if chain.is_empty() {
            return Ok((Some(self.root_id(ctx).await?), Vec::new()));
        }

        let (start_id, start_index) = {
            let mut state = self.state.lock().await;
            let mut found = None;

            for idx in (0..chain.len()).rev() {
                if let Some(id) = state.lookup_cached_id(&chain[idx]) {
                    found = Some((id, idx + 1));
                    break;
                }
            }

            found.unwrap_or((String::new(), 0))
        };

        if start_index == 0 {
            Ok((None, chain))
        } else {
            Ok((
                Some(start_id),
                chain.into_iter().skip(start_index).collect(),
            ))
        }
    }

    /// Get the id for the given path.
    pub async fn get(&self, ctx: &OperationContext, path: &str) -> Result<Option<String>> {
        if path.is_empty() || path == "/" {
            return self.root_id(ctx).await.map(Some);
        }

        if let Some(id) = {
            let mut state = self.state.lock().await;
            state.lookup_cached_id(path)
        } {
            return Ok(Some(id));
        }

        let (start_id, missing_paths) = self.lookup_resolve_plan(ctx, path).await?;
        let start_id = match start_id {
            Some(id) => id,
            None => self.root_id(ctx).await?,
        };
        self.resolve_from_chain(ctx, missing_paths, start_id).await
    }

    /// Insert or replace a file mapping.
    pub async fn upsert_file(&self, path: &str, id: &str) {
        let mut state = self.state.lock().await;
        state.remove_path_candidates(path);
        state.insert(path.to_string(), id.to_string());
    }

    /// Insert or replace a directory mapping using canonical `dir/` storage.
    pub async fn upsert_dir(&self, path: &str, id: &str) {
        let dir_path = Self::canonical_dir_path(path);

        let mut state = self.state.lock().await;
        state.remove_exact(dir_path.trim_end_matches('/'));
        state.remove_path_candidates(&dir_path);
        state.insert(dir_path, id.to_string());
    }

    /// Remove a file mapping.
    pub async fn invalidate_file(&self, path: &str) {
        let mut state = self.state.lock().await;
        state.remove_path_candidates(path);
    }

    /// Preserve a newer mapping if the file was recreated during the lookup.
    pub async fn invalidate_file_if_matches(&self, path: &str, id: &str) {
        let mut state = self.state.lock().await;
        if state.peek_cached_id(path) == Some(id) {
            state.remove_path_candidates(path);
        }
    }

    /// Remove a directory mapping and all known descendants.
    pub async fn invalidate_dir(&self, path: &str) {
        let dir_path = Self::canonical_dir_path(path);

        let mut state = self.state.lock().await;
        state.remove_subtree(&dir_path);
    }

    /// Invalidate the given path plus its ancestor chain before resolving it again.
    pub async fn refresh_path(&self, path: &str) {
        if path.is_empty() || path == "/" {
            return;
        }

        let mut state = self.state.lock().await;
        let mut current = path.to_string();
        while current != "/" && !current.is_empty() {
            let dir_path = Self::canonical_dir_path(&current);
            state.remove_path_candidates(&current);
            state.remove_path_candidates(&dir_path);
            current = get_parent(&current).to_string();
        }
    }

    /// Ensure input dir exists.
    pub async fn ensure_dir(&self, ctx: &OperationContext, path: &str) -> Result<String> {
        let path = Self::canonical_dir_path(path);
        if path.is_empty() {
            return self.root_id(ctx).await;
        }

        let mut tmp = String::new();
        let mut parents = vec![];
        for component in path.split('/') {
            if component.is_empty() {
                continue;
            }

            tmp.push_str(component);
            tmp.push('/');
            parents.push(tmp.clone());
        }

        let mut refreshed = false;
        'retry: loop {
            let mut parent_id = self.root_id(ctx).await?;
            for parent in &parents {
                if let Some(value) = {
                    let mut state = self.state.lock().await;
                    state.lookup_cached_id(parent)
                } {
                    parent_id = value;
                    continue;
                }

                let name = get_basename(parent);
                // A refreshed ancestor has a different ID and must not join work for its old ID.
                let result: Result<String> = self
                    .ensure_dirs
                    .try_work((parent_id.clone(), name.to_string()), async || {
                        if let Some(value) = {
                            let mut state = self.state.lock().await;
                            state.lookup_cached_id(parent)
                        } {
                            return Ok(value);
                        }

                        let value = match self.query.query(ctx, &parent_id, name).await? {
                            Some(value) => value,
                            None => self.query.create_dir(ctx, &parent_id, name).await?,
                        };
                        // Publish before completing the flight so a later caller uses the cache.
                        self.upsert_dir(parent, &value).await;
                        Ok(value)
                    })
                    .await;
                parent_id = match result {
                    Ok(value) => value,
                    Err(err) if !refreshed && err.kind() == ErrorKind::NotFound => {
                        refreshed = true;
                        self.refresh_path(parent).await;
                        continue 'retry;
                    }
                    Err(err) => return Err(err),
                };
            }

            return Ok(parent_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::collections::HashSet;
    use std::future::Future;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::task::Context;
    use std::task::Waker;

    use asyncband::mutex::Mutex;
    use asyncband::semaphore::Semaphore;

    use super::*;

    #[derive(Clone)]
    struct TestQuery {
        root_id: String,
        entries: Arc<Mutex<HashMap<(String, String), String>>>,
        stale_parents: Arc<Mutex<HashSet<String>>>,
        query_count: Arc<AtomicUsize>,
        create_count: Arc<AtomicUsize>,
        create_gate: Option<Arc<Semaphore>>,
    }

    impl TestQuery {
        fn new() -> Self {
            Self {
                root_id: "remote-root".to_string(),
                entries: Arc::new(Mutex::new(HashMap::new())),
                stale_parents: Arc::new(Mutex::new(HashSet::new())),
                query_count: Arc::new(AtomicUsize::new(0)),
                create_count: Arc::new(AtomicUsize::new(0)),
                create_gate: None,
            }
        }

        async fn insert(&self, parent_id: &str, name: &str, id: &str) {
            self.entries
                .lock()
                .await
                .insert((parent_id.to_string(), name.to_string()), id.to_string());
        }

        async fn mark_stale_parent(&self, parent_id: &str) {
            self.stale_parents
                .lock()
                .await
                .insert(parent_id.to_string());
        }
    }

    impl GdrivePathQueryer for TestQuery {
        async fn root(&self, _: &OperationContext) -> Result<String> {
            Ok(self.root_id.clone())
        }

        async fn query(
            &self,
            _: &OperationContext,
            parent_id: &str,
            name: &str,
        ) -> Result<Option<String>> {
            self.query_count.fetch_add(1, Ordering::SeqCst);
            if self.stale_parents.lock().await.contains(parent_id) {
                return Err(Error::new(ErrorKind::NotFound, "stale parent"));
            }
            Ok(self
                .entries
                .lock()
                .await
                .get(&(parent_id.to_string(), name.to_string()))
                .cloned())
        }

        async fn create_dir(
            &self,
            _: &OperationContext,
            parent_id: &str,
            name: &str,
        ) -> Result<String> {
            if self.stale_parents.lock().await.contains(parent_id) {
                return Err(Error::new(ErrorKind::NotFound, "stale parent"));
            }
            self.create_count.fetch_add(1, Ordering::SeqCst);
            if let Some(gate) = &self.create_gate {
                drop(gate.acquire(1).await);
            }
            let id = format!("{parent_id}:{name}");
            self.insert(parent_id, name, &id).await;
            Ok(id)
        }
    }

    #[tokio::test]
    async fn test_upsert_replaces_existing_path() {
        let index = GdrivePathIndex::new(TestQuery::new());
        let ctx = OperationContext::new();
        index.upsert_file("root/file", "old-id").await;
        index.upsert_file("root/file", "new-id").await;
        index
            .invalidate_file_if_matches("root/file", "old-id")
            .await;

        assert_eq!(
            index.get(&ctx, "root/file").await.unwrap().as_deref(),
            Some("new-id")
        );
    }

    #[tokio::test]
    async fn test_dir_upsert_replaces_file_mapping() {
        let index = GdrivePathIndex::new(TestQuery::new());
        let ctx = OperationContext::new();
        index.upsert_file("root/dir", "file-id").await;
        index.upsert_dir("root/dir", "dir-id").await;
        index
            .invalidate_file_if_matches("root/dir", "file-id")
            .await;

        assert_eq!(
            index.get(&ctx, "root/dir").await.unwrap().as_deref(),
            Some("dir-id")
        );
        assert_eq!(
            index.get(&ctx, "root/dir/").await.unwrap().as_deref(),
            Some("dir-id")
        );

        index.invalidate_file_if_matches("root/dir", "dir-id").await;
        assert_eq!(index.get(&ctx, "root/dir").await.unwrap(), None);
        assert_eq!(index.get(&ctx, "root/dir/").await.unwrap(), None);
    }

    #[tokio::test]
    async fn test_subtree_invalidation_re_resolves_descendants() {
        let query = TestQuery::new();
        let index = GdrivePathIndex::new(query.clone());

        query.insert("remote-root", "root/", "svc-root").await;
        query.insert("svc-root", "dir/", "dir-old").await;
        query.insert("dir-old", "file", "file-old").await;
        let ctx = OperationContext::new();

        assert_eq!(
            index.get(&ctx, "root/dir/file").await.unwrap().as_deref(),
            Some("file-old")
        );

        query.insert("svc-root", "dir/", "dir-new").await;
        query.insert("dir-new", "file", "file-new").await;

        index.invalidate_dir("root/dir/").await;

        assert_eq!(
            index.get(&ctx, "root/dir/file").await.unwrap().as_deref(),
            Some("file-new")
        );
    }

    #[tokio::test]
    async fn test_ensure_dir_reuses_existing_directory() {
        let query = TestQuery::new();
        query.insert("remote-root", "root/", "svc-root").await;

        let index = GdrivePathIndex::new(query.clone());

        let ctx = OperationContext::new();
        let (first, second) = tokio::join!(
            index.ensure_dir(&ctx, "root/dir"),
            index.ensure_dir(&ctx, "root/dir")
        );

        assert_eq!(first.unwrap(), second.unwrap());
        assert_eq!(query.create_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_ensure_dir_coalesces_shared_ancestors() {
        let gate = Arc::new(Semaphore::new(0));
        let mut query = TestQuery::new();
        query.create_gate = Some(gate.clone());
        query.insert("remote-root", "root/", "svc-root").await;
        let index = GdrivePathIndex::new(query.clone());
        let ctx = OperationContext::new();
        let mut first = Box::pin(index.ensure_dir(&ctx, "root/shared/left"));
        let mut second = Box::pin(index.ensure_dir(&ctx, "root/shared/right"));
        let mut cx = Context::from_waker(Waker::noop());

        assert!(first.as_mut().poll(&mut cx).is_pending());
        assert!(second.as_mut().poll(&mut cx).is_pending());
        assert_eq!(query.create_count.load(Ordering::SeqCst), 1);

        gate.release(1);
        let (first, second) = tokio::join!(first, second);
        assert_eq!(first.unwrap(), "svc-root:shared/:left/");
        assert_eq!(second.unwrap(), "svc-root:shared/:right/");
        assert_eq!(query.create_count.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn test_ensure_dir_unrelated_paths_progress_concurrently() {
        for (first_path, second_path) in [("root/left", "root/right"), ("left/dir", "right/dir")] {
            let gate = Arc::new(Semaphore::new(0));
            let mut query = TestQuery::new();
            query.create_gate = Some(gate.clone());
            for name in ["root/", "left/", "right/"] {
                query.insert("remote-root", name, name).await;
            }
            let index = GdrivePathIndex::new(query.clone());
            let ctx = OperationContext::new();
            let mut first = Box::pin(index.ensure_dir(&ctx, first_path));
            let mut second = Box::pin(index.ensure_dir(&ctx, second_path));
            let mut cx = Context::from_waker(Waker::noop());

            assert!(first.as_mut().poll(&mut cx).is_pending());
            assert!(second.as_mut().poll(&mut cx).is_pending());
            assert_eq!(query.create_count.load(Ordering::SeqCst), 2);

            gate.release(1);
            let (first, second) = tokio::join!(first, second);
            assert_ne!(first.unwrap(), second.unwrap());
        }
    }

    #[tokio::test]
    async fn test_ensure_dir_retries_after_creator_is_cancelled() {
        let gate = Arc::new(Semaphore::new(0));
        let mut query = TestQuery::new();
        query.create_gate = Some(gate.clone());
        query.insert("remote-root", "root/", "svc-root").await;
        let index = GdrivePathIndex::new(query.clone());
        let ctx = OperationContext::new();
        let mut first = Box::pin(index.ensure_dir(&ctx, "root/dir"));
        let mut second = Box::pin(index.ensure_dir(&ctx, "root/dir"));
        let mut cx = Context::from_waker(Waker::noop());

        assert!(first.as_mut().poll(&mut cx).is_pending());
        assert!(second.as_mut().poll(&mut cx).is_pending());
        drop(first);
        assert!(second.as_mut().poll(&mut cx).is_pending());
        assert_eq!(query.create_count.load(Ordering::SeqCst), 2);

        gate.release(1);
        assert_eq!(second.await.unwrap(), "svc-root:dir/");
        assert_eq!(
            index.ensure_dir(&ctx, "root/dir").await.unwrap(),
            "svc-root:dir/"
        );
        assert_eq!(query.create_count.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_ensure_dir_refreshes_stale_ancestor_chain() {
        let query = TestQuery::new();
        query.insert("remote-root", "root/", "root-old").await;

        let index = GdrivePathIndex::new(query.clone());
        index.upsert_dir("root/", "root-old").await;
        let ctx = OperationContext::new();

        query.mark_stale_parent("root-old").await;
        query.insert("remote-root", "root/", "root-new").await;

        let dir_id = index.ensure_dir(&ctx, "root/dir").await.unwrap();

        assert_eq!(dir_id, "root-new:dir/");
        assert_eq!(query.create_count.load(Ordering::SeqCst), 1);
        assert_eq!(
            index.get(&ctx, "root/dir").await.unwrap().as_deref(),
            Some("root-new:dir/")
        );
    }

    async fn assert_state_invariants<Q: GdrivePathQueryer>(index: &GdrivePathIndex<Q>) {
        let state = index.state.lock().await;
        assert_eq!(state.entries.len(), state.by_seq.len());
        assert!(state.entries.len() <= state.max_entries);
    }

    #[tokio::test]
    async fn test_evicts_least_recently_used_and_stays_bounded() {
        let query = TestQuery::new();
        query.insert("remote-root", "root/", "svc-root").await;
        query.insert("svc-root", "a", "id-a-remote").await;
        query.insert("svc-root", "b", "id-b-remote").await;

        let index = GdrivePathIndex::with_max_entries(query.clone(), 2);
        let ctx = OperationContext::new();

        index.upsert_file("root/a", "id-a").await;
        index.upsert_file("root/b", "id-b").await;
        assert_eq!(index.len().await, 2);
        assert_state_invariants(&index).await;

        // Cache hit touches `root/a` so `root/b` becomes the LRU entry.
        assert_eq!(
            index.get(&ctx, "root/a").await.unwrap().as_deref(),
            Some("id-a")
        );
        assert_eq!(query.query_count.load(Ordering::SeqCst), 0);

        // Inserting `root/c` evicts `root/b` while keeping `root/a` and `root/c`.
        index.upsert_file("root/c", "id-c").await;
        assert_eq!(index.len().await, 2);
        assert!(index.contains_cached("root/a").await);
        assert!(!index.contains_cached("root/b").await);
        assert!(index.contains_cached("root/c").await);
        assert_state_invariants(&index).await;

        // Updating an existing entry at capacity does not evict an unrelated entry.
        index.upsert_file("root/c", "id-c-v2").await;
        assert_eq!(index.len().await, 2);
        assert!(index.contains_cached("root/a").await);
        assert_eq!(
            index.get(&ctx, "root/c").await.unwrap().as_deref(),
            Some("id-c-v2")
        );
        assert_eq!(query.query_count.load(Ordering::SeqCst), 0);
        assert_state_invariants(&index).await;

        // Evicted `root/b` re-resolves from remote and stays bounded.
        assert_eq!(
            index.get(&ctx, "root/b").await.unwrap().as_deref(),
            Some("id-b-remote")
        );
        assert!(query.query_count.load(Ordering::SeqCst) >= 2);
        assert_eq!(index.len().await, 2);
        assert!(index.contains_cached("root/b").await);
        assert_state_invariants(&index).await;

        // Subtree invalidation removes both entries and sequence index records cleanly.
        index.invalidate_dir("root/").await;
        assert_eq!(index.len().await, 0);
        assert_state_invariants(&index).await;

        // Default constructor enforces DEFAULT_MAX_ENTRIES.
        let default_index = GdrivePathIndex::new(TestQuery::new());
        for i in 0..(DEFAULT_MAX_ENTRIES + 64) {
            default_index
                .upsert_file(&format!("dir/file-{i}"), &format!("id-{i}"))
                .await;
        }
        assert_eq!(default_index.len().await, DEFAULT_MAX_ENTRIES);
        assert!(!default_index.contains_cached("dir/file-0").await);
        assert!(
            default_index
                .contains_cached(&format!("dir/file-{}", DEFAULT_MAX_ENTRIES + 63))
                .await
        );
        assert_state_invariants(&default_index).await;
    }

    #[tokio::test]
    async fn test_ensure_dir_concurrent_shares_single_creation_under_eviction() {
        let gate = Arc::new(Semaphore::new(0));
        let mut query = TestQuery::new();
        query.create_gate = Some(gate.clone());
        query.insert("remote-root", "root/", "svc-root").await;

        let index = GdrivePathIndex::with_max_entries(query.clone(), 1);
        index.upsert_dir("root/", "svc-root").await;
        let ctx = OperationContext::new();

        let mut first = Box::pin(index.ensure_dir(&ctx, "root/dir"));
        let mut second = Box::pin(index.ensure_dir(&ctx, "root/dir"));
        let mut cx = Context::from_waker(Waker::noop());

        assert!(first.as_mut().poll(&mut cx).is_pending());
        assert!(second.as_mut().poll(&mut cx).is_pending());
        assert_eq!(query.create_count.load(Ordering::SeqCst), 1);

        // Evict the cached ancestor while creation is in flight.
        index.upsert_file("other/evictor", "evictor-id").await;
        assert!(!index.contains_cached("root/").await);
        assert_eq!(index.len().await, 1);

        // A third concurrent caller re-resolves `root/` and still joins the
        // single in-flight creation of `root/dir/`.
        let mut third = Box::pin(index.ensure_dir(&ctx, "root/dir"));
        assert!(third.as_mut().poll(&mut cx).is_pending());
        assert_eq!(query.create_count.load(Ordering::SeqCst), 1);

        gate.release(1);
        let (first, second, third) = tokio::join!(first, second, third);
        assert_eq!(first.unwrap(), "svc-root:dir/");
        assert_eq!(second.unwrap(), "svc-root:dir/");
        assert_eq!(third.unwrap(), "svc-root:dir/");
        assert_eq!(query.create_count.load(Ordering::SeqCst), 1);
        assert_state_invariants(&index).await;

        // Evict `root/dir/` and ensure concurrent callers reuse the remote dir
        // without creating a duplicate.
        index.upsert_file("other/evictor-2", "evictor-id-2").await;
        assert!(!index.contains_cached("root/dir/").await);
        let (fourth, fifth) = tokio::join!(
            index.ensure_dir(&ctx, "root/dir"),
            index.ensure_dir(&ctx, "root/dir"),
        );
        assert_eq!(fourth.unwrap(), "svc-root:dir/");
        assert_eq!(fifth.unwrap(), "svc-root:dir/");
        assert_eq!(query.create_count.load(Ordering::SeqCst), 1);
        assert_state_invariants(&index).await;

        // Deep nested concurrent ensure_dir with capacity smaller than depth
        // still creates each segment once and respects the bound.
        let deep_query = TestQuery::new();
        let deep_index = GdrivePathIndex::with_max_entries(deep_query.clone(), 1);
        let (a, b) = tokio::join!(
            deep_index.ensure_dir(&ctx, "nested/level1/level2"),
            deep_index.ensure_dir(&ctx, "nested/level1/level2"),
        );
        assert_eq!(a.unwrap(), "remote-root:nested/:level1/:level2/");
        assert_eq!(b.unwrap(), "remote-root:nested/:level1/:level2/");
        assert_eq!(deep_query.create_count.load(Ordering::SeqCst), 3);
        assert_state_invariants(&deep_index).await;
    }
}
