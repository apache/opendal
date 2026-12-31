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
use std::collections::btree_map::Entry;
use std::fmt::Debug;
use std::ops::Bound;
use std::sync::Arc;
use std::sync::Mutex;

use crate::*;

/// Value stored in memory containing both metadata and content
#[derive(Clone)]
pub struct MemoryValue {
    pub metadata: Metadata,
    pub content: Buffer,
}

#[derive(Clone)]
pub struct MemoryCore {
    pub data: Arc<Mutex<BTreeMap<String, MemoryValue>>>,
}

/// Returns the source value if it can be copied or moved to `to`.
fn check_source_and_target<'a>(
    data: &'a BTreeMap<String, MemoryValue>,
    from: &str,
    to: &str,
    if_not_exists: bool,
) -> Result<&'a MemoryValue> {
    let value = data
        .get(from)
        .ok_or_else(|| Error::new(ErrorKind::NotFound, "memory doesn't have this path"))?;
    if if_not_exists && data.contains_key(to) {
        return Err(Error::new(
            ErrorKind::ConditionNotMatch,
            "key already exists",
        ));
    }
    Ok(value)
}

impl Debug for MemoryCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryCore").finish_non_exhaustive()
    }
}

impl MemoryCore {
    pub fn new() -> Self {
        Self {
            data: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    pub fn get(&self, key: &str) -> Result<Option<MemoryValue>> {
        Ok(self.data.lock().unwrap().get(key).cloned())
    }

    pub fn set(&self, key: &str, value: MemoryValue) -> Result<()> {
        self.data.lock().unwrap().insert(key.to_string(), value);
        Ok(())
    }

    pub fn set_if_not_exists(&self, key: &str, value: MemoryValue) -> Result<()> {
        let mut data = self.data.lock().unwrap();
        match data.entry(key.to_string()) {
            Entry::Vacant(entry) => entry.insert(value),
            Entry::Occupied(_) => {
                return Err(Error::new(
                    ErrorKind::ConditionNotMatch,
                    "key already exists",
                ));
            }
        };
        Ok(())
    }

    pub fn copy(&self, from: &str, to: &str, if_not_exists: bool) -> Result<Metadata> {
        let mut data = self.data.lock().unwrap();
        let value = check_source_and_target(&data, from, to, if_not_exists)?.clone();
        let metadata = value.metadata.clone();
        data.insert(to.to_string(), value);
        Ok(metadata)
    }

    pub fn rename(&self, from: &str, to: &str, if_not_exists: bool) -> Result<()> {
        let mut data = self.data.lock().unwrap();
        let value = check_source_and_target(&data, from, to, if_not_exists)?.clone();
        data.remove(from);
        data.insert(to.to_string(), value);
        Ok(())
    }

    pub fn delete(&self, key: &str) -> Result<()> {
        let mut data = self.data.lock().unwrap();
        if (key.is_empty() || key.ends_with('/'))
            && data
                .range::<str, _>((Bound::Excluded(key), Bound::Unbounded))
                .next()
                .is_some_and(|(child, _)| child.starts_with(key))
        {
            return Err(Error::new(ErrorKind::Unexpected, "directory not empty"));
        }
        data.remove(key);
        Ok(())
    }

    pub fn delete_recursive(&self, mut key: String, is_root: bool) -> Result<()> {
        let mut data = self.data.lock().unwrap();
        if !is_root && !key.ends_with('/') {
            data.remove(&key);
            // Start a separate range at d/ because d-foo sorts between d and d/.
            key.push('/');
        }
        let prefix = key.as_str();
        let start = if is_root {
            Bound::Excluded(prefix)
        } else {
            Bound::Included(prefix)
        };
        let keys: Vec<_> = data
            .range::<str, _>((start, Bound::Unbounded))
            .map(|(key, _)| key)
            .take_while(|key| key.starts_with(prefix))
            .cloned()
            .collect();
        for key in keys {
            data.remove(&key);
        }
        Ok(())
    }

    /// Returns the keys starting with `prefix` in OpenDAL path order.
    ///
    /// `root_key` is the stored key for the root directory marker (`"/"`).
    /// Because the root marker is stored under `root_key` rather than
    /// `"{root_key}/"`, it sorts before keys whose relative path starts with a
    /// byte smaller than `'/'` (such as `'-'` or `'.'`). Handle `root_key`
    /// separately so `"/"` is filtered and ordered by its OpenDAL path.
    pub fn scan(
        &self,
        root_key: &str,
        prefix: &str,
        start_after: Option<&str>,
    ) -> Result<Vec<String>> {
        let data = self.data.lock().unwrap();

        let include_root = prefix == root_key
            && start_after.is_none_or(|marker| "/" > marker)
            && data.contains_key(root_key);

        let abs_start_after = start_after.map(|marker| format!("{root_key}{marker}"));
        let lower = match abs_start_after.as_deref() {
            Some(marker) if marker >= prefix => Bound::Excluded(marker),
            _ if prefix == root_key => Bound::Excluded(root_key),
            _ => Bound::Included(prefix),
        };

        let mut keys: Vec<String> = data
            .range::<str, _>((lower, Bound::Unbounded))
            .map(|(key, _)| key)
            .take_while(|key| key.starts_with(prefix))
            .cloned()
            .collect();

        if include_root {
            let pos = keys
                .partition_point(|key| key.strip_prefix(root_key).unwrap_or(key.as_str()) < "/");
            keys.insert(pos, root_key.to_string());
        }

        Ok(keys)
    }

    /// Returns the non-recursive keys starting with `prefix` in OpenDAL path order,
    /// folding each subdirectory into a single trailing-slash key without scanning
    /// all of its descendants.
    ///
    /// `root_key` is handled with the same OpenDAL path ordering as [`Self::scan`].
    pub fn scan_shallow(
        &self,
        root_key: &str,
        prefix: &str,
        start_after: Option<&str>,
    ) -> Result<Vec<String>> {
        // Step through a few consecutive descendants on the active leaf iterator before
        // paying for a top-down B-Tree seek so singleton and tiny directories stay O(1).
        const SUBTREE_SEEK_THRESHOLD: usize = 8;

        let data = self.data.lock().unwrap();

        let rel_prefix = &prefix[root_key.len()..];
        let mut root_pending = prefix == root_key
            && start_after.is_none_or(|marker| "/" > marker)
            && data.contains_key(root_key);

        let mut jump_buf = String::new();

        // Non-recursive lists fold `d/x` and `d/y` into `d/`. If the marker is `d/` or `d/x`,
        // jump straight past the entire `d/` subtree instead of scanning and filtering it.
        let mut range = if let Some(marker) = start_after
            && let Some(rest) = marker.strip_prefix(rel_prefix)
            && let Some(idx) = rest.find('/')
        {
            write_next_after_dir(&mut jump_buf, prefix, &rest[..idx]);
            data.range::<str, _>((Bound::Included(jump_buf.as_str()), Bound::Unbounded))
        } else {
            let abs_start_after = start_after.map(|marker| format!("{root_key}{marker}"));
            let lower = match abs_start_after.as_deref() {
                Some(marker) if marker >= prefix => Bound::Excluded(marker),
                _ if prefix == root_key => Bound::Excluded(root_key),
                _ => Bound::Included(prefix),
            };
            data.range::<str, _>((lower, Bound::Unbounded))
        };

        let mut keys = Vec::new();
        let mut current = range.next();

        while let Some((key, _)) = current {
            if !key.starts_with(prefix) {
                break;
            }

            if root_pending && &key[root_key.len()..] >= "/" {
                keys.push(root_key.to_string());
                root_pending = false;
                if key[root_key.len()..].starts_with('/') {
                    write_next_after_dir(&mut jump_buf, root_key, "");
                    range = data
                        .range::<str, _>((Bound::Included(jump_buf.as_str()), Bound::Unbounded));
                    current = range.next();
                    continue;
                }
            }

            let suffix = &key[prefix.len()..];
            if let Some(idx) = suffix.find('/') {
                let dir_key = &key[..prefix.len() + idx + 1];
                keys.push(dir_key.to_string());

                current = range.next();
                let mut skipped = 0;
                while let Some((next_key, _)) = current
                    && next_key.starts_with(dir_key)
                {
                    skipped += 1;
                    if skipped == SUBTREE_SEEK_THRESHOLD {
                        write_next_after_dir(&mut jump_buf, prefix, &suffix[..idx]);
                        range = data.range::<str, _>((
                            Bound::Included(jump_buf.as_str()),
                            Bound::Unbounded,
                        ));
                        current = range.next();
                        break;
                    }
                    current = range.next();
                }
            } else {
                keys.push(key.clone());
                current = range.next();
            }
        }

        if root_pending {
            keys.push(root_key.to_string());
        }

        Ok(keys)
    }
}

/// Write the smallest valid UTF-8 string strictly greater than every key starting
/// with `"{prefix}{segment}/"`.
///
/// `'/'` is `0x2F` and `'0'` is `0x30`, so replacing the trailing `'/'` with `'0'`
/// gives an exact inclusive lower bound for the first key after the subtree.
fn write_next_after_dir(buf: &mut String, prefix: &str, segment: &str) {
    buf.clear();
    buf.reserve(prefix.len() + segment.len() + 1);
    buf.push_str(prefix);
    buf.push_str(segment);
    buf.push('0');
}
