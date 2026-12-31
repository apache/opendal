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

use std::fmt::Debug;
use std::sync::Arc;

use super::MEMORY_SCHEME;
use super::config::MemoryConfig;
use super::core::*;
use super::deleter::MemoryDeleter;
use super::lister::MemoryLister;
use super::writer::MemoryWriter;
use crate::raw::oio;
use crate::raw::*;
use crate::*;

/// In memory service support. (BTreeMap Based)
#[doc = include_str!("docs.md")]
#[derive(Debug, Default)]
pub struct MemoryBuilder {
    pub(super) config: MemoryConfig,
}

impl MemoryBuilder {
    /// Set the root for BTreeMap.
    pub fn root(mut self, path: &str) -> Self {
        self.config.root = Some(path.into());
        self
    }
}

impl Builder for MemoryBuilder {
    type Config = MemoryConfig;

    fn build(self) -> Result<impl Service> {
        let root = normalize_root(self.config.root.as_deref().unwrap_or("/"));

        let core = MemoryCore::new();
        Ok(MemoryBackend::new(core).with_normalized_root(root))
    }
}

/// MemoryBackend implements [`Service`] for the in-memory map.
#[derive(Debug, Clone)]
pub struct MemoryBackend {
    core: Arc<MemoryCore>,
    root: String,
    info: ServiceInfo,
    capability: Capability,
}

impl MemoryBackend {
    fn new(core: MemoryCore) -> Self {
        let capability = Capability::new()
            .with_read(true)
            .with_read_with_suffix(true)
            .with_write(true)
            .with_create_dir(true)
            .with_write_can_empty(true)
            .with_write_with_if_not_exists(true)
            .with_write_with_user_metadata(true)
            .with_delete(true)
            .with_delete_with_recursive(true)
            .with_stat(true)
            .with_list(true)
            .with_list_with_recursive(true)
            .with_list_with_start_after(true)
            .with_copy(true)
            .with_copy_with_if_not_exists(true)
            .with_rename(true)
            .with_rename_with_if_not_exists(true);

        Self {
            info: ServiceInfo::new(MEMORY_SCHEME, "/", format!("{:p}", Arc::as_ptr(&core.data))),
            core: Arc::new(core),
            root: "/".to_string(),
            capability,
        }
    }

    fn with_normalized_root(mut self, root: String) -> Self {
        self.info = ServiceInfo::new(MEMORY_SCHEME, root.clone(), self.info.name());
        self.root = root;
        self
    }
}

impl Service for MemoryBackend {
    type Reader = oio::StreamReader<MemoryReader>;
    type Writer = MemoryWriter;
    type Lister = MemoryLister;
    type Deleter = oio::OneShotDeleter<MemoryDeleter>;
    type Copier = oio::OneShotCopier;
    type Composer = ();

    fn info(&self) -> ServiceInfo {
        self.info.clone()
    }

    fn capability(&self) -> Capability {
        self.capability
    }

    fn hints(&self) -> Hints {
        Hints::new().with_file_and_dir_coexist(true)
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        _: OpCreateDir,
    ) -> Result<RpCreateDir> {
        write_empty_dir_marker(self, ctx, path).await
    }

    async fn stat(&self, _: &OperationContext, path: &str, _: OpStat) -> Result<RpStat> {
        let p = build_absolute_path(&self.root, path);

        if p == build_absolute_path(&self.root, "") {
            Ok(RpStat::new(MetadataBuilder::dir().build()))
        } else {
            match self.core.get(&p)? {
                Some(value) => Ok(RpStat::new(value.metadata)),
                None => Err(Error::new(
                    ErrorKind::NotFound,
                    "memory doesn't have this path",
                )),
            }
        }
    }

    fn read(&self, _ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        Ok(oio::StreamReader::new(MemoryReader::new(
            self.clone(),
            path,
            args,
        )))
    }

    fn write(&self, _ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        let p = build_absolute_path(&self.root, path);
        Ok(MemoryWriter::new(self.core.clone(), p, args))
    }

    fn delete(&self, _ctx: &OperationContext) -> Result<Self::Deleter> {
        Ok(oio::OneShotDeleter::new(MemoryDeleter::new(
            self.core.clone(),
            self.root.clone(),
        )))
    }

    fn list(&self, _ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        let root_key = &self.root[1..];
        let p = build_absolute_path(&self.root, path);
        let keys = if args.recursive() {
            self.core.scan(root_key, &p, args.start_after())?
        } else {
            self.core.scan_shallow(root_key, &p, args.start_after())?
        };

        Ok(MemoryLister::new(&self.root, keys))
    }

    fn copy(
        &self,
        _: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        let core = self.core.clone();
        let from = build_absolute_path(&self.root, from);
        let to = build_absolute_path(&self.root, to);
        let if_not_exists = args.if_not_exists();
        Ok(oio::OneShotCopier::new_with(move || {
            std::future::ready(core.copy(&from, &to, if_not_exists))
        }))
    }

    async fn rename(
        &self,
        _: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        let from = build_absolute_path(&self.root, from);
        let to = build_absolute_path(&self.root, to);
        self.core.rename(&from, &to, args.if_not_exists())?;
        Ok(RpRename::new())
    }

    async fn presign(&self, _: &OperationContext, _: &str, _: OpPresign) -> Result<RpPresign> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }
}

/// Reader returned by this backend.
pub struct MemoryReader {
    backend: MemoryBackend,
    path: String,
}

impl MemoryReader {
    fn new(backend: MemoryBackend, path: &str, _: OpRead) -> Self {
        Self {
            backend,
            path: path.to_string(),
        }
    }
}

impl oio::StreamRead for MemoryReader {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let backend = &self.backend;
        let path = self.path.as_str();
        let p = build_absolute_path(&backend.root, path);

        let value = match backend.core.get(&p)? {
            Some(value) => value,
            None => {
                return Err(Error::new(
                    ErrorKind::NotFound,
                    "memory doesn't have this path",
                ));
            }
        };

        let content = value
            .content
            .slice(range.to_content_range(value.content.len())?);
        Ok((
            RpRead::new(value.metadata),
            Box::new(content) as Box<dyn oio::ReadStreamDyn>,
        ))
    }
}

#[cfg(test)]
mod tests {
    use crate::raw::oio::Write as _;
    use crate::raw::{OpWrite, Service as _};
    use crate::*;

    #[tokio::test]
    async fn test_write_content_language_overwrite() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        let path = "test.txt";
        let written = op.write_with(path, "hello").content_language("en").await?;
        assert_eq!(written.content_language(), Some("en"));
        assert_eq!(op.stat(path).await?.content_language(), Some("en"));

        op.write(path, "bonjour").await?;
        assert_eq!(op.stat(path).await?.content_language(), None);
        Ok(())
    }

    #[tokio::test]
    async fn test_writer_close_and_overwrite_user_metadata() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        let path = "test.txt";
        let mut writer = op
            .writer_with(path)
            .user_metadata([("owner".to_string(), "opendal".to_string())])
            .await?;
        writer.write("hello").await?;
        let written = writer.close().await?;
        assert_eq!(
            written
                .user_metadata()
                .and_then(|metadata| metadata.get("owner")),
            Some("opendal")
        );

        op.write_with(path, "bonjour").user_metadata([]).await?;
        assert!(op.stat(path).await?.user_metadata().unwrap().is_empty());

        op.write(path, "hello again").await?;
        assert!(op.stat(path).await?.user_metadata().is_none());
        Ok(())
    }

    #[tokio::test]
    async fn test_writer_close_retry_keeps_content() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        let path = "test.txt";
        op.write(path, "old").await?;

        let mut writer = op.writer_with(path).if_not_exists(true).await?;
        writer.write("hello, ").await?;
        writer.write("world").await?;
        for _ in 0..2 {
            let err = writer.close().await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
            assert_eq!(op.read(path).await?.to_vec(), b"old");
        }

        op.delete(path).await?;
        let written = writer.close().await?;
        assert_eq!(op.read(path).await?.to_vec(), b"hello, world");
        assert_eq!(written.content_length(), 12);
        Ok(())
    }

    #[tokio::test]
    async fn test_write_after_failed_close_keeps_content() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        let path = "test.txt";
        op.write(path, "old").await?;

        let mut writer = op.writer_with(path).if_not_exists(true).await?;
        writer.write("hello, ").await?;
        writer.close().await.unwrap_err();
        op.delete(path).await?;
        writer.write("world").await?;
        writer.close().await?;
        assert_eq!(op.read(path).await?.to_vec(), b"hello, world");
        Ok(())
    }

    #[tokio::test]
    async fn test_list_with_start_after() {
        // (name, path, recursive, start_after, expected)
        let cases: &[(&str, &str, bool, &str, &[&str])] = &[
            ("before prefix", "a/d/", true, "0", &["a/d/x", "a/d/y"]),
            ("at key", "a/", true, "a/2", &["a/d/x", "a/d/y", "a/z"]),
            ("between keys", "a/d/", true, "a/d/w", &["a/d/x", "a/d/y"]),
            ("key in folder", "a/", true, "a/d/x", &["a/d/y", "a/z"]),
            ("after prefix", "a/", true, "a0", &[]),
            ("folds folders", "a/", false, "a/1", &["a/2", "a/d/", "a/z"]),
            ("before folder", "a/", false, "a/c", &["a/d/", "a/z"]),
            ("at folder skips it", "a/", false, "a/d/", &["a/z"]),
            ("in folder skips it", "a/", false, "a/d/x", &["a/z"]),
            ("prefix without slash", "a/d", false, "a/d/x", &[]),
            ("list root", "/", false, "a/2", &["a0", "b/"]),
            ("list root recursively", "/", true, "a0", &["b/1"]),
        ];

        for root in ["/", "/root/"] {
            let op = Operator::new(services::Memory::default().root(root)).unwrap();
            for path in ["a/1", "a/2", "a/d/x", "a/d/y", "a/z", "a0", "b/1"] {
                op.write(path, "x").await.unwrap();
            }

            for &(name, path, recursive, start_after, expected) in cases {
                let actual: Vec<String> = op
                    .list_with(path)
                    .recursive(recursive)
                    .start_after(start_after)
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|e| e.path().to_string())
                    .collect();
                assert_eq!(actual, expected, "{name} (root {root})");
            }
        }
    }

    #[tokio::test]
    async fn test_create_dir_canonical_paths() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        for path in ["a/b", "a/b/"] {
            op.create_dir(path).await?;
            assert!(op.stat("a/b/").await?.is_dir());
            assert!(!op.exists("a/b").await?);
            let entries = op.list("a/").await?;
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].path(), "a/b/");
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_create_dir_root_and_list() -> Result<()> {
        for root in ["/", "/sub/"] {
            let builder = if root == "/" {
                services::Memory::default()
            } else {
                services::Memory::default().root(root)
            };
            let op = Operator::new(builder)?;
            assert!(op.info().capability().create_dir());
            assert_eq!(op.stat("/").await?.mode(), EntryMode::DIR);
            assert!(op.list("/").await?.is_empty());

            op.create_dir("/").await?;
            assert_eq!(op.stat("/").await?.mode(), EntryMode::DIR);

            for entries in [
                op.list("/").await?,
                op.list("").await?,
                op.list_with("/").recursive(true).await?,
                op.list_with("").recursive(true).await?,
            ] {
                assert!(entries.is_empty(), "root {root}");
            }

            op.create_dir("a/").await?;
            op.write("a/b.txt", "hello").await?;

            let flat: Vec<_> = op
                .list("/")
                .await?
                .into_iter()
                .map(|e| (e.path().to_string(), e.metadata().mode()))
                .collect();
            assert_eq!(
                flat,
                vec![("a/".to_string(), EntryMode::DIR)],
                "root {root}"
            );

            let recursive: Vec<_> = op
                .list_with("/")
                .recursive(true)
                .await?
                .into_iter()
                .map(|e| (e.path().to_string(), e.metadata().mode()))
                .collect();
            assert_eq!(
                recursive,
                vec![
                    ("a/".to_string(), EntryMode::DIR),
                    ("a/b.txt".to_string(), EntryMode::FILE),
                ],
                "root {root}"
            );

            let sub: Vec<_> = op
                .list("a/")
                .await?
                .into_iter()
                .map(|e| (e.path().to_string(), e.metadata().mode()))
                .collect();
            assert_eq!(
                sub,
                vec![
                    ("a/".to_string(), EntryMode::DIR),
                    ("a/b.txt".to_string(), EntryMode::FILE),
                ],
                "root {root}"
            );

            let after_root: Vec<_> = op
                .list_with("/")
                .start_after("/")
                .await?
                .into_iter()
                .map(|e| e.path().to_string())
                .collect();
            assert_eq!(after_root, vec!["a/".to_string()], "root {root}");

            op.delete_with("a/").recursive(true).await?;
            op.delete("/").await?;
            assert!(op.list("/").await?.is_empty(), "root {root}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_list_with_start_after_root_and_pre_slash_keys() -> Result<()> {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let cases: &[(&str, bool, Option<&str>, &[&str])] = &[
                (
                    "no marker non-recursive",
                    false,
                    None,
                    &["-dir/", "-first.txt", ".env", "/", "0.txt", "a.txt", "a/"],
                ),
                (
                    "no marker recursive",
                    true,
                    None,
                    &[
                        "-dir/x",
                        "-dir/y",
                        "-first.txt",
                        ".env",
                        "/",
                        "0.txt",
                        "a.txt",
                        "a/1",
                    ],
                ),
                (
                    "empty marker non-recursive",
                    false,
                    Some(""),
                    &["-dir/", "-first.txt", ".env", "/", "0.txt", "a.txt", "a/"],
                ),
                (
                    "empty marker recursive",
                    true,
                    Some(""),
                    &[
                        "-dir/x",
                        "-dir/y",
                        "-first.txt",
                        ".env",
                        "/",
                        "0.txt",
                        "a.txt",
                        "a/1",
                    ],
                ),
                (
                    "pre-slash folder marker non-recursive",
                    false,
                    Some("-dir/x"),
                    &["-first.txt", ".env", "/", "0.txt", "a.txt", "a/"],
                ),
                (
                    "pre-slash folder marker recursive",
                    true,
                    Some("-dir/x"),
                    &["-dir/y", "-first.txt", ".env", "/", "0.txt", "a.txt", "a/1"],
                ),
                (
                    "pre-slash file marker non-recursive",
                    false,
                    Some("-first.txt"),
                    &[".env", "/", "0.txt", "a.txt", "a/"],
                ),
                (
                    "pre-slash file marker recursive",
                    true,
                    Some("-first.txt"),
                    &[".env", "/", "0.txt", "a.txt", "a/1"],
                ),
                (
                    "root marker non-recursive",
                    false,
                    Some("/"),
                    &["0.txt", "a.txt", "a/"],
                ),
                (
                    "root marker recursive",
                    true,
                    Some("/"),
                    &["0.txt", "a.txt", "a/1"],
                ),
                (
                    "leading-slash marker non-recursive",
                    false,
                    Some("/a"),
                    &["0.txt", "a.txt", "a/"],
                ),
                (
                    "leading-slash marker recursive",
                    true,
                    Some("/a"),
                    &["0.txt", "a.txt", "a/1"],
                ),
            ];

            for root in ["/", "/root/"] {
                let op = Operator::new(services::Memory::default().root(root))?;
                // Cover root markers written before create_dir("/") became a no-op.
                let mut writer = op
                    .base_service()
                    .write(op.base_context(), "/", OpWrite::new())?;
                writer.close().await?;
                for path in [
                    "-dir/x",
                    "-dir/y",
                    "-first.txt",
                    ".env",
                    "0.txt",
                    "a.txt",
                    "a/1",
                ] {
                    op.write(path, "x").await?;
                }

                for &(name, recursive, start_after, expected) in cases {
                    let mut list = op.list_with("/").recursive(recursive);
                    if let Some(marker) = start_after {
                        list = list.start_after(marker);
                    }
                    let actual: Vec<String> = list
                        .await?
                        .into_iter()
                        .map(|e| e.path().to_string())
                        .collect();
                    assert_eq!(actual, expected, "{name} (root {root})");
                    if let Some(marker) = start_after {
                        assert!(
                            actual.iter().all(|p| p.as_str() > marker),
                            "{name} (root {root}) violated entry.path() > start_after"
                        );
                    }
                }
            }
            Ok(())
        })
        .await
        .expect("memory list start_after test timed out")
    }

    #[tokio::test]
    async fn test_dir_marker_stored_as_dir_metadata() -> Result<()> {
        let srv: crate::raw::Servicer = std::sync::Arc::new(services::Memory::default().build()?);
        let op = Operator::from_parts(OperationContext::default(), srv);
        op.create_dir("a/").await?;
        assert_eq!(op.stat("a/").await?.mode(), EntryMode::DIR);
        Ok(())
    }

    #[tokio::test]
    async fn test_non_recursive_list_matches_reference_hierarchy_lister() -> Result<()> {
        use super::{MemoryBackend, MemoryCore, MemoryLister};
        use crate::raw::oio::List as _;
        use crate::raw::{build_absolute_path, normalize_root, oio};

        let prefixes = [
            "/", "a/", "a/d", "a/d/", "deep/", "missing/", "目录/", "目录",
        ];
        let markers: &[Option<&str>] = &[
            None,
            Some(""),
            Some("-dir/"),
            Some("-dir/x"),
            Some("-first.txt"),
            Some(".env"),
            Some("/"),
            Some("/a"),
            Some("0"),
            Some("a/"),
            Some("a/d"),
            Some("a/d/"),
            Some("a/d/x"),
            Some("a/d0"),
            Some("deep/d0/sub/03"),
            Some("目录."),
            Some("目录/"),
            Some("目录/文件1"),
            Some("目录0"),
            Some("z"),
        ];

        #[derive(Default)]
        struct SharedMemoryBuilder(Option<MemoryBackend>);

        impl Builder for SharedMemoryBuilder {
            type Config = super::MemoryConfig;

            fn build(self) -> Result<impl crate::raw::Service> {
                Ok(self.0.expect("backend must be provided"))
            }
        }

        for root in ["/", "/root/", "/nested/root/"] {
            let norm_root = normalize_root(root);
            let root_key = &norm_root[1..];

            for with_root_marker in [false, true] {
                let core = MemoryCore::new();
                let backend =
                    MemoryBackend::new(core.clone()).with_normalized_root(norm_root.clone());
                let op = Operator::new(SharedMemoryBuilder(Some(backend)))?;

                if with_root_marker {
                    let mut writer =
                        op.base_service()
                            .write(op.base_context(), "/", OpWrite::new())?;
                    writer.close().await?;
                }

                for (path, body) in [
                    ("-dir/x", "1"),
                    ("-dir/y", "22"),
                    ("-first.txt", "333"),
                    (".env", "4444"),
                    ("0.txt", "5"),
                    ("a/d", "file-coexist"),
                    ("a/d-1", "pre-slash"),
                    ("a/d.txt", "dot"),
                    ("a/d/x", "x"),
                    ("a/d/y", "yy"),
                    ("a/d/sub/z", "zzz"),
                    ("a/d0", "post-slash-zero"),
                    ("a/da", "da"),
                    ("a/da/1", "1"),
                    ("single/only", "s"),
                    ("目录.", "utf8-dot"),
                    ("目录/文件1", "u1"),
                    ("目录/文件2", "u2"),
                    ("目录0", "utf8-zero"),
                ] {
                    op.write(path, body).await?;
                }
                op.create_dir("a/d/").await?;
                op.create_dir("empty/").await?;
                for i in 0..16usize {
                    op.write(&format!("deep/d0/sub/{i:02}"), "deep-v").await?;
                    op.write(&format!("目录/子/深/{i:02}"), "utf8-deep").await?;
                }

                for &prefix in &prefixes {
                    let p = build_absolute_path(&norm_root, prefix);
                    for &marker in markers {
                        let mut op_list = op.list_with(prefix).recursive(false);
                        if let Some(m) = marker {
                            op_list = op_list.start_after(m);
                        }
                        let actual: Vec<(String, EntryMode, u64)> = op_list
                            .await?
                            .into_iter()
                            .map(|e| {
                                (
                                    e.path().to_string(),
                                    e.metadata().mode(),
                                    e.metadata().content_length(),
                                )
                            })
                            .collect();

                        // Reference oracle: eager scan + original keys.retain + HierarchyLister.
                        let mut ref_keys = core.scan(root_key, &p, marker)?;
                        if let Some(m) = marker
                            && let Some(rest) = m.strip_prefix(&p[root_key.len()..])
                            && let Some(idx) = rest.find('/')
                        {
                            let dir = format!("{p}{}", &rest[..=idx]);
                            ref_keys.retain(|key| !key.starts_with(&dir));
                        }
                        let mut ref_lister = oio::HierarchyLister::new(
                            MemoryLister::new(&norm_root, ref_keys),
                            prefix,
                            false,
                        );
                        let mut expected = Vec::new();
                        while let Some(entry) = ref_lister.next().await? {
                            let path = entry.path().to_string();
                            let (mode, len) = if entry.mode() == EntryMode::Unknown {
                                let meta = op.stat(&path).await?;
                                (meta.mode(), meta.content_length())
                            } else {
                                (entry.mode(), entry.metadata().content_length())
                            };
                            expected.push((path, mode, len));
                        }

                        assert_eq!(
                            actual, expected,
                            "mismatch root={root} root_marker={with_root_marker} prefix={prefix} marker={marker:?}"
                        );
                    }
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_non_recursive_list_preserves_snapshot_and_live_metadata() -> Result<()> {
        use futures::TryStreamExt;

        let op = Operator::new(services::Memory::default())?;
        op.write("dir/a.txt", "123").await?;
        op.write("dir/b.txt", "1234").await?;
        op.write_with("dir/sub/nested.txt", "payload")
            .content_type("text/plain")
            .user_metadata([("k".to_string(), "v".to_string())])
            .await?;

        let mut lister = op.lister("dir/").await?;

        // Mutate after lister creation to verify unchanged snapshot + live-stat behavior.
        op.write("dir/a.txt", "0123456789").await?;
        op.delete("dir/b.txt").await?;
        op.write("dir/c.txt", "late").await?;

        let first = lister.try_next().await?.expect("dir/a.txt");
        assert_eq!(first.path(), "dir/a.txt");
        assert_eq!(first.metadata().mode(), EntryMode::FILE);
        assert_eq!(first.metadata().content_length(), 10);

        let second = lister.try_next().await?.expect("dir/b.txt");
        assert_eq!(second.path(), "dir/b.txt");
        assert_eq!(second.metadata().mode(), EntryMode::Unknown);

        let third = lister.try_next().await?.expect("dir/sub/");
        assert_eq!(third.path(), "dir/sub/");
        assert_eq!(third.metadata().mode(), EntryMode::DIR);
        assert_eq!(third.metadata().content_length(), 0);
        assert_eq!(third.metadata().content_type(), None);
        assert!(third.metadata().user_metadata().is_none());

        assert!(lister.try_next().await?.is_none());

        // Exhaustion must stay permanent even after subsequent writes.
        op.write("dir/z.txt", "after-done").await?;
        assert!(lister.try_next().await?.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn test_copy_and_rename() -> Result<()> {
        let op = Operator::new(services::Memory::default().root("/root/"))?;
        op.write_with("from", "new")
            .content_type("text/plain")
            .await?;
        op.write("to", "old").await?;
        op.write("to/child", "child").await?;

        let err = op.copy_with("from", "to").if_not_exists(true).await;
        assert_eq!(err.unwrap_err().kind(), ErrorKind::ConditionNotMatch);
        let err = op.rename_with("from", "to").if_not_exists(true).await;
        assert_eq!(err.unwrap_err().kind(), ErrorKind::ConditionNotMatch);
        assert_eq!(op.read("from").await?.to_vec(), b"new");
        assert_eq!(op.read("to").await?.to_vec(), b"old");

        let copied = op.copy("from", "to").await?;
        assert_eq!(copied.content_length(), 3);
        assert_eq!(op.stat("to").await?.content_type(), Some("text/plain"));
        assert_eq!(op.read("from").await?.to_vec(), b"new");

        op.rename("from", "to").await?;
        assert!(!op.exists("from").await?);
        assert_eq!(op.read("to").await?.to_vec(), b"new");
        assert_eq!(op.read("to/child").await?.to_vec(), b"child");

        let err = op.rename("from", "to").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotFound);
        assert_eq!(op.read("to").await?.to_vec(), b"new");
        Ok(())
    }
}
