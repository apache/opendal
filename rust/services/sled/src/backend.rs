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

use super::SLED_SCHEME;
use super::config::SledConfig;
use super::core::*;
use super::deleter::SledDeleter;
use super::lister::SledLister;
use super::reader::*;
use super::writer::SledWriter;
use opendal_core::raw::*;
use opendal_core::*;

// https://github.com/spacejam/sled/blob/69294e59c718289ab3cb6bd03ac3b9e1e072a1e7/src/db.rs#L5
const DEFAULT_TREE_ID: &str = r#"__sled__default"#;

/// Sled services support.
#[doc = include_str!("docs.md")]
#[derive(Debug, Default)]
pub struct SledBuilder {
    pub(super) config: SledConfig,
}

impl SledBuilder {
    /// Set the path to the sled data directory. Will create if not exists.
    pub fn datadir(mut self, path: &str) -> Self {
        self.config.datadir = Some(path.into());
        self
    }

    /// Set the tree for sled.
    pub fn tree(mut self, tree: &str) -> Self {
        self.config.tree = Some(tree.into());
        self
    }

    /// Set the root for sled.
    pub fn root(mut self, root: &str) -> Self {
        self.config.root = if root.is_empty() {
            None
        } else {
            Some(root.to_string())
        };

        self
    }
}

impl Builder for SledBuilder {
    type Config = SledConfig;

    fn build(self) -> Result<impl Service> {
        // Sled resolves an empty data directory to the current working directory.
        let datadir_path = self
            .config
            .datadir
            .filter(|v| !v.is_empty())
            .ok_or_else(|| {
                Error::new(ErrorKind::ConfigInvalid, "datadir is required but not set")
                    .with_context("service", SLED_SCHEME)
            })?;

        let db = sled::open(&datadir_path).map_err(|e| {
            Error::new(ErrorKind::ConfigInvalid, "open db")
                .with_context("service", SLED_SCHEME)
                .with_context("datadir", datadir_path.clone())
                .set_source(e)
        })?;

        // use "default" tree if not set
        let tree_name = self
            .config
            .tree
            .unwrap_or_else(|| DEFAULT_TREE_ID.to_string());

        let tree = db.open_tree(&tree_name).map_err(|e| {
            Error::new(ErrorKind::ConfigInvalid, "open tree")
                .with_context("service", SLED_SCHEME)
                .with_context("datadir", datadir_path.clone())
                .with_context("tree", tree_name.clone())
                .set_source(e)
        })?;

        let root = normalize_root(&self.config.root.unwrap_or_default());

        Ok(SledBackend::new(SledCore {
            datadir: datadir_path,
            tree,
        })
        .with_normalized_root(root))
    }
}

/// Backend for sled services.
#[derive(Clone, Debug)]
pub struct SledBackend {
    pub(crate) core: Arc<SledCore>,
    pub(crate) root: String,
    pub(crate) info: ServiceInfo,
    pub(crate) capability: Capability,
}

impl SledBackend {
    pub fn new(core: SledCore) -> Self {
        let info = ServiceInfo::new(SLED_SCHEME, "/", &core.datadir);
        let capability = Capability::new()
            .with_read(true)
            .with_stat(true)
            .with_write(true)
            .with_create_dir(true)
            .with_write_can_empty(true)
            .with_delete(true)
            .with_rename(true)
            .with_rename_with_if_not_exists(true)
            .with_list(true)
            .with_list_with_recursive(true);

        Self {
            core: Arc::new(core),
            root: "/".to_string(),
            info,
            capability,
        }
    }

    fn with_normalized_root(mut self, root: String) -> Self {
        self.info = self.info.with_root(&root);
        self.root = root;
        self
    }
}

impl Service for SledBackend {
    type Reader = oio::StreamReader<SledReader>;
    type Writer = SledWriter;
    type Lister = oio::HierarchyLister<SledLister>;
    type Deleter = oio::OneShotDeleter<SledDeleter>;
    type Copier = ();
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

    async fn stat(&self, _ctx: &OperationContext, path: &str, _: OpStat) -> Result<RpStat> {
        let p = build_absolute_path(&self.root, path);

        if p == build_absolute_path(&self.root, "") {
            Ok(RpStat::new(MetadataBuilder::dir().build()))
        } else {
            let bs = self.core.get(&p)?;
            match bs {
                Some(bs) => {
                    let metadata = if p.ends_with('/') {
                        MetadataBuilder::dir()
                    } else {
                        MetadataBuilder::file(bs.len() as u64)
                    };
                    Ok(RpStat::new(metadata.build()))
                }
                None => Err(Error::new(ErrorKind::NotFound, "kv not found in sled")),
            }
        }
    }
    fn read(&self, _ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        Ok(oio::StreamReader::new(SledReader::new(
            self.clone(),
            path,
            args,
        )))
    }

    fn write(&self, _ctx: &OperationContext, path: &str, _: OpWrite) -> Result<Self::Writer> {
        let p = build_absolute_path(&self.root, path);
        let writer = SledWriter::new(self.core.clone(), p);
        Ok(writer)
    }

    fn delete(&self, _ctx: &OperationContext) -> Result<Self::Deleter> {
        let deleter = SledDeleter::new(self.core.clone(), self.root.clone());
        Ok(oio::OneShotDeleter::new(deleter))
    }

    fn list(&self, _ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        let p = build_absolute_path(&self.root, path);
        let lister = SledLister::new(self.core.clone(), self.root.clone(), p)?;
        Ok(oio::HierarchyLister::new(lister, path, args.recursive()))
    }

    fn copy(
        &self,
        _ctx: &OperationContext,
        _from: &str,
        _to: &str,
        _args: OpCopy,
    ) -> Result<Self::Copier> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    async fn rename(
        &self,
        _ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        let from = build_absolute_path(&self.root, from);
        let to = build_absolute_path(&self.root, to);
        self.core.rename(&from, &to, args.if_not_exists())?;
        Ok(RpRename::default())
    }

    async fn presign(
        &self,
        _ctx: &OperationContext,
        _path: &str,
        _args: OpPresign,
    ) -> Result<RpPresign> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use opendal_core::raw::oio::Write as _;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(prefix: &str) -> Self {
            static COUNTER: AtomicUsize = AtomicUsize::new(0);
            let id = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir()
                .join(format!("opendal-sled-{prefix}-{}-{id}", std::process::id()));
            let _ = std::fs::remove_dir_all(&path);
            Self(path)
        }

        fn path_str(&self) -> &str {
            self.0
                .to_str()
                .expect("temp dir path should be valid utf-8")
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[tokio::test]
    async fn test_create_dir_root_and_list() -> Result<()> {
        for root in ["/", "/sub/"] {
            let dir = TempDir::new("create-dir-root");
            let builder = SledBuilder::default().datadir(dir.path_str());
            let builder = if root == "/" {
                builder
            } else {
                builder.root(root)
            };
            let op = Operator::new(builder)?.layer(layers::SimulateLayer::default());

            op.create_dir("/").await?;

            for entries in [
                op.list("/").await?,
                op.list_with("/").recursive(true).await?,
            ] {
                assert!(entries.is_empty(), "root {root}");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_root_stat() -> Result<()> {
        let ctx = OperationContext::default();
        for root in ["/", "/sub/"] {
            let dir = TempDir::new("root-stat");
            let builder = SledBuilder::default().datadir(dir.path_str());
            let builder = if root == "/" {
                builder
            } else {
                builder.root(root)
            };
            let service = builder.build()?;

            assert_eq!(
                service
                    .stat(&ctx, "/", OpStat::default())
                    .await?
                    .into_metadata()
                    .mode(),
                EntryMode::DIR,
                "root {root}"
            );

            let mut writer = service.write(&ctx, "/", OpWrite::default())?;
            writer.close().await?;

            assert_eq!(
                service
                    .stat(&ctx, "/", OpStat::default())
                    .await?
                    .into_metadata()
                    .mode(),
                EntryMode::DIR,
                "root {root}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_dir_marker_stat_metadata() -> Result<()> {
        for root in ["/", "/sub/"] {
            let dir = TempDir::new("dir-marker-stat");
            let builder = SledBuilder::default().datadir(dir.path_str());
            let builder = if root == "/" {
                builder
            } else {
                builder.root(root)
            };
            let srv: Servicer = Arc::new(builder.build()?);
            let op = Operator::from_parts(OperationContext::default(), srv)
                .layer(layers::SimulateLayer::default().with_stat_dir(false));

            op.create_dir("a/").await?;
            assert_eq!(op.stat("a/").await?.mode(), EntryMode::DIR, "root {root}");

            op.write("a/file.txt", "hello").await?;
            let meta = op.stat("a/file.txt").await?;
            assert_eq!(meta.mode(), EntryMode::FILE, "root {root}");
            assert_eq!(meta.content_length(), 5, "root {root}");

            let err = op.stat("missing/").await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::NotFound, "root {root}");
        }
        Ok(())
    }

    #[test]
    fn test_empty_datadir() -> Result<()> {
        let err = SledBuilder::default().datadir("").build().unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

        let err = SledBuilder::default()
            .datadir("/some/path")
            .datadir("")
            .build()
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

        let err = SledConfig::from_iter([("datadir".to_string(), String::new())])?
            .into_builder()
            .build()
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

        Ok(())
    }

    #[tokio::test]
    async fn test_service_rename_same_path_preserves_value() -> Result<()> {
        let dir = TempDir::new("rename-same-path");
        let service = Arc::new(SledBuilder::default().datadir(dir.path_str()).build()?);
        let op = Operator::from_parts(OperationContext::default(), service.clone());
        op.write("k", "value").await?;

        Service::rename(
            service.as_ref(),
            op.context(),
            "k",
            "k",
            OpRename::default(),
        )
        .await?;
        assert_eq!(op.read("k").await?.to_bytes().as_ref(), b"value");
        Ok(())
    }

    #[tokio::test]
    async fn test_rename_with_if_not_exists_race() -> Result<()> {
        let dir = TempDir::new("rename-race");
        let op = Operator::new(SledBuilder::default().datadir(dir.path_str()))?;
        let runtime = tokio::runtime::Handle::current();
        let sources = ["a", "b", "c", "d"];
        let barrier = Barrier::new(sources.len());

        for round in 0..8 {
            let target = format!("target-{round}");
            for source in sources {
                op.write(source, source).await?;
            }

            // Sled runs synchronously, so polling the renames in one task would serialize them.
            let rename = |source: &str| {
                let request = op.rename_with(source, &target).if_not_exists(true);
                barrier.wait();
                runtime.block_on(request.into_future())
            };
            let results = std::thread::scope(|scope| {
                let handles = sources.map(|source| scope.spawn(move || rename(source)));
                handles.map(|handle| handle.join().unwrap())
            });

            assert_eq!(
                results.iter().filter(|r| r.is_ok()).count(),
                1,
                "{results:?}"
            );
            for (source, result) in sources.into_iter().zip(results) {
                match result {
                    Ok(()) => {
                        assert!(!op.exists(source).await?);
                        assert_eq!(
                            op.read(&target).await?.to_bytes().as_ref(),
                            source.as_bytes()
                        );
                    }
                    Err(err) => {
                        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
                        assert_eq!(
                            op.read(source).await?.to_bytes().as_ref(),
                            source.as_bytes()
                        );
                    }
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_rename_overwrite_after_reopen() -> Result<()> {
        let dir = TempDir::new("rename-overwrite");
        let builder = || SledBuilder::default().datadir(dir.path_str()).root("/sub/");
        {
            let op = Operator::new(builder())?;
            op.write("from", "new").await?;
            op.write("to", "old").await?;
            op.create_dir("from/").await?;
            op.create_dir("to/").await?;
            op.rename("from", "to").await?;
        }

        let op = Operator::new(builder())?;
        assert!(!op.exists("from").await?);
        assert_eq!(op.read("to").await?.to_bytes().as_ref(), b"new");
        assert!(op.stat("from/").await?.is_dir());
        assert!(op.stat("to/").await?.is_dir());
        Ok(())
    }

    #[tokio::test]
    async fn test_rename_isolated_to_selected_tree() -> Result<()> {
        let dir = TempDir::new("rename-tree");
        let open = |tree| Operator::new(SledBuilder::default().datadir(dir.path_str()).tree(tree));
        {
            let op = open("b")?;
            op.write("from", "b-source").await?;
            op.write("to", "b-destination").await?;
        }
        {
            let op = open("a")?;
            op.write("from", "a-source").await?;
            op.rename_with("from", "to").if_not_exists(true).await?;
            assert!(!op.exists("from").await?);
            assert_eq!(op.read("to").await?.to_bytes().as_ref(), b"a-source");
        }

        let op = open("b")?;
        assert_eq!(op.read("from").await?.to_bytes().as_ref(), b"b-source");
        assert_eq!(op.read("to").await?.to_bytes().as_ref(), b"b-destination");
        Ok(())
    }

    #[tokio::test]
    async fn test_empty_tree_keeps_its_own_keys() -> Result<()> {
        let dir = TempDir::new("empty-tree");
        {
            let db = sled::open(dir.path_str()).expect("open sled database");
            db.insert("k", b"default".as_slice())
                .expect("seed default tree");
            db.open_tree("")
                .expect("open empty tree")
                .insert("k", b"empty".as_slice())
                .expect("seed empty tree");
            db.flush().expect("flush seeded trees");
        }
        {
            let op = Operator::new(SledBuilder::default().datadir(dir.path_str()).tree(""))?;
            assert_eq!(op.read("k").await?.to_bytes().as_ref(), b"empty");
            op.write("k", "updated").await?;
        }
        {
            let op = Operator::from_config(SledConfig {
                datadir: Some(dir.path_str().to_string()),
                tree: Some(String::new()),
                ..SledConfig::default()
            })?;
            assert_eq!(op.read("k").await?.to_bytes().as_ref(), b"updated");
        }
        {
            let builder = SledConfig::from_iter([
                ("datadir".to_string(), dir.path_str().to_string()),
                ("tree".to_string(), String::new()),
            ])?
            .into_builder();
            let op = Operator::new(builder)?;
            assert_eq!(op.read("k").await?.to_bytes().as_ref(), b"default");
        }

        Ok(())
    }
}
