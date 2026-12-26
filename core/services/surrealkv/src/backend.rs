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

use std::path::PathBuf;
use std::sync::Arc;

use opendal_core::raw::*;
use opendal_core::*;
use surrealkv::TreeBuilder;

use super::SURREALKV_SCHEME;
use super::config::SurrealkvConfig;
use super::core::*;
use super::deleter::SurrealkvDeleter;
use super::lister::SurrealkvLister;
use super::reader::*;
use super::writer::SurrealkvWriter;

/// SurrealKV service support.
#[doc = include_str!("docs.md")]
#[derive(Debug, Default)]
pub struct SurrealkvBuilder {
    pub(super) config: SurrealkvConfig,
}

impl SurrealkvBuilder {
    /// Set the path to the surrealkv data directory. Creates if not exists.
    pub fn datadir(mut self, path: &str) -> Self {
        self.config.datadir = Some(path.into());
        self
    }

    /// Store values in a separate value log (WiscKey-style) instead of inline in SSTables.
    ///
    /// default: false
    pub fn enable_vlog(mut self, enable: bool) -> Self {
        self.config.enable_vlog = Some(enable);
        self
    }

    /// Set the working directory, all operations will be performed under it.
    ///
    /// default: "/"
    pub fn root(mut self, root: &str) -> Self {
        self.config.root = if root.is_empty() {
            None
        } else {
            Some(root.to_string())
        };

        self
    }
}

impl Builder for SurrealkvBuilder {
    type Config = SurrealkvConfig;

    fn build(self) -> Result<impl Service> {
        let path = self.config.datadir.ok_or_else(|| {
            Error::new(ErrorKind::ConfigInvalid, "datadir is required but not set")
                .with_context("service", SURREALKV_SCHEME)
        })?;
        let mut tree_builder = TreeBuilder::new().with_path(PathBuf::from(&path));
        if let Some(enable) = self.config.enable_vlog {
            tree_builder = tree_builder.with_enable_vlog(enable);
        }
        let handle = SurrealkvHandle::open(tree_builder).map_err(|e| {
            Error::new(ErrorKind::ConfigInvalid, "open surrealkv tree")
                .with_context("service", SURREALKV_SCHEME)
                .with_context("datadir", &path)
                .set_source(e)
        })?;

        let root = normalize_root(&self.config.root.unwrap_or_default());

        Ok(
            SurrealkvBackend::new(SurrealkvCore::new(handle, PathBuf::from(path)))
                .with_normalized_root(root),
        )
    }
}

/// Backend for surrealkv service.
#[derive(Clone, Debug)]
pub struct SurrealkvBackend {
    pub(crate) core: Arc<SurrealkvCore>,
    pub(crate) root: String,
    pub(crate) info: ServiceInfo,
    pub(crate) capability: Capability,
}

impl SurrealkvBackend {
    pub fn new(core: SurrealkvCore) -> Self {
        let info = ServiceInfo::new(SURREALKV_SCHEME, "/", core.datadir.to_string_lossy());
        let capability = Capability::new()
            .with_read(true)
            .with_stat(true)
            .with_write(true)
            .with_create_dir(true)
            .with_write_can_empty(true)
            .with_delete(true)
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

impl Service for SurrealkvBackend {
    type Reader = oio::StreamReader<SurrealkvReader>;
    type Writer = SurrealkvWriter;
    type Lister = oio::HierarchyLister<SurrealkvLister>;
    type Deleter = oio::OneShotDeleter<SurrealkvDeleter>;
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
                None => Err(Error::new(ErrorKind::NotFound, "kv not found in surrealkv")),
            }
        }
    }
    fn read(&self, _ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        Ok(oio::StreamReader::new(SurrealkvReader::new(
            self.clone(),
            path,
            args,
        )))
    }

    fn write(&self, _ctx: &OperationContext, path: &str, _: OpWrite) -> Result<Self::Writer> {
        let p = build_absolute_path(&self.root, path);
        let writer = SurrealkvWriter::new(self.core.clone(), p);
        Ok(writer)
    }

    fn delete(&self, _ctx: &OperationContext) -> Result<Self::Deleter> {
        let deleter = SurrealkvDeleter::new(self.core.clone(), self.root.clone());
        Ok(oio::OneShotDeleter::new(deleter))
    }

    fn list(&self, _ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        let p = build_absolute_path(&self.root, path);
        let lister = SurrealkvLister::new(self.core.clone(), self.root.clone(), p)?;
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
        _from: &str,
        _to: &str,
        _args: OpRename,
    ) -> Result<RpRename> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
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
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use opendal_core::raw::oio::Write as _;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(prefix: &str) -> Self {
            static COUNTER: AtomicUsize = AtomicUsize::new(0);
            let id = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "opendal-surrealkv-{prefix}-{}-{id}",
                std::process::id()
            ));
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
            let builder = SurrealkvBuilder::default().datadir(dir.path_str());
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
            let builder = SurrealkvBuilder::default().datadir(dir.path_str());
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
            let builder = SurrealkvBuilder::default().datadir(dir.path_str());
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_concurrent_writes_to_same_key() -> Result<()> {
        let dir = TempDir::new("concurrent-writes");
        let op = Operator::new(SurrealkvBuilder::default().datadir(dir.path_str()))?;

        let mut tasks = Vec::new();
        for writer in 0..32u8 {
            let op = op.clone();
            tasks.push(tokio::spawn(async move {
                for round in 0..20u8 {
                    op.write("hot", vec![writer, round]).await?;
                }
                op.delete("cold").await
            }));
        }
        for task in tasks {
            task.await.expect("writer task should not panic")?;
        }

        let last = op.read("hot").await?.to_vec();
        assert_eq!(last.len(), 2);
        assert_eq!(last[1], 19, "the last write of some writer wins");
        Ok(())
    }
}
