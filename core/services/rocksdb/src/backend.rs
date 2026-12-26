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

use opendal_core::raw::*;
use opendal_core::*;
use rocksdb::DB;
use rocksdb::Options;

use super::ROCKSDB_SCHEME;
use super::config::RocksdbConfig;
use super::core::*;
use super::deleter::RocksdbDeleter;
use super::lister::RocksdbLister;
use super::reader::*;
use super::writer::RocksdbWriter;

/// RocksDB service support.
#[doc = include_str!("docs.md")]
#[derive(Debug, Default)]
pub struct RocksdbBuilder {
    pub(super) config: RocksdbConfig,
}

impl RocksdbBuilder {
    /// Set the path to the rocksdb data directory. Creates if not exists.
    pub fn datadir(mut self, path: &str) -> Self {
        self.config.datadir = Some(path.into());
        self
    }

    /// Store large values in separate blob files instead of inline in SSTables.
    ///
    /// default: false
    pub fn enable_blob_files(mut self, enable: bool) -> Self {
        self.config.enable_blob_files = Some(enable);
        self
    }

    /// Set the minimum value size that goes to blob files when they are enabled.
    ///
    /// default: 4096
    pub fn min_blob_size(mut self, size: u64) -> Self {
        self.config.min_blob_size = Some(size);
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

impl Builder for RocksdbBuilder {
    type Config = RocksdbConfig;

    fn build(self) -> Result<impl Service> {
        let path = self.config.datadir.ok_or_else(|| {
            Error::new(ErrorKind::ConfigInvalid, "datadir is required but not set")
                .with_context("service", ROCKSDB_SCHEME)
        })?;
        let mut opts = Options::default();
        opts.create_if_missing(true);
        if self.config.enable_blob_files.unwrap_or(false) {
            opts.set_enable_blob_files(true);
            opts.set_min_blob_size(self.config.min_blob_size.unwrap_or(4096));
            opts.set_blob_file_size(256 * 1024 * 1024);
            opts.set_enable_blob_gc(true);
        }
        let db = DB::open(&opts, &path).map_err(|e| {
            Error::new(ErrorKind::ConfigInvalid, "open default transaction db")
                .with_context("service", ROCKSDB_SCHEME)
                .with_context("datadir", path)
                .set_source(e)
        })?;

        let root = normalize_root(&self.config.root.unwrap_or_default());

        Ok(RocksdbBackend::new(RocksdbCore { db: Arc::new(db) }).with_normalized_root(root))
    }
}

/// Backend for rocksdb service.
#[derive(Clone, Debug)]
pub struct RocksdbBackend {
    pub(crate) core: Arc<RocksdbCore>,
    pub(crate) root: String,
    pub(crate) info: ServiceInfo,
    pub(crate) capability: Capability,
}

impl RocksdbBackend {
    pub fn new(core: RocksdbCore) -> Self {
        let info = ServiceInfo::new(ROCKSDB_SCHEME, "/", core.db.path().to_string_lossy());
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

impl Service for RocksdbBackend {
    type Reader = oio::StreamReader<RocksdbReader>;
    type Writer = RocksdbWriter;
    type Lister = oio::HierarchyLister<RocksdbLister>;
    type Deleter = oio::OneShotDeleter<RocksdbDeleter>;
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
                None => Err(Error::new(ErrorKind::NotFound, "kv not found in rocksdb")),
            }
        }
    }
    fn read(&self, _ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        Ok(oio::StreamReader::new(RocksdbReader::new(
            self.clone(),
            path,
            args,
        )))
    }

    fn write(&self, _ctx: &OperationContext, path: &str, _: OpWrite) -> Result<Self::Writer> {
        let p = build_absolute_path(&self.root, path);
        let writer = RocksdbWriter::new(self.core.clone(), p);
        Ok(writer)
    }

    fn delete(&self, _ctx: &OperationContext) -> Result<Self::Deleter> {
        let deleter = RocksdbDeleter::new(self.core.clone(), self.root.clone());
        Ok(oio::OneShotDeleter::new(deleter))
    }

    fn list(&self, _ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        let p = build_absolute_path(&self.root, path);
        let lister = RocksdbLister::new(self.core.clone(), self.root.clone(), p)?;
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
                "opendal-rocksdb-{prefix}-{}-{id}",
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
            let builder = RocksdbBuilder::default().datadir(dir.path_str());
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
            let builder = RocksdbBuilder::default().datadir(dir.path_str());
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
            let builder = RocksdbBuilder::default().datadir(dir.path_str());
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
}
