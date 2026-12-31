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

use dashmap::DashMap;
use log::debug;
use opendal_core::raw::*;
use opendal_core::*;

use super::DASHMAP_SCHEME;
use super::config::DashmapConfig;
use super::core::DashmapCore;
use super::deleter::DashmapDeleter;
use super::lister::DashmapLister;
use super::reader::*;
use super::writer::DashmapWriter;

/// [dashmap](https://github.com/xacrimon/dashmap) backend support.
#[doc = include_str!("docs.md")]
#[derive(Debug, Default)]
pub struct DashmapBuilder {
    pub(super) config: DashmapConfig,
}

impl DashmapBuilder {
    /// Set the root for dashmap.
    pub fn root(mut self, path: &str) -> Self {
        self.config.root = if path.is_empty() {
            None
        } else {
            Some(path.to_string())
        };

        self
    }
}

impl Builder for DashmapBuilder {
    type Config = DashmapConfig;

    fn build(self) -> Result<impl Service> {
        debug!("backend build started: {:?}", self);

        let root = normalize_root(
            self.config
                .root
                .clone()
                .unwrap_or_else(|| "/".to_string())
                .as_str(),
        );

        debug!("backend build finished: {:?}", self.config);

        let core = DashmapCore {
            cache: DashMap::new(),
        };

        Ok(DashmapBackend::new(core, root))
    }
}

#[derive(Debug, Clone)]
pub struct DashmapBackend {
    pub(crate) core: Arc<DashmapCore>,
    pub(crate) root: String,
    pub(crate) info: ServiceInfo,
    pub(crate) capability: Capability,
}

impl DashmapBackend {
    fn new(core: DashmapCore, root: String) -> Self {
        let info = ServiceInfo::new(DASHMAP_SCHEME, &root, "dashmap");
        let capability = Capability::new()
            .with_read(true)
            .with_write(true)
            .with_create_dir(true)
            .with_write_can_empty(true)
            .with_write_with_if_not_exists(true)
            .with_delete(true)
            .with_stat(true)
            .with_list(true)
            .with_list_with_recursive(true);

        Self {
            core: Arc::new(core),
            root,
            info,
            capability,
        }
    }
}

impl Service for DashmapBackend {
    type Reader = oio::StreamReader<DashmapReader>;
    type Writer = DashmapWriter;
    type Lister = oio::HierarchyLister<DashmapLister>;
    type Deleter = oio::OneShotDeleter<DashmapDeleter>;
    type Copier = ();
    type Composer = ();

    fn info(&self) -> ServiceInfo {
        self.info.clone()
    }

    fn capability(&self) -> Capability {
        self.capability
    }

    fn hints(&self) -> Hints {
        Hints::new()
            .with_file_and_dir_coexist(true)
            .with_dir_stat(true)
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
            return Ok(RpStat::new(MetadataBuilder::dir().build()));
        }

        match self.core.get(&p)? {
            Some(value) => {
                let metadata = value.metadata;
                Ok(RpStat::new(metadata))
            }
            None => {
                if p.ends_with('/') {
                    let has_children = self.core.cache.iter().any(|kv| kv.key().starts_with(&p));
                    if has_children {
                        return Ok(RpStat::new(MetadataBuilder::dir().build()));
                    }
                }
                Err(Error::new(ErrorKind::NotFound, "key not found in dashmap"))
            }
        }
    }
    fn read(&self, _ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        Ok(oio::StreamReader::new(DashmapReader::new(
            self.clone(),
            path,
            args,
        )))
    }

    fn write(&self, _ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        let p = build_absolute_path(&self.root, path);
        Ok(DashmapWriter::new(self.core.clone(), p, args))
    }

    fn delete(&self, _ctx: &OperationContext) -> Result<Self::Deleter> {
        Ok(oio::OneShotDeleter::new(DashmapDeleter::new(
            self.core.clone(),
            self.root.clone(),
        )))
    }

    fn list(&self, _ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        let lister = DashmapLister::new(self.core.clone(), self.root.clone(), path.to_string());
        let lister = oio::HierarchyLister::new(lister, path, args.recursive());
        Ok(lister)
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
    use super::*;
    use opendal_core::raw::oio::Write as _;
    use tokio::sync::Barrier;
    use tokio::task::JoinSet;

    #[tokio::test]
    async fn test_write_with_if_not_exists() -> Result<()> {
        let op = Operator::new(DashmapBuilder::default().root("/sub/"))?;
        op.create_dir("key/").await?;
        op.write_with("key", "first").if_not_exists(true).await?;

        let err = op
            .write_with("key", "second")
            .if_not_exists(true)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
        assert_eq!(op.read("key").await?.to_vec(), b"first");
        assert!(op.stat("key/").await?.is_dir());
        Ok(())
    }

    #[tokio::test]
    async fn test_empty_write_with_if_not_exists() -> Result<()> {
        let op = Operator::new(DashmapBuilder::default())?;
        op.write_with("file", "").if_not_exists(true).await?;

        let err = op
            .write_with("file", "replacement")
            .if_not_exists(true)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
        let meta = op.stat("file").await?;
        assert!(meta.is_file());
        assert_eq!(meta.content_length(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn test_writer_checks_if_not_exists_at_close() -> Result<()> {
        let op = Operator::new(DashmapBuilder::default())?;
        let mut writer = op.writer_with("file").if_not_exists(true).await?;
        writer.write("part one").await?;
        writer.write("part two").await?;
        op.write_with("file", "other").if_not_exists(true).await?;

        let err = writer.close().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
        assert_eq!(op.read("file").await?.to_vec(), b"other");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_concurrent_write_with_if_not_exists() -> Result<()> {
        const WRITERS: usize = 16;
        let op = Operator::new(DashmapBuilder::default())?;
        let barrier = Arc::new(Barrier::new(WRITERS));
        let mut tasks = JoinSet::new();
        for id in 0..WRITERS {
            let op = op.clone();
            let barrier = barrier.clone();
            tasks.spawn(async move {
                let value = format!("writer-{id}");
                let write = op.write_with("file", value.clone()).if_not_exists(true);
                barrier.wait().await;
                (value, write.await)
            });
        }

        let mut winners = Vec::new();
        while let Some(task) = tasks.join_next().await {
            let (value, result) = task.unwrap();
            match result {
                Ok(_) => winners.push(value),
                Err(err) => assert_eq!(err.kind(), ErrorKind::ConditionNotMatch),
            }
        }
        assert_eq!(winners.len(), 1);
        assert_eq!(op.read("file").await?.to_vec(), winners[0].as_bytes());
        Ok(())
    }

    #[tokio::test]
    async fn test_create_dir_root_and_list() -> Result<()> {
        for root in ["/", "/sub/"] {
            let builder = if root == "/" {
                DashmapBuilder::default()
            } else {
                DashmapBuilder::default().root(root)
            };
            let op = Operator::new(builder)?;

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
    async fn test_root_stat_and_writer_metadata() -> Result<()> {
        let ctx = OperationContext::default();
        for root in ["/", "/sub/"] {
            let builder = if root == "/" {
                DashmapBuilder::default()
            } else {
                DashmapBuilder::default().root(root)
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
            let meta = writer.close().await?;
            assert_eq!(meta.mode(), EntryMode::DIR, "root {root}");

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
    async fn test_recursive_list_without_simulation() -> Result<()> {
        let service = DashmapBuilder::default().build()?;
        let op = Operator::from_parts(OperationContext::default(), Arc::new(service));
        assert!(op.info().capability().list_with_recursive());

        op.write("dir/a.txt", "a").await?;
        op.write("dir/sub/b.txt", "b").await?;

        let mut recursive: Vec<_> = op
            .list_with("dir/")
            .recursive(true)
            .await?
            .into_iter()
            .map(|e| e.path().to_owned())
            .collect();
        recursive.sort();
        assert_eq!(recursive, ["dir/a.txt", "dir/sub/b.txt"]);

        let mut flat: Vec<_> = op
            .list("dir/")
            .await?
            .into_iter()
            .map(|e| e.path().to_owned())
            .collect();
        flat.sort();
        assert_eq!(flat, ["dir/a.txt", "dir/sub/"]);

        Ok(())
    }
}
