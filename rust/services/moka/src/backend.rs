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

use log::debug;

use super::MOKA_SCHEME;
use super::config::MokaConfig;
use super::core::*;
use super::deleter::MokaDeleter;
use super::lister::MokaLister;
use super::reader::*;
use super::writer::MokaWriter;
use opendal_core::raw::*;
use opendal_core::*;

/// Type alias of [`moka::future::Cache`](https://docs.rs/moka/latest/moka/future/struct.Cache.html)
pub type MokaCache<K, V> = moka::future::Cache<K, V>;
/// Type alias of [`moka::future::CacheBuilder`](https://docs.rs/moka/latest/moka/future/struct.CacheBuilder.html)
pub type MokaCacheBuilder<K, V> = moka::future::CacheBuilder<K, V, MokaCache<K, V>>;

/// Maximum TTL/TTI accepted by `moka::future::CacheBuilder::build` (1000 years).
const MAX_CACHE_DURATION: Duration = Duration::from_secs(1_000 * 365 * 24 * 3600);

/// [moka](https://github.com/moka-rs/moka) backend support.
#[doc = include_str!("docs.md")]
#[derive(Default)]
pub struct MokaBuilder {
    pub(super) config: MokaConfig,
    pub(super) builder: MokaCacheBuilder<String, MokaValue>,
}

impl Debug for MokaBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MokaBuilder")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl MokaBuilder {
    /// Create a [`MokaBuilder`] with the given [`moka::future::CacheBuilder`].
    ///
    /// Refer to [`moka::future::CacheBuilder`](https://docs.rs/moka/latest/moka/future/struct.CacheBuilder.html)
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # use log::debug;
    /// # use moka::notification::RemovalCause;
    /// # use opendal_service_moka::Moka;
    /// # use opendal_service_moka::MokaCacheBuilder;
    /// # use opendal_service_moka::MokaValue;
    /// # use opendal_core::Configurator;
    /// let moka = Moka::new(
    ///     MokaCacheBuilder::<String, MokaValue>::default()
    ///         .name("demo")
    ///         .max_capacity(1000)
    ///         .time_to_live(Duration::from_secs(300))
    ///         .weigher(|k, v| (k.len() + v.content.len()) as u32)
    ///         .eviction_listener(|k: Arc<String>, v: MokaValue, cause: RemovalCause| {
    ///             debug!(
    ///                 "moka cache eviction listener, key = {}, value = {:?}, cause = {:?}",
    ///                 k.as_str(), v.content.to_vec(), cause
    ///             );
    ///         })
    /// );
    /// ```
    pub fn new(builder: MokaCacheBuilder<String, MokaValue>) -> Self {
        Self {
            builder,
            ..Default::default()
        }
    }

    /// Sets the name of the cache.
    ///
    /// Refer to [`moka::future::CacheBuilder::name`](https://docs.rs/moka/latest/moka/future/struct.CacheBuilder.html#method.name)
    pub fn name(mut self, v: &str) -> Self {
        if !v.is_empty() {
            self.config.name = Some(v.to_owned());
        }
        self
    }

    /// Sets the max capacity of the cache.
    ///
    /// Refer to [`moka::future::CacheBuilder::max_capacity`](https://docs.rs/moka/latest/moka/future/struct.CacheBuilder.html#method.max_capacity)
    pub fn max_capacity(mut self, v: u64) -> Self {
        if v != 0 {
            self.config.max_capacity = Some(v);
        }
        self
    }

    /// Sets the time to live of the cache.
    ///
    /// Refer to [`moka::future::CacheBuilder::time_to_live`](https://docs.rs/moka/latest/moka/future/struct.CacheBuilder.html#method.time_to_live)
    pub fn time_to_live(mut self, v: Duration) -> Self {
        if !v.is_zero() {
            self.config.time_to_live = Some(v);
        }
        self
    }

    /// Sets the time to idle of the cache.
    ///
    /// Refer to [`moka::future::CacheBuilder::time_to_idle`](https://docs.rs/moka/latest/moka/sync/struct.CacheBuilder.html#method.time_to_idle)
    pub fn time_to_idle(mut self, v: Duration) -> Self {
        if !v.is_zero() {
            self.config.time_to_idle = Some(v);
        }
        self
    }

    /// Set the root path of this backend
    pub fn root(mut self, path: &str) -> Self {
        self.config.root = if path.is_empty() {
            None
        } else {
            Some(path.to_string())
        };
        self
    }
}

impl Builder for MokaBuilder {
    type Config = MokaConfig;

    fn build(self) -> Result<impl Service> {
        debug!("backend build started: {:?}", self);

        let root = normalize_root(
            self.config
                .root
                .clone()
                .unwrap_or_else(|| "/".to_string())
                .as_str(),
        );

        let mut builder = self.builder;

        if let Some(v) = self.config.name.as_deref() {
            builder = builder.name(v);
        }
        if let Some(v) = self.config.max_capacity {
            builder = builder.max_capacity(v);
        }
        if let Some(duration) = self.config.time_to_live {
            if duration > MAX_CACHE_DURATION {
                return Err(Error::new(
                    ErrorKind::ConfigInvalid,
                    "time_to_live must not exceed 1000 years",
                )
                .with_context("service", MOKA_SCHEME));
            }
            builder = builder.time_to_live(duration);
        }
        if let Some(duration) = self.config.time_to_idle {
            if duration > MAX_CACHE_DURATION {
                return Err(Error::new(
                    ErrorKind::ConfigInvalid,
                    "time_to_idle must not exceed 1000 years",
                )
                .with_context("service", MOKA_SCHEME));
            }
            builder = builder.time_to_idle(duration);
        }

        debug!("backend build finished: {:?}", self.config);

        let core = MokaCore {
            cache: builder.build(),
        };

        Ok(MokaBackend::new(core).with_normalized_root(root))
    }
}

#[derive(Debug, Clone)]
pub struct MokaBackend {
    pub(crate) core: Arc<MokaCore>,
    pub(crate) root: String,
    pub(crate) info: ServiceInfo,
    pub(crate) capability: Capability,
}

impl MokaBackend {
    fn new(core: MokaCore) -> Self {
        let info = ServiceInfo::new(MOKA_SCHEME, "/", core.cache.name().unwrap_or("moka"));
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

impl Service for MokaBackend {
    type Reader = oio::StreamReader<MokaReader>;
    type Writer = MokaWriter;
    type Lister = oio::HierarchyLister<MokaLister>;
    type Deleter = oio::OneShotDeleter<MokaDeleter>;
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
            Ok(RpStat::new(MetadataBuilder::dir().build()))
        } else {
            // Check the exact path first
            match self.core.get(&p).await? {
                Some(value) => {
                    // Use the stored metadata but override mode if necessary
                    let mut metadata = value.metadata.clone().into_builder();
                    // Directory markers are stored as empty files.
                    if p.ends_with('/') && value.metadata.mode() != EntryMode::DIR {
                        metadata.set_dir();
                    }
                    Ok(RpStat::new(metadata.build()))
                }
                None => {
                    // If path ends with '/', check if there are any children
                    if p.ends_with('/') {
                        let has_children = self
                            .core
                            .cache
                            .iter()
                            .any(|kv| kv.0.starts_with(&p) && kv.0.len() > p.len());

                        if has_children {
                            Ok(RpStat::new(MetadataBuilder::dir().build()))
                        } else {
                            Err(Error::new(ErrorKind::NotFound, "key not found in moka"))
                        }
                    } else {
                        Err(Error::new(ErrorKind::NotFound, "key not found in moka"))
                    }
                }
            }
        }
    }
    fn read(&self, _ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        Ok(oio::StreamReader::new(MokaReader::new(
            self.clone(),
            path,
            args,
        )))
    }

    fn write(&self, _ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        let p = build_absolute_path(&self.root, path);
        Ok(MokaWriter::new(self.core.clone(), p, args))
    }

    fn delete(&self, _ctx: &OperationContext) -> Result<Self::Deleter> {
        Ok(oio::OneShotDeleter::new(MokaDeleter::new(
            self.core.clone(),
            self.root.clone(),
        )))
    }

    fn list(&self, _ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        // For moka, we don't distinguish between files and directories
        // Just return the lister to iterate through all matching keys
        let p = build_absolute_path(&self.root, path);
        let lister = MokaLister::new(self.core.clone(), self.root.clone(), p);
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
    use opendal_core::raw::oio::{List as _, Write as _};
    use tokio::sync::Barrier;
    use tokio::task::JoinSet;

    #[tokio::test]
    async fn test_write_with_if_not_exists() -> Result<()> {
        let op = Operator::new(MokaBuilder::default().root("/sub/"))?;
        op.create_dir("key/").await?;
        op.write_with("key", "first").if_not_exists(true).await?;

        let err = op
            .write_with("key", "second")
            .if_not_exists(true)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
        assert!(!err.is_temporary());
        assert_eq!(op.read("key").await?.to_vec(), b"first");
        assert!(op.stat("key/").await?.is_dir());

        op.delete("key").await?;
        op.write_with("key", "second").if_not_exists(true).await?;
        assert_eq!(op.read("key").await?.to_vec(), b"second");
        Ok(())
    }

    #[tokio::test]
    async fn test_empty_write_with_if_not_exists() -> Result<()> {
        let op = Operator::new(MokaBuilder::default())?;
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
    async fn test_writer_checks_if_not_exists_at_close_and_retry_keeps_content() -> Result<()> {
        let op = Operator::new(MokaBuilder::default())?;
        let mut writer = op.writer_with("file").if_not_exists(true).await?;
        writer.write("part one, ").await?;
        writer.write("part two").await?;
        op.write_with("file", "other").if_not_exists(true).await?;

        let err = writer.close().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
        assert_eq!(op.read("file").await?.to_vec(), b"other");

        op.delete("file").await?;
        let written = writer.close().await?;
        assert_eq!(written.content_length(), 18);
        assert_eq!(op.read("file").await?.to_vec(), b"part one, part two");
        Ok(())
    }

    #[tokio::test]
    async fn test_write_with_if_not_exists_after_expiration() -> Result<()> {
        let config = MokaConfig::from_iter([("time_to_live".to_string(), "0s".to_string())])?;
        let op = Operator::from_config(config)?;
        op.write_with("file", "first").if_not_exists(true).await?;
        op.write_with("file", "second").if_not_exists(true).await?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_concurrent_write_with_if_not_exists() -> Result<()> {
        const WRITERS: usize = 16;
        let op = Operator::new(MokaBuilder::default())?;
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

    #[test]
    fn zero_setters_keep_subsecond_durations() {
        let time_to_live = Duration::new(1, 500_000_001);
        let time_to_idle = Duration::from_millis(750);
        let builder = MokaBuilder::default()
            .time_to_live(time_to_live)
            .time_to_idle(time_to_idle)
            .time_to_live(Duration::ZERO)
            .time_to_idle(Duration::ZERO);

        assert_eq!(builder.config.time_to_live, Some(time_to_live));
        assert_eq!(builder.config.time_to_idle, Some(time_to_idle));
    }

    #[tokio::test]
    async fn explicit_zero_config_expires_entries_immediately() -> Result<()> {
        for key in ["time_to_live", "time_to_idle"] {
            let config = MokaConfig::from_iter([(key.to_string(), "0s".to_string())])?;
            let op = Operator::from_config(config)?;
            op.write("file", "data").await?;
            let error = op
                .stat("file")
                .await
                .expect_err("entry must expire immediately");
            assert_eq!(error.kind(), ErrorKind::NotFound, "{key}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn custom_builder_keeps_its_expiration_policy() -> Result<()> {
        let custom = MokaCacheBuilder::default().time_to_live(Duration::ZERO);
        let op = Operator::new(MokaBuilder::new(custom).time_to_live(Duration::ZERO))?;
        op.write("file", "data").await?;
        let error = op
            .stat("file")
            .await
            .expect_err("entry must expire immediately");
        assert_eq!(error.kind(), ErrorKind::NotFound);
        Ok(())
    }

    /// Write a file through the raw service so tests exercise `Service::list`
    /// directly instead of `Operator` (which composes `CompleteLayer` and
    /// fallbacks that would mask prefix filtering regressions).
    async fn write_file<S>(service: &S, ctx: &OperationContext, path: &str) -> Result<()>
    where
        S: Service,
        S::Writer: oio::Write,
    {
        let mut writer = service.write(ctx, path, OpWrite::default())?;
        writer.write(Buffer::from("x")).await?;
        writer.close().await?;
        Ok(())
    }

    async fn list_paths<S>(
        service: &S,
        ctx: &OperationContext,
        path: &str,
        recursive: bool,
    ) -> Result<Vec<String>>
    where
        S: Service,
        S::Lister: oio::List,
    {
        let mut options = options::ListOptions::default();
        options.recursive = recursive;
        let args: OpList = options.into();
        let mut lister = service.list(ctx, path, args)?;

        let mut paths = Vec::new();
        while let Some(entry) = lister.next().await? {
            paths.push(entry.path().to_string());
        }
        paths.sort_unstable();
        Ok(paths)
    }

    #[tokio::test]
    async fn recursive_list_only_returns_entries_under_prefix() -> Result<()> {
        let service = MokaBuilder::default().build()?;
        let ctx = OperationContext::default();
        for path in ["a/1", "a/nested/2", "ab/1", "b/1"] {
            write_file(&service, &ctx, path).await?;
        }

        assert_eq!(
            list_paths(&service, &ctx, "a/", true).await?,
            ["a/1", "a/nested/2"]
        );
        Ok(())
    }

    #[tokio::test]
    async fn recursive_list_only_returns_entries_under_prefix_with_root() -> Result<()> {
        let service = MokaBuilder::default().root("/sub").build()?;
        let ctx = OperationContext::default();
        for path in ["a/1", "a/nested/2", "ab/1", "b/1"] {
            write_file(&service, &ctx, path).await?;
        }

        assert_eq!(
            list_paths(&service, &ctx, "a/", true).await?,
            ["a/1", "a/nested/2"]
        );
        assert_eq!(
            list_paths(&service, &ctx, "/", true).await?,
            ["a/1", "a/nested/2", "ab/1", "b/1"]
        );
        Ok(())
    }

    #[tokio::test]
    async fn non_recursive_list_and_root_list_still_work() -> Result<()> {
        let core = MokaCore {
            cache: moka::future::Cache::builder().max_capacity(10_000).build(),
        };
        let service = MokaBackend::new(core);
        let ctx = OperationContext::default();
        for path in ["a/1", "a/nested/2", "ab/1", "b/1"] {
            write_file(&service, &ctx, path).await?;
        }
        // A stored root marker key "" must be reported as the "/" entry.
        service
            .core
            .cache
            .insert(
                String::new(),
                MokaValue {
                    metadata: MetadataBuilder::dir().build(),
                    content: Buffer::new(),
                },
            )
            .await;

        assert_eq!(
            list_paths(&service, &ctx, "a/", false).await?,
            ["a/1", "a/nested/"]
        );
        assert_eq!(
            list_paths(&service, &ctx, "/", false).await?,
            ["/", "a/", "ab/", "b/"]
        );
        assert_eq!(
            list_paths(&service, &ctx, "/", true).await?,
            ["/", "a/1", "a/nested/2", "ab/1", "b/1"]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_create_dir_root_and_list() -> Result<()> {
        for root in ["/", "/sub/"] {
            let builder = if root == "/" {
                MokaBuilder::default()
            } else {
                MokaBuilder::default().root(root)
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
                MokaBuilder::default()
            } else {
                MokaBuilder::default().root(root)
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

    #[test]
    fn test_expiration_duration_upper_bound() -> Result<()> {
        // Exact 1000-year boundary succeeds without panicking.
        let _ = MokaBuilder::default()
            .time_to_live(MAX_CACHE_DURATION)
            .time_to_idle(MAX_CACHE_DURATION)
            .build()?;

        let over_limit = MAX_CACHE_DURATION + Duration::from_nanos(1);
        for duration in [over_limit, Duration::MAX] {
            let err = MokaBuilder::default()
                .time_to_live(duration)
                .build()
                .expect_err("time_to_live > 1000 years must fail");
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

            let err = MokaBuilder::default()
                .time_to_idle(duration)
                .build()
                .expect_err("time_to_idle > 1000 years must fail");
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        }

        let over_secs = format!("{}s", MAX_CACHE_DURATION.as_secs() + 1);
        for key in ["time_to_live", "time_to_idle"] {
            let config = MokaConfig::from_iter([(key.to_string(), over_secs.clone())])?;
            let err = config
                .clone()
                .into_builder()
                .build()
                .expect_err("config duration > 1000 years must fail");
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
            assert!(err.to_string().contains(key));

            let _ = config
                .into_builder()
                .time_to_live(MAX_CACHE_DURATION)
                .time_to_idle(MAX_CACHE_DURATION)
                .build()?;
        }

        Ok(())
    }
}
