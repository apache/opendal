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

use crate::raw::*;
use crate::types::IntoOperatorUri;
use crate::*;

impl Operator {
    /// Create a new operator with input builder.
    ///
    /// OpenDAL calls [`Builder::build`] internally and returns a ready-to-use
    /// [`Operator`] with [`Fallbacks::default`] enabled. Use
    /// [`Operator::with_fallbacks`] to disable specific client-side fallbacks
    /// or pass [`Fallbacks::none`] to disable all of them.
    ///
    /// # Examples
    ///
    /// ```
    /// use opendal_core::services::Memory;
    /// use opendal_core::{Operator, Result};
    ///
    /// # fn example() -> Result<()> {
    /// let op = Operator::new(Memory::default())?;
    /// # let _ = op;
    /// # Ok(())
    /// # }
    /// ```
    pub fn new<B: Builder>(ab: B) -> Result<Operator> {
        let service = Arc::new(ab.build()?) as Servicer;
        Ok(Operator::assemble(
            service,
            OperationContext::default(),
            Fallbacks::default(),
            Vec::new(),
        ))
    }

    /// Create a new operator from given config.
    ///
    /// The config is converted into its corresponding builder and then follows
    /// the same construction path as [`Operator::new`].
    ///
    /// # Examples
    ///
    /// ```
    /// use opendal_core::services::MemoryConfig;
    /// use opendal_core::{Operator, Result};
    ///
    /// # fn example() -> Result<()> {
    /// let op = Operator::from_config(MemoryConfig::default())?;
    /// # let _ = op;
    /// # Ok(())
    /// # }
    /// ```
    pub fn from_config<C: Configurator>(cfg: C) -> Result<Operator> {
        let builder = cfg.into_builder();
        Operator::new(builder)
    }

    /// Create a new operator from given iterator.
    ///
    /// The service builder type is selected statically by `B`, while config
    /// values are parsed from the provided key-value iterator. To configure
    /// context, fallbacks, and layers alongside service options, use
    /// [`Operator::via_iter`].
    ///
    /// # Examples
    ///
    /// ```
    /// use std::collections::HashMap;
    ///
    /// use opendal_core::services::Memory;
    /// use opendal_core::{Operator, Result};
    ///
    /// # fn example() -> Result<()> {
    /// let cfg: HashMap<String, String> = HashMap::new();
    /// let op = Operator::from_iter::<Memory>(cfg)?;
    /// # let _ = op;
    /// # Ok(())
    /// # }
    /// ```
    #[allow(clippy::should_implement_trait)]
    pub fn from_iter<B: Builder>(
        iter: impl IntoIterator<Item = (String, String)>,
    ) -> Result<Operator> {
        let builder = B::Config::from_iter(iter)?.into_builder();
        Operator::new(builder)
    }

    /// Create an operator from a URI and optional extra key-value options.
    ///
    /// The URI scheme selects a service in the global [`OperatorRegistry`]. The
    /// registry passes service options and URI components to the service,
    /// applies `context.<name>.<field>` options to the base context in name
    /// order, configures client-side [`Fallbacks`] via `fallbacks` and
    /// `fallbacks.<name>`, and adds the comma-separated `layers` from inner to
    /// outer. Use `layer.<name>.<field>` to configure a listed layer.
    ///
    /// Pass `(uri, extra_options)` to override query options. OpenDAL decodes
    /// query keys and values and lowercases ASCII letters in all option keys.
    /// The last query occurrence of each normalized key wins, then the last
    /// matching extra option overrides it, even with an empty value. Services
    /// decide how their options interact with URI components such as the host
    /// and path.
    ///
    /// Pass only trusted URIs and options. Query options without a matching
    /// override still apply and can select runtime resources and layers. To
    /// accept external object URLs, build the configuration from validated
    /// URL components and application-controlled options.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::ConfigInvalid`] for a URI parse failure, malformed
    /// scoped keys, or an invalid layer list. Returns [`ErrorKind::Unsupported`]
    /// if the scheme, a configured context, or a listed layer is unregistered.
    /// Errors from the selected factories propagate to the caller. See
    /// [`OperatorRegistry::load`] for the assembly and validation rules.
    ///
    /// # Examples
    ///
    /// ```
    /// use opendal_core::Operator;
    ///
    /// let op = Operator::from_uri(("memory:///?root=query", [("ROOT", "extra")]))?;
    /// assert_eq!(op.info().root(), "/extra/");
    /// # Ok::<(), opendal_core::Error>(())
    /// ```
    pub fn from_uri(uri: impl IntoOperatorUri) -> Result<Operator> {
        OperatorRegistry::get().load(uri)
    }

    /// Create an operator from a service scheme and an iterator of string options.
    ///
    /// Like [`Operator::from_uri`], this method uses the global
    /// [`OperatorRegistry`]. The iterator can supply service options,
    /// `context.<name>.<field>` options for the base context, `fallbacks` and
    /// `fallbacks.<name>` options for client-side [`Fallbacks`], an
    /// inner-to-outer `layers` list, and `layer.<name>.<field>` options for
    /// listed layers. OpenDAL uses the strings as supplied, with ASCII letters
    /// in keys lowercased. For each normalized key, the last iterator entry
    /// wins.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::ConfigInvalid`] for malformed scoped keys or an
    /// invalid layer list, and [`ErrorKind::Unsupported`] if the scheme, a
    /// configured context, or a listed layer is unregistered. The selected
    /// factories validate their own options and can return other errors. See
    /// [`OperatorRegistry::load`] for the assembly and validation rules.
    ///
    /// # Examples
    ///
    /// ```
    /// use opendal_core::{services, Operator};
    ///
    /// let options = [("root".to_string(), "data".to_string())];
    /// let op = Operator::via_iter(services::MEMORY_SCHEME, options)?;
    /// assert_eq!(op.info().root(), "/data/");
    /// # Ok::<(), opendal_core::Error>(())
    /// ```
    pub fn via_iter(
        scheme: impl AsRef<str>,
        iter: impl IntoIterator<Item = (String, String)>,
    ) -> Result<Operator> {
        Operator::from_uri((scheme.as_ref(), iter))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::layers::CapabilityOverrideLayer;
    use crate::services;

    #[test]
    fn via_iter_delegates_to_registry() {
        let options = [("root".to_string(), "data".to_string())];
        let op = Operator::via_iter(services::MEMORY_SCHEME, options)
            .expect("memory scheme should be registered");
        assert_eq!(op.info().scheme(), services::MEMORY_SCHEME);
        assert_eq!(op.info().root(), "/data/");

        let err = Operator::via_iter("unregistered-scheme", []).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported);
    }

    #[test]
    fn new_returns_finished_operator() {
        let op = Operator::new(services::Memory::default()).expect("memory builder should build");
        assert_eq!(op.info().scheme(), services::MEMORY_SCHEME);
    }

    #[tokio::test]
    async fn default_fallbacks_provide_directory_stat_and_listing() -> Result<()> {
        let op = Operator::new(DirectoryMarkerService)?;

        assert!(op.info().hints().dir_stat());
        assert!(op.info().capability().list_with_recursive());
        assert!(op.info().capability().list_with_glob());
        assert!(!op.info().capability().create_dir());
        for path in ["/", "a/b", "a/b/"] {
            assert_eq!(
                op.create_dir(path).await.unwrap_err().kind(),
                ErrorKind::Unsupported
            );
        }
        assert!(op.stat("implicit/").await?.is_dir());

        let strict = op.with_fallbacks(Fallbacks::none());
        assert!(!strict.info().hints().dir_stat());
        assert!(!strict.info().capability().list_with_recursive());
        assert!(!strict.info().capability().list_with_glob());
        assert_eq!(strict.stat("").await?.mode(), EntryMode::DIR);
        assert_eq!(strict.stat("/").await?.mode(), EntryMode::DIR);
        assert_eq!(
            strict
                .stat_with("/")
                .if_match(MARKER_ETAG)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(
            strict.stat("implicit/").await.unwrap_err().kind(),
            ErrorKind::NotFound
        );
        assert!(!strict.exists("implicit/").await?);
        assert_eq!(
            strict.stat("file/").await.unwrap_err().kind(),
            ErrorKind::NotFound
        );
        Ok(())
    }

    #[tokio::test]
    async fn create_dir_respects_disabled_capability() -> Result<()> {
        let op = Operator::new(services::Memory::default())?.layer(CapabilityOverrideLayer::new(
            |cap| cap.with_create_dir(false),
        ));
        for path in ["/", "a/b", "a/b/"] {
            assert_eq!(
                op.create_dir(path).await.unwrap_err().kind(),
                ErrorKind::Unsupported
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn directory_stat_fallback_uses_inner_properties() -> Result<()> {
        let base = Operator::new(DirectoryMarkerService)?;
        assert!(base.info().hints().dir_stat());
        assert!(base.stat("implicit/").await?.is_dir());
        assert_eq!(
            base.stat("missing/").await.unwrap_err().kind(),
            ErrorKind::NotFound
        );

        let disabled = base
            .clone()
            .with_fallbacks(Fallbacks::default().with_dir_stat(false));
        assert!(!disabled.info().hints().dir_stat());
        assert_eq!(
            disabled.stat("implicit/").await.unwrap_err().kind(),
            ErrorKind::NotFound
        );

        for (cap_override, root_supported) in [
            (
                CapabilityOverrideLayer::new(Capability::without_stat),
                false,
            ),
            (CapabilityOverrideLayer::new(Capability::without_list), true),
        ] {
            let srv = cap_override.apply_service(Arc::new(DirectoryMarkerService));
            let op = Operator::assemble(
                srv,
                OperationContext::default(),
                Fallbacks::default(),
                vec![],
            );
            assert!(!op.info().hints().dir_stat());
            assert_eq!(
                op.stat("implicit/").await.unwrap_err().kind(),
                ErrorKind::NotFound
            );
            if root_supported {
                assert_eq!(op.stat("/").await?.mode(), EntryMode::DIR);
            } else {
                // `DirectoryMarkerService::stat` returns `NotFound` for `/`, proving root
                // synthesis was skipped when `capability.stat()` is false.
                assert!(op.stat("/").await.is_err());
            }
        }

        let native_srv = CapabilityOverrideLayer::new(|capability| capability)
            .with_hints(|hints| hints.with_dir_stat(true))
            .apply_service(Arc::new(DirectoryMarkerService));
        let native = Operator::assemble(
            native_srv,
            OperationContext::default(),
            Fallbacks::default(),
            vec![],
        );
        assert!(native.info().hints().dir_stat());
        assert_eq!(native.stat("dir/").await?.etag(), Some(MARKER_ETAG));
        assert_eq!(
            native.stat("file/").await.unwrap_err().kind(),
            ErrorKind::NotFound
        );
        Ok(())
    }

    #[tokio::test]
    async fn conditional_stat_checks_exact_directory_marker() -> Result<()> {
        let op = Operator::new(DirectoryMarkerService)?;

        assert!(op.stat("/").await?.is_dir());
        let error = op.stat_with("/").if_match(MARKER_ETAG).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unsupported);

        assert!(op.stat("dir/").await?.is_dir());
        let marker = op.stat_with("dir/").if_match(MARKER_ETAG).await?;
        assert!(marker.is_dir());
        assert_eq!(marker.etag(), Some(MARKER_ETAG));

        let error = op
            .stat_with("dir/")
            .if_match("\"stale\"")
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ConditionNotMatch);

        assert!(op.stat("implicit/").await?.is_dir());
        let error = op
            .stat_with("implicit/")
            .if_match(MARKER_ETAG)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::NotFound);
        Ok(())
    }

    #[test]
    fn with_fallbacks_preserves_stack_ordering() -> Result<()> {
        use std::sync::atomic::{AtomicBool, Ordering};

        #[derive(Clone, Debug, Default)]
        struct ObserverLayer(Arc<AtomicBool>);

        impl Layer for ObserverLayer {
            fn apply_service(&self, inner: Servicer) -> Servicer {
                self.0
                    .store(inner.capability().list_with_recursive(), Ordering::Relaxed);
                inner
            }
        }

        let policy = Fallbacks::none().with_recursive_list(true);
        let before = ObserverLayer::default();
        let after = ObserverLayer::default();

        let _ = Operator::new(DirectoryMarkerService)?
            .with_fallbacks(policy)
            .layer(before.clone());
        let op = Operator::new(DirectoryMarkerService)?
            .layer(after.clone())
            .with_fallbacks(policy);

        assert!(before.0.load(Ordering::Relaxed));
        assert!(after.0.load(Ordering::Relaxed));

        let _ = op.with_fallbacks(Fallbacks::none());
        assert!(!after.0.load(Ordering::Relaxed));
        Ok(())
    }

    const MARKER_ETAG: &str = "\"marker\"";

    #[derive(Debug, Default)]
    struct DirectoryMarkerService;

    impl Builder for DirectoryMarkerService {
        type Config = ();

        fn build(self) -> Result<impl Service> {
            Ok(self)
        }
    }

    impl Service for DirectoryMarkerService {
        type Reader = ();
        type Writer = oio::OneShotWriter<DirectoryMarkerWriter>;
        type Lister = DirectoryMarkerLister;
        type Deleter = ();
        type Copier = ();
        type Composer = ();

        fn info(&self) -> ServiceInfo {
            ServiceInfo::with_scheme("directory-marker")
        }

        fn capability(&self) -> Capability {
            Capability::new()
                .with_stat(true)
                .with_stat_with_if_match(true)
                .with_list(true)
                .with_write(true)
                .with_write_can_empty(true)
        }

        fn hints(&self) -> Hints {
            Hints::new()
        }

        async fn create_dir(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpCreateDir,
        ) -> Result<RpCreateDir> {
            Service::create_dir(&(), ctx, path, args).await
        }

        async fn stat(&self, _: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
            if path == "file/" {
                return Ok(RpStat::new(MetadataBuilder::file(1).build()));
            }
            if path != "dir/" {
                return Err(Error::new(ErrorKind::NotFound, "marker is missing"));
            }
            if let Some(etag) = args.if_match()
                && etag != MARKER_ETAG
            {
                return Err(Error::new(
                    ErrorKind::ConditionNotMatch,
                    "marker ETag differs",
                ));
            }

            let mut metadata = MetadataBuilder::dir();
            metadata.etag(MARKER_ETAG);
            Ok(RpStat::new(metadata.build()))
        }

        fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
            Service::read(&(), ctx, path, args)
        }

        fn write(&self, _: &OperationContext, path: &str, _: OpWrite) -> Result<Self::Writer> {
            assert_eq!(path, "dir/");
            Ok(oio::OneShotWriter::new(DirectoryMarkerWriter))
        }

        fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
            Service::delete(&(), ctx)
        }

        fn list(&self, _: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
            assert_eq!(args.limit(), Some(1));
            assert!(!args.recursive());
            let entry = match path {
                "dir/" => Some(oio::Entry::new(path, MetadataBuilder::dir().build())),
                "implicit/" => Some(oio::Entry::new(
                    "implicit/child",
                    MetadataBuilder::file(1).build(),
                )),
                _ => None,
            };
            Ok(DirectoryMarkerLister(entry))
        }

        fn copy(
            &self,
            ctx: &OperationContext,
            from: &str,
            to: &str,
            args: OpCopy,
        ) -> Result<Self::Copier> {
            Service::copy(&(), ctx, from, to, args)
        }

        async fn rename(
            &self,
            ctx: &OperationContext,
            from: &str,
            to: &str,
            args: OpRename,
        ) -> Result<RpRename> {
            Service::rename(&(), ctx, from, to, args).await
        }

        async fn presign(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpPresign,
        ) -> Result<RpPresign> {
            Service::presign(&(), ctx, path, args).await
        }
    }

    struct DirectoryMarkerLister(Option<oio::Entry>);

    impl oio::List for DirectoryMarkerLister {
        async fn next(&mut self) -> Result<Option<oio::Entry>> {
            Ok(self.0.take())
        }
    }

    struct DirectoryMarkerWriter;

    impl oio::OneShotWrite for DirectoryMarkerWriter {
        async fn write_once(&self, buffer: Buffer) -> Result<Metadata> {
            assert!(buffer.is_empty());
            Ok(MetadataBuilder::file(0).build())
        }
    }
}
