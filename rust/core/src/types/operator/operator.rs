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

use std::future::Future;
use std::sync::Arc;

#[cfg(feature = "futures")]
use futures_core::Stream;

use crate::layers::{CompleteLayer, ErrorContextLayer};
use crate::operator_futures::*;
use crate::raw::*;
use crate::types::delete::Deleter;
use crate::*;

/// The `Operator` serves as the entry point for all public asynchronous APIs.
///
/// For more details about the `Operator`, refer to the concepts section in the
/// crate documentation.
///
/// ## Immutability
///
/// `Operator` is immutable: methods that change layers, the HTTP transport, or the
/// executor return a new operator. Existing clones and in-flight operations keep
/// using the service stack and operation context they already hold. For example,
/// a lister created before the operator is changed continues to use the previous
/// configuration.
///
/// ### Example
///
/// ```
/// use opendal_core::services::Memory;
/// use opendal_core::{OperationContext, Operator, Result};
///
/// async fn example() -> Result<()> {
///     let op = Operator::new(Memory::default())?;
///     let mut lister = op.lister("/").await?;
///
///     // Replacing the context returns a new operator.
///     let new_op = op.with_context(OperationContext::new());
///     let _ = new_op.list("/").await?;
///
///     // The existing lister still uses the context it captured from `op`.
///     while let Some(entry) = lister.next().await? {
///         println!("{}", entry.path());
///     }
///
///     Ok(())
/// }
/// ```
///
/// Internally, an operator keeps base providers and composed dispatch state:
///
/// | Method | Meaning |
/// | --- | --- |
/// | [`Operator::base_service`] | The storage service before user layers are applied. |
/// | [`Operator::base_context`] | The runtime resources before user layers are applied. |
/// | [`Operator::service`] | The storage service stack that receives `read`, `write`, `list`, and other operations. |
/// | [`Operator::context`] | The runtime resources passed with those operations. |
///
/// [`Operator::layer`] appends a layer and replays all layers from the base
/// service and base context. [`Operator::with_context`] replaces the base
/// context and then performs the same replay. This keeps the composed service
/// and context from drifting apart.
///
/// ## Build
///
/// Users can initialize an `Operator` through the following methods:
///
/// - [`Operator::new`]: Creates an operator using a [`services`] builder, such as [`services::Memory`].
/// - [`Operator::from_config`]: Creates an operator using a [`services`] configuration, such as [`services::MemoryConfig`].
/// - [`Operator::from_iter`]: Creates an operator from an iterator of configuration key-value pairs.
///
/// ```
/// # use anyhow::Result;
/// use opendal_core::services::Memory;
/// use opendal_core::Operator;
/// async fn test() -> Result<()> {
///     // Build an `Operator` to start operating the storage.
///     let _: Operator = Operator::new(Memory::default())?;
///
///     Ok(())
/// }
/// ```
///
/// ## Runtime Resources And Layers
///
/// After the operator is built, users can replace runtime resources or add
/// layers on top of it.
///
/// OpenDAL offers various layers for users to choose from. Visit [`layers`] for further details.
///
/// Runtime resources are stored in [`OperationContext`]. HTTP based services
/// receive the composed context for each operation and use its HTTP transport
/// and executor instead of caching those resources in the service built by the
/// builder.
///
/// Layers are replayed from the operator's base service and base context
/// whenever the operator is changed. Cloned operators can therefore add layers
/// or replace providers independently.
///
/// ```
/// use opendal_core::HttpTransporter;
/// use opendal_core::OperationContext;
/// use opendal_core::services::Memory;
/// use opendal_core::Operator;
/// use opendal_core::Result;
///
/// async fn test() -> Result<()> {
///     let op: Operator = Operator::new(Memory::default())?;
///
///     // OpenDAL will replace the default HTTP transport now.
///     let transport = HttpTransporter::default();
///     let op = op.with_context(OperationContext::new().with_http_transport(transport));
///
///     Ok(())
/// }
/// ```
///
/// ## Tokio Runtimes
///
/// On native targets, operators that use the default reqwest transport share its
/// connection pools, even if you create them separately. You can create an
/// `Operator` outside a Tokio runtime, but run the operations of all these
/// operators on one long-lived runtime that keeps making progress. Otherwise,
/// requests can fail or stall. To use several runtimes, build separate clients for
/// each one as described in [`ReqwestTransport`].
///
/// [`ReqwestTransport`]: https://opendal.apache.org/docs/rust/opendal_http_transport_reqwest/struct.ReqwestTransport.html#tokio-runtimes
///
/// ## Operate
///
/// After building an operator with the desired configuration and layers, users
/// can start operating on storage.
///
/// The operator is `Send`, `Sync`, and `Clone`. It holds immutable handles, and
/// storage operation APIs only take a `&self` reference, making it safe to share
/// the operator across threads.
///
/// Operator provides a consistent API pattern for data operations. For reading operations, it exposes:
///
/// - [`Operator::read`]: Executes a read operation.
/// - [`Operator::read_with`]: Executes a read operation with additional options using the builder pattern.
/// - [`Operator::read_options`]: Executes a read operation with extra options provided via a [`options::ReadOptions`] struct.
/// - [`Operator::reader`]: Creates a reader for streaming data, allowing for flexible access.
/// - [`Operator::reader_with`]: Creates a reader with advanced options using the builder pattern.
/// - [`Operator::reader_options`]: Creates a reader with extra options provided via a [`options::ReadOptions`] struct.
///
/// With the `futures` feature, [`Reader`] also provides `AsyncRead` and `Stream` adapters.
///
/// ```no_run
/// use opendal_core::options;
/// use opendal_core::services;
/// use opendal_core::Operator;
/// use opendal_core::Result;
///
/// #[tokio::main]
/// async fn main() -> Result<()> {
///     // Pick a builder and configure it.
///     let builder = services::Memory::default();
///
///     // Init an operator
///     let op = Operator::new(builder)?;
///
///     // Fetch this file's metadata
///     let meta = op.stat("hello.txt").await?;
///     let length = meta.content_length();
///
///     // Read data from `hello.txt` with options.
///     let bs = op
///         .read_with("hello.txt")
///         .range(0..8 * 1024 * 1024)
///         .chunk(1024 * 1024)
///         .concurrent(4)
///         .await?;
///
///     // The same to:
///     let mut options = options::ReadOptions::default();
///     options.range = (0..8 * 1024 * 1024).into();
///     options.chunk = Some(1024 * 1024);
///     options.concurrent = 4;
///     let bs = op.read_options("hello.txt", options).await?;
///
///     Ok(())
/// }
/// ```
#[derive(Clone)]
pub struct Operator {
    // Base providers are the bottom slots that layer and resource changes replay from.
    base_srv: Servicer,
    base_ctx: OperationContext,

    // Built-in core layer configuration. `None` for `Operator::from_parts`
    // and `Some(fallbacks)` for standard constructors.
    fallbacks: Option<Fallbacks>,

    // User-supplied layers are the replayable program shared by the service,
    // HTTP, and executor planes.
    user_layers: Arc<Vec<Arc<dyn Layer>>>,

    // Composed dispatch state. `srv` and `ctx` must always come from the same
    // fold over built-in layers, fallbacks, `user_layers`, and the base providers.
    srv: Servicer,
    ctx: OperationContext,
}

impl std::fmt::Debug for Operator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Operator")
            .field("service", &self.srv)
            .field("context", &self.ctx)
            .field("fallbacks", &self.fallbacks)
            .field("layers", &self.user_layers)
            .finish_non_exhaustive()
    }
}

/// # Operator basic API.
impl Operator {
    /// Convert a `Servicer` into an operator.
    #[deprecated(since = "0.58.0", note = "use `Operator::from_parts` instead")]
    pub fn from_inner(srv: Servicer) -> Self {
        Self::from_parts(OperationContext::default(), srv)
    }

    /// Build an operator from a pre-composed `ctx` and `service`.
    ///
    /// This is the low-level constructor for callers that already have a
    /// [`Servicer`] and [`OperationContext`]. Most users should use
    /// [`Operator::new`] instead so OpenDAL can install its default layers.
    ///
    /// Pairs with [`Operator::into_parts`]. The operator starts with no layers,
    /// so `ctx` and `service` are also the composed dispatch state. Because
    /// `from_parts` does not install core layers, [`Operator::with_fallbacks`]
    /// leaves the caller-assembled service stack unchanged.
    pub fn from_parts(ctx: OperationContext, srv: Servicer) -> Self {
        Self {
            base_srv: srv.clone(),
            base_ctx: ctx.clone(),
            fallbacks: None,
            user_layers: Arc::new(Vec::new()),
            srv,
            ctx,
        }
    }

    /// Split the operator into its composed `ctx` and `service` for direct dispatch.
    ///
    /// Base providers and layer replay history are discarded. Reconstructing an
    /// operator with [`Operator::from_parts`] uses the returned values directly
    /// and starts with an empty layer list.
    pub fn into_parts(self) -> (OperationContext, Servicer) {
        (self.ctx, self.srv)
    }

    pub(crate) fn assemble(
        base_srv: Servicer,
        base_ctx: OperationContext,
        fallbacks: Fallbacks,
        user_layers: Vec<Arc<dyn Layer>>,
    ) -> Self {
        let fallbacks = Some(fallbacks);
        let user_layers = Arc::new(user_layers);
        let (srv, ctx) = Self::apply_stack(&base_srv, &base_ctx, fallbacks, &user_layers);
        Self {
            base_srv,
            base_ctx,
            fallbacks,
            user_layers,
            srv,
            ctx,
        }
    }

    fn apply_stack(
        base_srv: &Servicer,
        base_ctx: &OperationContext,
        fallbacks: Option<Fallbacks>,
        user_layers: &[Arc<dyn Layer>],
    ) -> (Servicer, OperationContext) {
        let mut srv = base_srv.clone();
        if let Some(fallbacks) = fallbacks {
            srv = ErrorContextLayer.apply_service(srv);
            srv = CompleteLayer::new(fallbacks).apply_service(srv);
        }
        let srv = user_layers
            .iter()
            .fold(srv, |srv, layer| layer.apply_service(srv));
        let ctx = user_layers.iter().fold(base_ctx.clone(), |inner, layer| {
            layer.apply_context(srv.clone(), inner)
        });
        (srv, ctx)
    }

    fn rebuild(mut self) -> Self {
        let (srv, ctx) = Self::apply_stack(
            &self.base_srv,
            &self.base_ctx,
            self.fallbacks,
            &self.user_layers,
        );
        self.srv = srv;
        self.ctx = ctx;
        self
    }

    /// Get the storage service before user layers are applied.
    ///
    /// This is useful for code that needs to inspect the original backend. Most
    /// operation code should use [`Operator::service`] instead, because that is
    /// the stack that includes layers.
    pub fn base_service(&self) -> &Servicer {
        &self.base_srv
    }

    /// Get the operation context before user layers are applied.
    ///
    /// This is useful for code that needs to inspect the original runtime
    /// resources. Most operation code should use [`Operator::context`] instead,
    /// because that includes context changes made by layers.
    pub fn base_context(&self) -> &OperationContext {
        &self.base_ctx
    }

    /// Get the storage service stack that receives operations.
    ///
    /// This stack includes the base service plus all user layers applied to the
    /// operator.
    pub fn service(&self) -> &Servicer {
        &self.srv
    }

    /// Get the runtime resources passed with operations.
    ///
    /// This context includes the base context plus all context changes made by
    /// user layers.
    pub fn context(&self) -> &OperationContext {
        &self.ctx
    }

    /// Get information of this operator.
    ///
    /// The effective capability is read from the composed `srv`.
    ///
    /// # Examples
    ///
    /// ```
    /// # use std::sync::Arc;
    /// # use anyhow::Result;
    /// use opendal_core::Operator;
    ///
    /// # async fn test(op: Operator) -> Result<()> {
    /// let info = op.info();
    /// # Ok(())
    /// # }
    /// ```
    pub fn info(&self) -> OperatorInfo {
        OperatorInfo::new(self.srv.info(), self.srv.capability(), self.srv.hints())
    }

    /// Replace the operator's fallback policy and rebuild composed state.
    ///
    /// Calling this method before or after [`Operator::layer`] or
    /// [`Operator::with_context`] produces the same stack ordering.
    ///
    /// On an operator built with [`Operator::from_parts`], core layers are not
    /// installed, so this method leaves the caller-assembled service stack
    /// unchanged.
    #[must_use]
    pub fn with_fallbacks(mut self, fallbacks: Fallbacks) -> Self {
        if let Some(current) = &mut self.fallbacks {
            *current = fallbacks;
            return self.rebuild();
        }
        self
    }

    /// Replace the base operation context and rebuild composed state.
    ///
    /// Existing layers are preserved and replayed from the same base service
    /// with the new base context. This is the public API for replacing runtime
    /// resources such as HTTP transport or executor on an operator.
    #[must_use]
    pub fn with_context(mut self, ctx: OperationContext) -> Self {
        self.base_ctx = ctx;
        self.rebuild()
    }

    /// Apply a layer to this operator and rebuild composed state.
    ///
    /// The new layer is appended after existing layers. OpenDAL then replays all
    /// layers from the base service and base context, so the composed service and
    /// composed context are produced by the same ordered layer list.
    #[must_use]
    pub fn layer<L: Layer>(mut self, layer: L) -> Self {
        let mut user_layers = Arc::unwrap_or_clone(self.user_layers);
        user_layers.push(Arc::new(layer) as Arc<dyn Layer>);
        self.user_layers = Arc::new(user_layers);
        self.rebuild()
    }
}

/// # Operator async API.
impl Operator {
    /// Check if this operator can work correctly.
    ///
    /// We will send a `list` request to path and return any errors we met.
    ///
    /// ```
    /// # use std::sync::Arc;
    /// # use anyhow::Result;
    /// use opendal_core::Operator;
    ///
    /// # async fn test(op: Operator) -> Result<()> {
    /// op.check().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn check(&self) -> Result<()> {
        let mut ds = self.lister_with("/").limit(1).await?;

        match ds.next().await {
            Err(e) if e.kind() != ErrorKind::NotFound => Err(e),
            _ => Ok(()),
        }
    }

    /// Retrieve the metadata for the specified path.
    ///
    /// Check [`Hints::dir_stat`] on [`OperatorInfo::hints`] for directory stat support.
    /// An operator with this hint resolves existing directories and returns
    /// [`ErrorKind::NotFound`] for missing directories.
    ///
    /// When checking for a directory, pass a path with a trailing slash, such as `"dir/"`.
    /// Without the trailing slash, the backend may return metadata with mode
    /// [`EntryMode::DIR`] or an error with kind [`ErrorKind::NotFound`] for an existing directory.
    ///
    /// # Notes
    ///
    /// ## Extra Options
    ///
    /// [`Operator::stat`] is a wrapper around [`Operator::stat_with`] that uses no additional options.
    /// To specify extra options such as `if_match` and `if_none_match`, please use [`Operator::stat_with`] instead.
    ///
    /// # Examples
    ///
    /// ## Check if file exists
    ///
    /// ```
    /// # use anyhow::Result;
    /// # use opendal_core::Operator;
    /// use opendal_core::ErrorKind;
    /// #
    /// # async fn test(op: Operator) -> Result<()> {
    /// if let Err(e) = op.stat("test").await {
    ///     if e.kind() == ErrorKind::NotFound {
    ///         println!("file not exist")
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn stat(&self, path: &str) -> Result<Metadata> {
        self.stat_with(path).await
    }

    /// Retrieve the metadata of the specified path with additional options.
    ///
    /// When checking for a directory, pass a path with a trailing slash, such as `"dir/"`.
    /// Without the trailing slash, the backend may return metadata with mode
    /// [`EntryMode::DIR`] or an error with kind [`ErrorKind::NotFound`] for an existing directory.
    ///
    /// # Options
    ///
    /// Check [`options::StatOptions`] for all available options.
    ///
    /// # Examples
    ///
    /// ## Get metadata while `ETag` matches
    ///
    /// `stat_with` will
    ///
    /// - return `Ok(metadata)` if `ETag` matches
    /// - return `Err(error)` and `error.kind() == ErrorKind::ConditionNotMatch` if file exists but
    ///   `ETag` mismatch
    /// - return `Err(err)` if other errors occur, for example, `NotFound`.
    ///
    /// ```
    /// # use anyhow::Result;
    /// # use opendal_core::Operator;
    /// use opendal_core::ErrorKind;
    /// #
    /// # async fn test(op: Operator) -> Result<()> {
    /// if let Err(e) = op.stat_with("test").if_match("<etag>").await {
    ///     if e.kind() == ErrorKind::ConditionNotMatch {
    ///         println!("file exists, but etag mismatch")
    ///     }
    ///     if e.kind() == ErrorKind::NotFound {
    ///         println!("file not exist")
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn stat_with(&self, path: &str) -> FutureStat<impl Future<Output = Result<Metadata>>> {
        let path = normalize_path(path);
        OperatorFuture::new(
            self.context().clone(),
            self.service().clone(),
            path,
            options::StatOptions::default(),
            Self::stat_inner,
        )
    }

    /// Retrieve the metadata of the specified path with additional options.
    ///
    /// When checking for a directory, pass a path with a trailing slash, such as `"dir/"`.
    /// Without the trailing slash, the backend may return metadata with mode
    /// [`EntryMode::DIR`] or an error with kind [`ErrorKind::NotFound`] for an existing directory.
    ///
    /// # Examples
    ///
    /// ## Get metadata while `ETag` matches
    ///
    /// `stat_with` will
    ///
    /// - return `Ok(metadata)` if `ETag` matches
    /// - return `Err(error)` and `error.kind() == ErrorKind::ConditionNotMatch` if file exists but
    ///   `ETag` mismatch
    /// - return `Err(err)` if other errors occur, for example, `NotFound`.
    ///
    /// ```
    /// # use anyhow::Result;
    /// # use opendal_core::Operator;
    /// use opendal_core::options;
    /// use opendal_core::ErrorKind;
    /// #
    /// # async fn test(op: Operator) -> Result<()> {
    /// let mut options = options::StatOptions::default();
    /// options.if_match = Some("<etag>".to_string());
    /// let res = op.stat_options("test", options).await;
    /// if let Err(e) = res {
    ///     if e.kind() == ErrorKind::ConditionNotMatch {
    ///         println!("file exists, but etag mismatch")
    ///     }
    ///     if e.kind() == ErrorKind::NotFound {
    ///         println!("file not exist")
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn stat_options(&self, path: &str, opts: options::StatOptions) -> Result<Metadata> {
        let path = normalize_path(path);
        Self::stat_inner(self.context().clone(), self.service().clone(), path, opts).await
    }

    #[inline]
    async fn stat_inner(
        ctx: OperationContext,
        srv: Servicer,
        path: String,
        opts: options::StatOptions,
    ) -> Result<Metadata> {
        let args = OpStat::from_options(&srv.capability(), opts)
            .map_err(|err| err.with_context("service", srv.info().scheme()))?;
        let rp = srv.stat(&ctx, &path, args).await?;
        Ok(rp.into_metadata())
    }

    /// Check whether this path exists.
    ///
    /// # Example
    ///
    /// ```
    /// use anyhow::Result;
    /// use opendal_core::Operator;
    ///
    /// async fn test(op: Operator) -> Result<()> {
    ///     let _ = op.exists("test").await?;
    ///
    ///     Ok(())
    /// }
    /// ```
    pub async fn exists(&self, path: &str) -> Result<bool> {
        let r = self.stat(path).await;
        match r {
            Ok(_) => Ok(true),
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(false),
            Err(err) => Err(err),
        }
    }

    /// Create a directory at the specified path.
    ///
    /// Requires [`Capability::create_dir`]. If the service cannot create
    /// directories, the operation returns [`ErrorKind::Unsupported`], including
    /// for the root path `/`.
    ///
    /// Both `"a/b"` and `"a/b/"` create `"a/b/"`. The root remains `"/"`.
    ///
    /// # Behavior
    ///
    /// - Creating a directory that already exists will succeed.
    /// - Directory creation is always recursive, functioning like `mkdir -p`.
    ///
    /// # Examples
    ///
    /// ```
    /// # use opendal_core::Result;
    /// # use opendal_core::Operator;
    /// # async fn test(op: Operator) -> Result<()> {
    /// op.create_dir("path/to/dir/").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn create_dir(&self, path: &str) -> Result<()> {
        let mut path = normalize_path(path);
        if !path.ends_with('/') {
            path.push('/');
        }

        if !self.srv.capability().create_dir() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "directory creation is not supported",
            )
            .with_operation(Operation::CreateDir)
            .with_context("service", self.srv.info().scheme())
            .with_context("path", &path));
        }

        self.srv
            .create_dir(&self.ctx, &path, OpCreateDir::new())
            .await?;

        Ok(())
    }

    /// Read the entire file into bytes from given path.
    ///
    /// # Notes
    ///
    /// ## Additional Options
    ///
    /// [`Operator::read`] is a simplified method that does not support additional options. To access features like `range` and `if_match`, please use [`Operator::read_with`] or [`Operator::read_options`] instead.
    ///
    /// ## Streaming Read
    ///
    /// This function reads all content into memory at once. For more precise memory management or to read big file lazily, please use [`Operator::reader`].
    ///
    /// # Examples
    ///
    /// ```
    /// # use opendal_core::Result;
    /// # use opendal_core::Operator;
    /// # async fn test(op: Operator) -> Result<()> {
    /// let bs = op.read("path/to/file").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn read(&self, path: &str) -> Result<Buffer> {
        self.read_options(path, options::ReadOptions::default())
            .await
    }

    /// Read the selected bytes from a file with additional options.
    ///
    /// Use [`FutureRead::limit`] to cap the result and accept EOF after a valid
    /// starting byte. Use [`Self::reader`] to read lazily.
    ///
    /// # Options
    ///
    /// Visit [`options::ReadOptions`] for all available options.
    ///
    /// # Examples
    ///
    /// Read the first 10 bytes of a file:
    ///
    /// ```
    /// # use opendal_core::Result;
    /// # use opendal_core::Operator;
    /// # async fn test(op: Operator) -> Result<()> {
    /// let bs = op.read_with("path/to/file").range(0..10).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn read_with(&self, path: &str) -> FutureRead<impl Future<Output = Result<Buffer>>> {
        let path = normalize_path(path);

        OperatorFuture::new(
            self.context().clone(),
            self.service().clone(),
            path,
            options::ReadOptions::default(),
            Self::read_inner,
        )
    }

    /// Read the selected bytes from a file with additional options.
    ///
    /// See [`options::ReadOptions::limit`] to cap the result and accept EOF after
    /// a valid starting byte. Use [`Self::reader`] to read lazily.
    ///
    /// # Examples
    ///
    /// Read the first 10 bytes of a file:
    ///
    /// ```
    /// # use opendal_core::Result;
    /// # use opendal_core::Operator;
    /// use opendal_core::options;
    /// # async fn test(op: Operator) -> Result<()> {
    /// let mut options = options::ReadOptions::default();
    /// options.range = (0..10).into();
    /// let bs = op.read_options("path/to/file", options).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn read_options(&self, path: &str, opts: options::ReadOptions) -> Result<Buffer> {
        let path = normalize_path(path);
        Self::read_inner(self.context().clone(), self.service().clone(), path, opts).await
    }

    #[inline]
    async fn read_inner(
        ctx: OperationContext,
        srv: Servicer,
        path: String,
        opts: options::ReadOptions,
    ) -> Result<Buffer> {
        if !validate_path(&path, EntryMode::FILE) {
            return Err(
                Error::new(ErrorKind::IsADirectory, "read path is a directory")
                    .with_operation("read")
                    .with_context("service", srv.info().scheme())
                    .with_context("path", &path),
            );
        }

        let limit = opts.limit;
        if limit.is_some() && (opts.chunk.is_some_and(|chunk| chunk != 0) || opts.concurrent > 1) {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "read limit cannot be combined with chunk or concurrent reads",
            ));
        }

        let capability = srv.capability();
        let (mut range, args, opts) = OpRead::from_options(&capability, opts)
            .map_err(|err| err.with_context("service", srv.info().scheme()))?;
        args.check_range(&capability, range)
            .map_err(|err| err.with_context("service", srv.info().scheme()))?;
        let reader = srv.read(&ctx, &path, args.clone())?;
        let read_context = ReadContext::new(ctx, srv, path, args, opts, reader);
        if limit == Some(0) || range.size() == Some(0) {
            read_context.check_range(range)?;
            return Ok(Buffer::new());
        }

        if let (Some(limit), BytesRange::Range { offset, size }) = (limit, range) {
            // A length represented by u64 can never contain a byte at u64::MAX.
            let available = u64::MAX - offset;
            if available == 0 {
                return Err(Error::new(
                    ErrorKind::RangeNotSatisfied,
                    "range starts at or beyond the end of the object",
                )
                .with_context("offset", offset));
            }
            let size = size.unwrap_or(limit).min(limit).min(available);
            range = BytesRange::new(offset, Some(size));
        }
        Reader::new(read_context)
            .read_with_limit(range, limit)
            .await
    }

    /// Create a new reader of given path.
    ///
    /// # Notes
    ///
    /// ## Extra Options
    ///
    /// [`Operator::reader`] is a simplified method without any options. To use additional options such as `concurrent` or `if_match`, please use [`Operator::reader_with`] or [`Operator::reader_options`] instead.
    ///
    /// # Examples
    ///
    /// ```
    /// # use opendal_core::Result;
    /// # use opendal_core::Operator;
    /// # async fn test(op: Operator) -> Result<()> {
    /// let r = op.reader("path/to/file").await?;
    /// // Read the first 10 bytes of the file
    /// let data = r.read(0..10).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn reader(&self, path: &str) -> Result<Reader> {
        self.reader_with(path).await
    }

    /// Create a new reader of given path with additional options.
    ///
    /// # Options
    ///
    /// Visit [`options::ReaderOptions`] for all available options.
    ///
    /// # Examples
    ///
    /// Create a reader with a specific version ID:
    ///
    /// ```
    /// # use opendal_core::Result;
    /// # use opendal_core::Operator;
    /// # async fn test(op: Operator) -> Result<()> {
    /// let r = op.reader_with("path/to/file").version("version_id").await?;
    /// // Read the first 10 bytes of the file
    /// let data = r.read(0..10).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn reader_with(&self, path: &str) -> FutureReader<impl Future<Output = Result<Reader>>> {
        let path = normalize_path(path);

        OperatorFuture::new(
            self.context().clone(),
            self.service().clone(),
            path,
            options::ReaderOptions::default(),
            Self::reader_inner,
        )
    }

    /// Create a new reader of given path with additional options.
    ///
    /// # Examples
    ///
    /// Create a reader with a specific version ID:
    ///
    /// ```
    /// # use opendal_core::Result;
    /// # use opendal_core::Operator;
    /// use opendal_core::options;
    /// # async fn test(op: Operator) -> Result<()> {
    /// let mut options = options::ReaderOptions::default();
    /// options.version = Some("version_id".to_string());
    /// let r = op.reader_options("path/to/file", options).await?;
    /// // Read the first 10 bytes of the file
    /// let data = r.read(0..10).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn reader_options(&self, path: &str, opts: options::ReaderOptions) -> Result<Reader> {
        let path = normalize_path(path);
        Self::reader_inner(self.context().clone(), self.service().clone(), path, opts).await
    }

    /// Allow this unused async since we don't want
    /// to change our public API.
    #[allow(clippy::unused_async)]
    #[inline]
    async fn reader_inner(
        ctx: OperationContext,
        srv: Servicer,
        path: String,
        options: options::ReaderOptions,
    ) -> Result<Reader> {
        if !validate_path(&path, EntryMode::FILE) {
            return Err(
                Error::new(ErrorKind::IsADirectory, "read path is a directory")
                    .with_operation("Operator::reader")
                    .with_context("service", srv.info().scheme())
                    .with_context("path", path),
            );
        }

        let (args, opts) = OpRead::from_reader_options(&srv.capability(), options)
            .map_err(|err| err.with_context("service", srv.info().scheme()))?;
        let reader = srv.read(&ctx, &path, args.clone())?;
        let read_context = ReadContext::new(ctx, srv, path, args, opts, reader);
        Ok(Reader::new(read_context))
    }

    /// Write all data to the specified path at once.
    ///
    /// # Notes
    ///
    /// Read the [concurrent write guide][crate::docs::performance::concurrent_write]
    /// for more details.
    ///
    /// ## Extra Options
    ///
    /// [`Operator::write`] is a simplified method that does not include additional options.
    /// For advanced features such as `chunk` and `concurrent`, use [`Operator::write_with`] or [`Operator::write_options`] instead.
    ///
    /// ## Streaming Write
    ///
    /// Pass a buffer or `(reader, start..end)`. Native services that support pull writes
    /// read this exact range on demand. Keep the source stable across retries and
    /// use independent concurrency limits on the two operators. Empty ranges write
    /// zero bytes. Inverted ranges return [`ErrorKind::ConfigInvalid`]. Unsupported
    /// services, transports, append and write checksums return [`ErrorKind::Unsupported`]
    /// for reader inputs. Use [`Operator::writer`] to push incremental buffers.
    ///
    /// ## Multipart Uploads
    ///
    /// OpenDAL offers multipart upload capabilities through the [`Writer`] abstraction,
    /// automatically managing all upload details for you. You can fine-tune the upload process
    /// by adjusting the `chunk` size and the number of `concurrent` operations using [`Operator::writer_with`].
    ///
    /// # Examples
    ///
    /// ```
    /// # use opendal_core::Result;
    /// # use opendal_core::Operator;
    /// use bytes::Bytes;
    ///
    /// # async fn test(op: Operator) -> Result<()> {
    /// op.write("path/to/file", vec![0; 4096]).await?;
    /// let source = op.reader("path/to/file").await?;
    /// op.write("path/to/slice", (source, 1024..4096)).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn write(&self, path: &str, bs: impl Into<WriteInput>) -> Result<Metadata> {
        let bs = bs.into();
        self.write_with(path, bs).await
    }

    /// Write all data to the specified path at once with additional options.
    ///
    /// # Notes
    ///
    /// Read the [concurrent write guide][crate::docs::performance::concurrent_write]
    /// for more details.
    ///
    /// ## Streaming Write
    ///
    /// Pass a buffer or `(reader, start..end)`. Native services that support pull writes
    /// read this exact range on demand. Keep the source stable across retries and
    /// use independent concurrency limits on the two operators. Empty ranges write
    /// zero bytes. Inverted ranges return [`ErrorKind::ConfigInvalid`]. Unsupported
    /// services, transports, append and write checksums return [`ErrorKind::Unsupported`]
    /// for reader inputs. Use [`Operator::writer`] to push incremental buffers.
    ///
    /// ## Multipart Uploads
    ///
    /// OpenDAL offers multipart upload capabilities through the [`Writer`] abstraction,
    /// automatically managing all upload details for you. You can fine-tune the upload process
    /// by adjusting the `chunk` size and the number of `concurrent` operations using [`Operator::writer_with`].
    ///
    /// # Options
    ///
    /// Visit [`options::WriteOptions`] for all available options.
    ///
    /// # Examples
    ///
    /// Write data to a file only when it does not already exist:
    ///
    /// ```
    /// # use opendal_core::Result;
    /// # use opendal_core::Operator;
    /// use bytes::Bytes;
    ///
    /// # async fn test(op: Operator) -> Result<()> {
    /// let _ = op
    ///     .write_with("path/to/file", vec![0; 4096])
    ///     .if_not_exists(true)
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn write_with(
        &self,
        path: &str,
        bs: impl Into<WriteInput>,
    ) -> FutureWrite<impl Future<Output = Result<Metadata>>> {
        let path = normalize_path(path);
        let bs = bs.into();

        OperatorFuture::new(
            self.context().clone(),
            self.service().clone(),
            path,
            (options::WriteOptions::default(), bs),
            |ctx, srv, path, (opts, bs)| Self::write_inner(ctx, srv, path, bs, opts),
        )
    }

    /// Write all data to the specified path at once with additional options.
    ///
    /// This method rejects a resume token with [`ErrorKind::Unsupported`] or,
    /// with append, [`ErrorKind::ConfigInvalid`]. Use [`Self::writer_with`] to
    /// resume an upload.
    ///
    /// # Notes
    ///
    /// Read the [concurrent write guide][crate::docs::performance::concurrent_write]
    /// for more details.
    ///
    /// ## Streaming Write
    ///
    /// Pass a buffer or `(reader, start..end)`. Native services that support pull writes
    /// read this exact range on demand. Keep the source stable across retries and
    /// use independent concurrency limits on the two operators. Empty ranges write
    /// zero bytes. Inverted ranges return [`ErrorKind::ConfigInvalid`]. Unsupported
    /// services, transports, append and write checksums return [`ErrorKind::Unsupported`]
    /// for reader inputs. Use [`Operator::writer`] to push incremental buffers.
    ///
    /// ## Multipart Uploads
    ///
    /// OpenDAL offers multipart upload capabilities through the [`Writer`] abstraction,
    /// automatically managing all upload details for you. You can fine-tune the upload process
    /// by adjusting the `chunk` size and the number of `concurrent` operations using [`Operator::writer_with`].
    ///
    /// # Examples
    ///
    /// Write data to a file only when it does not already exist:
    ///
    /// ```
    /// # use opendal_core::Result;
    /// # use opendal_core::Operator;
    /// use opendal_core::options;
    ///
    /// # async fn test(op: Operator) -> Result<()> {
    /// let mut options = options::WriteOptions::default();
    /// options.if_not_exists = true;
    /// let _ = op.write_options("path/to/file", vec![0; 4096], options).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn write_options(
        &self,
        path: &str,
        bs: impl Into<WriteInput>,
        opts: options::WriteOptions,
    ) -> Result<Metadata> {
        let path = normalize_path(path);
        Self::write_inner(
            self.context().clone(),
            self.service().clone(),
            path,
            bs.into(),
            opts,
        )
        .await
    }

    #[inline]
    async fn write_inner(
        ctx: OperationContext,
        srv: Servicer,
        path: String,
        bs: WriteInput,
        opts: options::WriteOptions,
    ) -> Result<Metadata> {
        if !validate_path(&path, EntryMode::FILE) {
            return Err(
                Error::new(ErrorKind::IsADirectory, "write path is a directory")
                    .with_operation("Operator::write")
                    .with_context("service", srv.info().scheme())
                    .with_context("path", &path),
            );
        }

        if opts.resume_token.is_some() {
            if opts.append {
                return Err(Error::new(
                    ErrorKind::ConfigInvalid,
                    "append and resume_token are mutually exclusive",
                ));
            }
            return Err(Error::new(
                ErrorKind::Unsupported,
                "one-shot write cannot resume an upload; use Operator::writer_with",
            ));
        }

        let bs = match bs.0 {
            WriteInputInner::Buffer(bs) => bs,
            WriteInputInner::Source(reader, range) => {
                let size = range.end.checked_sub(range.start).ok_or_else(|| {
                    Error::new(ErrorKind::ConfigInvalid, "inverted write source range")
                })?;
                if opts.append || opts.checksum.is_some() || cfg!(target_arch = "wasm32") {
                    return Err(Error::new(
                        ErrorKind::Unsupported,
                        "streaming writes require a native target without append or write checksum",
                    ));
                }
                let capability = srv.capability();
                let (mut args, options) = OpWrite::from_options(&capability, opts)?;
                if capability
                    .write_total_max_size()
                    .is_some_and(|max| size > max)
                {
                    return Err(Error::new(
                        ErrorKind::ConfigInvalid,
                        "reader input exceeds destination write size limit",
                    ));
                }
                let chunk = if capability.write_can_multi() {
                    options
                        .calculate_chunk_size(&capability)
                        .0
                        .map(|n| n as u64)
                        .unwrap_or(size)
                } else {
                    size
                }
                .max(1);
                args.set_source(size, chunk)?;
                let reader = reader.into_write_source();
                let mut writer = srv.write(&ctx, &path, args)?;
                let result = async {
                    let mut start = range.start;
                    loop {
                        let end = start + chunk.min(range.end - start);
                        oio::Write::write_source(&mut writer, reader.clone(), start..end).await?;
                        if end == range.end {
                            break;
                        }
                        start = end;
                    }
                    oio::Write::close(&mut writer).await
                }
                .await;
                if result.is_err() {
                    let _ = oio::Write::abort(&mut writer).await;
                }
                return result;
            }
        };
        let mut w = Self::writer_inner(ctx, srv, path, opts).await?;
        if let Err(err) = w.write(bs).await {
            let _ = w.abort().await;
            return Err(err);
        }
        match w.close().await {
            Ok(meta) => Ok(meta),
            Err(err) => {
                let _ = w.abort().await;
                Err(err)
            }
        }
    }

    /// Create a writer for the specified path.
    ///
    /// Streaming data in multiple writes to the service requires
    /// [`Capability::write_can_multi`]. This includes `FuturesAsyncWriter` (with `futures`)
    /// when its 256 KiB buffer or calls to `flush()` produce multiple chunks.
    ///
    /// When this capability is false, pass the complete [`Buffer`] to
    /// [`Operator::write`] or to a single [`Writer::write`] call. If you know
    /// the payload size in advance, set `chunk(size)` with [`Operator::writer_with`]
    /// to buffer the full payload in one chunk.
    ///
    /// Use [`Operator::writer_with`] or [`Operator::writer_options`] to set
    /// chunk size and concurrency.
    ///
    /// # Examples
    ///
    /// ```
    /// # use opendal_core::Result;
    /// # use opendal_core::Operator;
    /// use bytes::Bytes;
    ///
    /// # async fn test(op: Operator) -> Result<()> {
    /// let mut w = op.writer("path/to/file").await?;
    /// w.write(vec![0; 4096]).await?;
    /// w.write(vec![1; 4096]).await?;
    /// w.close().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn writer(&self, path: &str) -> Result<Writer> {
        self.writer_with(path).await
    }

    /// Create a writer for the specified path with additional options.
    ///
    /// With [`Capability::write_with_resume_token`], pass a saved checkpoint to
    /// [`FutureWriter::resume_token`] and replay from [`WriteResumeToken::offset`].
    /// Opening validates the checkpoint locally. An incompatible checkpoint or
    /// combining it with append returns [`ErrorKind::ConfigInvalid`]. Unsupported
    /// services return [`ErrorKind::Unsupported`].
    ///
    /// Streaming data in multiple writes to the service requires
    /// [`Capability::write_can_multi`]. When this capability is false, pass the
    /// complete [`Buffer`] to [`Operator::write`] or to a single [`Writer::write`]
    /// call on a default writer. If you know the payload size in advance, set
    /// [`chunk(size)`][FutureWriter::chunk] to buffer the full payload in one chunk.
    ///
    /// # Chunk Size Handling
    ///
    /// Storage services often have specific requirements for chunk sizes:
    /// - Services like `s3` may return `EntityTooSmall` errors for undersized chunks
    /// - Using small chunks in cloud storage services can lead to increased costs
    ///
    /// OpenDAL automatically determines optimal chunk sizes based on the service's
    /// [Capability](crate::types::Capability). However, you can override this by explicitly
    /// setting the `chunk` parameter.
    ///
    /// Read the [concurrent write guide][crate::docs::performance::concurrent_write]
    /// for more details.
    ///
    /// # Examples
    ///
    /// ```
    /// # use opendal_core::Result;
    /// # use opendal_core::Operator;
    /// use bytes::Bytes;
    ///
    /// # async fn test(op: Operator) -> Result<()> {
    /// let mut w = op
    ///     .writer_with("path/to/file")
    ///     .chunk(4 * 1024 * 1024)
    ///     .concurrent(8)
    ///     .await?;
    /// w.write(vec![0; 4096]).await?;
    /// w.write(vec![1; 4096]).await?;
    /// w.close().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn writer_with(&self, path: &str) -> FutureWriter<impl Future<Output = Result<Writer>>> {
        let path = normalize_path(path);

        OperatorFuture::new(
            self.context().clone(),
            self.service().clone(),
            path,
            options::WriteOptions::default(),
            Self::writer_inner,
        )
    }

    /// Create a writer with the same checkpoint semantics and errors as [`Self::writer_with`].
    ///
    /// # Notes
    ///
    /// ## Writer Features
    ///
    /// The writer provides several powerful capabilities:
    /// - Streaming writes for continuous data transfer
    /// - Automatic multipart upload handling
    /// - Memory-efficient chunk-based writing
    ///
    /// ## Chunk Size Handling
    ///
    /// Storage services often have specific requirements for chunk sizes:
    /// - Services like `s3` may return `EntityTooSmall` errors for undersized chunks
    /// - Using small chunks in cloud storage services can lead to increased costs
    ///
    /// OpenDAL automatically determines optimal chunk sizes based on the service's
    /// [Capability](crate::types::Capability). However, you can override this by explicitly
    /// setting the `chunk` parameter.
    ///
    /// Read the [concurrent write guide][crate::docs::performance::concurrent_write]
    /// for more details.
    ///
    /// # Examples
    ///
    /// Write data to a file in 4MiB chunk size and at 8 concurrency:
    ///
    /// ```
    /// # use opendal_core::Result;
    /// # use opendal_core::Operator;
    /// # use opendal_core::options;
    /// use bytes::Bytes;
    ///
    /// # async fn test(op: Operator) -> Result<()> {
    /// let mut options = options::WriteOptions::default();
    /// options.chunk = Some(4 * 1024 * 1024);
    /// options.concurrent = 8;
    /// let mut w = op.writer_options("path/to/file", options).await?;
    /// w.write(vec![0; 4096]).await?;
    /// w.write(vec![1; 4096]).await?;
    /// w.close().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn writer_options(&self, path: &str, opts: options::WriteOptions) -> Result<Writer> {
        let path = normalize_path(path);
        Self::writer_inner(self.context().clone(), self.service().clone(), path, opts).await
    }

    // Keep this async so it can be used as an `OperatorFuture` factory.
    #[allow(clippy::unused_async)]
    #[inline]
    async fn writer_inner(
        ctx: OperationContext,
        srv: Servicer,
        path: String,
        opts: options::WriteOptions,
    ) -> Result<Writer> {
        if !validate_path(&path, EntryMode::FILE) {
            return Err(
                Error::new(ErrorKind::IsADirectory, "write path is a directory")
                    .with_operation("Operator::writer")
                    .with_context("service", srv.info().scheme())
                    .with_context("path", &path),
            );
        }

        let (args, opts) = OpWrite::from_options(&srv.capability(), opts)
            .map_err(|err| err.with_context("service", srv.info().scheme()))?;
        let write_context = WriteContext::new(ctx, srv, path, args, opts);
        Writer::new(write_context)
    }

    /// Compose complete source objects into `to` in iteration order.
    ///
    /// The input must be non-empty, and `to` must not be one of the inputs.
    /// Composition preserves every source object. It does not read source bytes
    /// through the client when the service supports native composition.
    ///
    /// # Examples
    ///
    /// ```
    /// # use opendal_core::Operator;
    /// # use opendal_core::Result;
    /// # async fn test(op: Operator) -> Result<()> {
    /// let _metadata = op
    ///     .compose(["parts/0", "parts/1", "parts/2"], "result")
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn compose<I, D>(&self, inputs: I, to: &str) -> Result<Metadata>
    where
        I: IntoIterator<Item = D>,
        D: IntoComposeInput,
    {
        self.compose_with(inputs, to).await
    }

    /// Compose complete source objects into `to` with additional options.
    ///
    /// Visit [`options::ComposeOptions`] for all available options.
    pub fn compose_with<I, D>(
        &self,
        inputs: I,
        to: &str,
    ) -> FutureCompose<impl Future<Output = Result<Metadata>>>
    where
        I: IntoIterator<Item = D>,
        D: IntoComposeInput,
    {
        let to = normalize_path(to);
        let inputs = inputs
            .into_iter()
            .map(IntoComposeInput::into_compose_input)
            .collect();

        OperatorFuture::new(
            self.context().clone(),
            self.service().clone(),
            to,
            (options::ComposeOptions::default(), inputs),
            Self::compose_inner,
        )
    }

    /// Compose complete source objects into `to` with explicit options.
    ///
    /// Visit [`options::ComposeOptions`] for all available options.
    pub async fn compose_options<I, D>(
        &self,
        inputs: I,
        to: &str,
        opts: options::ComposeOptions,
    ) -> Result<Metadata>
    where
        I: IntoIterator<Item = D>,
        D: IntoComposeInput,
    {
        let to = normalize_path(to);
        let inputs = inputs
            .into_iter()
            .map(IntoComposeInput::into_compose_input)
            .collect();
        Self::compose_inner(
            self.context().clone(),
            self.service().clone(),
            to,
            (opts, inputs),
        )
        .await
    }

    async fn compose_inner(
        ctx: OperationContext,
        srv: Servicer,
        to: String,
        (opts, inputs): (
            options::ComposeOptions,
            Vec<(String, options::ComposeSourceOptions)>,
        ),
    ) -> Result<Metadata> {
        let mut composer = Self::composer_inner(ctx, srv, to, opts).await?;
        for (path, options) in inputs {
            composer.compose_options(&path, options).await?;
        }
        composer.close().await
    }

    /// Create a [`Composer`] that accepts ordered source objects for `to`.
    pub async fn composer(&self, to: &str) -> Result<Composer> {
        self.composer_with(to).await
    }

    /// Create a [`Composer`] for `to` with additional options.
    ///
    /// Visit [`options::ComposeOptions`] for all available options.
    pub fn composer_with(
        &self,
        to: &str,
    ) -> FutureComposer<impl Future<Output = Result<Composer>>> {
        let to = normalize_path(to);
        OperatorFuture::new(
            self.context().clone(),
            self.service().clone(),
            to,
            options::ComposeOptions::default(),
            Self::composer_inner,
        )
    }

    /// Create a [`Composer`] for `to` with explicit options.
    ///
    /// Visit [`options::ComposeOptions`] for all available options.
    pub async fn composer_options(
        &self,
        to: &str,
        opts: options::ComposeOptions,
    ) -> Result<Composer> {
        let to = normalize_path(to);
        Self::composer_inner(self.context().clone(), self.service().clone(), to, opts).await
    }

    // Keep this async so it can be used as an `OperatorFuture` factory.
    #[allow(clippy::unused_async)]
    async fn composer_inner(
        ctx: OperationContext,
        srv: Servicer,
        to: String,
        opts: options::ComposeOptions,
    ) -> Result<Composer> {
        if !validate_path(&to, EntryMode::FILE) {
            return Err(
                Error::new(ErrorKind::IsADirectory, "destination path is a directory")
                    .with_operation(Operation::Compose.into_static())
                    .with_context("service", srv.info().scheme())
                    .with_context("to", to),
            );
        }

        let capability = srv.capability();
        let args = OpCompose::from_options(&capability, opts)
            .map_err(|err| err.with_context("service", srv.info().scheme()))?;
        Composer::create(ctx, srv, to, args)
    }

    /// Copy a file from `from` to `to`.
    ///
    /// # Notes
    ///
    /// - `from` and `to` must be a file.
    /// - `to` will be overwritten if it exists.
    /// - If `from` and `to` are the same,  an `IsSameFile` error will occur.
    /// - `copy` is idempotent. For same `from` and `to` input, the result will be the same.
    ///
    /// # Examples
    ///
    /// ```
    /// # use opendal_core::Result;
    /// # use opendal_core::Operator;
    ///
    /// # async fn test(op: Operator) -> Result<()> {
    /// op.copy("path/to/file", "path/to/file2").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn copy(&self, from: &str, to: &str) -> Result<Metadata> {
        self.copy_options(from, to, options::CopyOptions::default())
            .await
    }

    /// Create a copier from `from` to `to`.
    pub async fn copier(&self, from: &str, to: &str) -> Result<Copier> {
        self.copier_options(from, to, options::CopyOptions::default())
            .await
    }

    /// Copy a file from `from` to `to` with additional options.
    ///
    /// # Notes
    ///
    /// - `from` and `to` must be a file.
    /// - Supplying metadata options requires `replace_metadata = true`.
    ///   Otherwise, the call returns [`ErrorKind::ConfigInvalid`].
    /// - A same-path copy requires `source_version` or `replace_metadata = true`.
    ///   Otherwise, the call returns [`ErrorKind::IsSameFile`].
    /// - `copy` is idempotent. For same `from` and `to` input, the result will be the same.
    ///
    /// # Options
    ///
    /// Visit [`options::CopyOptions`] for all available options.
    ///
    /// # Examples
    ///
    /// Copy a file only if the destination doesn't exist:
    ///
    /// ```
    /// # use opendal_core::Result;
    /// # use opendal_core::Operator;
    ///
    /// # async fn test(op: Operator) -> Result<()> {
    /// op.copy_with("path/to/file", "path/to/file2")
    ///     .if_not_exists(true)
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn copy_with(
        &self,
        from: &str,
        to: &str,
    ) -> FutureCopy<impl Future<Output = Result<Metadata>>> {
        let from = normalize_path(from);
        let to = normalize_path(to);

        OperatorFuture::new(
            self.context().clone(),
            self.service().clone(),
            from,
            (options::CopyOptions::default(), to),
            Self::copy_inner,
        )
    }

    /// Create a copier from `from` to `to` with additional options.
    pub fn copier_with(
        &self,
        from: &str,
        to: &str,
    ) -> FutureCopier<impl Future<Output = Result<Copier>>> {
        let from = normalize_path(from);
        let to = normalize_path(to);

        OperatorFuture::new(
            self.context().clone(),
            self.service().clone(),
            from,
            (options::CopyOptions::default(), to),
            Self::copier_inner,
        )
    }

    /// Copy a file from `from` to `to` with additional options.
    ///
    /// # Notes
    ///
    /// - `from` and `to` must be a file.
    /// - Supplying metadata options requires `replace_metadata = true`.
    ///   Otherwise, the call returns [`ErrorKind::ConfigInvalid`].
    /// - A same-path copy requires `source_version` or `replace_metadata = true`.
    ///   Otherwise, the call returns [`ErrorKind::IsSameFile`].
    /// - `copy` is idempotent. For same `from` and `to` input, the result will be the same.
    ///
    /// # Options
    ///
    /// Check [`options::CopyOptions`] for all available options.
    ///
    /// # Examples
    ///
    /// Copy a file only if the destination doesn't exist:
    ///
    /// ```
    /// # use opendal_core::Result;
    /// # use opendal_core::Operator;
    /// # use opendal_core::options::CopyOptions;
    ///
    /// # async fn test(op: Operator) -> Result<()> {
    /// let mut opts = CopyOptions::default();
    /// opts.if_not_exists = true;
    /// op.copy_options("path/to/file", "path/to/file2", opts).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn copy_options(
        &self,
        from: &str,
        to: &str,
        opts: impl Into<options::CopyOptions>,
    ) -> Result<Metadata> {
        let from = normalize_path(from);
        let to = normalize_path(to);
        let opts = opts.into();

        Self::copy_inner(
            self.context().clone(),
            self.service().clone(),
            from,
            (opts, to),
        )
        .await
    }

    /// Create a copier from `from` to `to` with additional options.
    pub async fn copier_options(
        &self,
        from: &str,
        to: &str,
        opts: impl Into<options::CopyOptions>,
    ) -> Result<Copier> {
        let from = normalize_path(from);
        let to = normalize_path(to);
        let opts = opts.into();

        Self::copier_inner(
            self.context().clone(),
            self.service().clone(),
            from,
            (opts, to),
        )
        .await
    }

    async fn copy_inner(
        ctx: OperationContext,
        srv: Servicer,
        from: String,
        (opts, to): (options::CopyOptions, String),
    ) -> Result<Metadata> {
        let mut copier = Self::create_copier(ctx, srv, from, to, opts, "Operator::copy")?;
        match copier.close().await {
            Ok(meta) => Ok(meta),
            Err(err) => {
                let _ = copier.abort().await;
                Err(err)
            }
        }
    }

    // Keep this async so it can be used as an `OperatorFuture` factory.
    #[allow(clippy::unused_async)]
    async fn copier_inner(
        ctx: OperationContext,
        srv: Servicer,
        from: String,
        (opts, to): (options::CopyOptions, String),
    ) -> Result<Copier> {
        Self::create_copier(ctx, srv, from, to, opts, "Operator::copier")
    }

    fn create_copier(
        ctx: OperationContext,
        srv: Servicer,
        from: String,
        to: String,
        opts: options::CopyOptions,
        operation: &'static str,
    ) -> Result<Copier> {
        if !validate_path(&from, EntryMode::FILE) {
            return Err(
                Error::new(ErrorKind::IsADirectory, "from path is a directory")
                    .with_operation(operation)
                    .with_context("service", srv.info().scheme())
                    .with_context("from", from),
            );
        }

        if !validate_path(&to, EntryMode::FILE) {
            return Err(
                Error::new(ErrorKind::IsADirectory, "to path is a directory")
                    .with_operation(operation)
                    .with_context("service", srv.info().scheme())
                    .with_context("to", to),
            );
        }

        OpCopy::validate_metadata_options(&opts).map_err(|err| {
            err.with_operation(operation)
                .with_context("service", srv.info().scheme())
                .with_context("from", &from)
                .with_context("to", &to)
        })?;
        if from == to && opts.source_version.is_none() && !opts.replace_metadata {
            return Err(
                Error::new(ErrorKind::IsSameFile, "from and to paths are same")
                    .with_operation(operation)
                    .with_context("service", srv.info().scheme())
                    .with_context("from", &from)
                    .with_context("to", &to),
            );
        }

        let capability = srv.capability();
        let args = OpCopy::from_options(&capability, opts)
            .map_err(|err| err.with_context("service", srv.info().scheme()))?;
        Copier::create(ctx, srv, &from, &to, args)
    }

    /// Rename a file from `from` to `to`.
    ///
    /// # Notes
    ///
    /// - `from` and `to` must be a file.
    /// - `to` will be overwritten if it exists.
    /// - If `from` and `to` are the same, an `IsSameFile` error will occur.
    ///
    /// # Examples
    ///
    /// ```
    /// # use opendal_core::Result;
    /// # use opendal_core::Operator;
    ///
    /// # async fn test(op: Operator) -> Result<()> {
    /// op.rename("path/to/file", "path/to/file2").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn rename(&self, from: &str, to: &str) -> Result<()> {
        self.rename_options(from, to, options::RenameOptions::default())
            .await
    }

    /// Rename a file from `from` to `to` with additional options.
    ///
    /// # Notes
    ///
    /// - `from` and `to` must be a file.
    /// - If `from` and `to` are the same, an `IsSameFile` error will occur.
    ///
    /// # Options
    ///
    /// Visit [`options::RenameOptions`] for all available options.
    ///
    /// # Examples
    ///
    /// ```
    /// use opendal_core::Operator;
    /// use opendal_core::Result;
    ///
    /// async fn rename_with_options(op: Operator) -> Result<()> {
    ///     op.rename_with("path/to/file", "path/to/file2")
    ///         .if_not_exists(true)
    ///         .await?;
    ///     Ok(())
    /// }
    /// ```
    pub fn rename_with(
        &self,
        from: &str,
        to: &str,
    ) -> FutureRename<impl Future<Output = Result<()>>> {
        let from = normalize_path(from);
        let to = normalize_path(to);

        OperatorFuture::new(
            self.context().clone(),
            self.service().clone(),
            from,
            (options::RenameOptions::default(), to),
            Self::rename_inner,
        )
    }

    /// Rename a file from `from` to `to` with additional options.
    ///
    /// # Options
    ///
    /// Visit [`options::RenameOptions`] for all available options.
    ///
    /// # Examples
    ///
    /// ```
    /// use opendal_core::options::RenameOptions;
    /// use opendal_core::Operator;
    /// use opendal_core::Result;
    ///
    /// async fn rename_with_test(op: Operator) -> Result<()> {
    ///     let mut opts = RenameOptions::default();
    ///     opts.if_not_exists = true;
    ///     op.rename_options("path/to/file", "path/to/file2", opts)
    ///         .await?;
    ///     Ok(())
    /// }
    /// ```
    pub async fn rename_options(
        &self,
        from: &str,
        to: &str,
        opts: impl Into<options::RenameOptions>,
    ) -> Result<()> {
        let from = normalize_path(from);
        let to = normalize_path(to);
        let opts = opts.into();

        Self::rename_inner(
            self.context().clone(),
            self.service().clone(),
            from,
            (opts, to),
        )
        .await
    }

    async fn rename_inner(
        ctx: OperationContext,
        srv: Servicer,
        from: String,
        (opts, to): (options::RenameOptions, String),
    ) -> Result<()> {
        if !validate_path(&from, EntryMode::FILE) {
            return Err(
                Error::new(ErrorKind::IsADirectory, "from path is a directory")
                    .with_operation(Operation::Rename)
                    .with_context("service", srv.info().scheme())
                    .with_context("from", from),
            );
        }

        if !validate_path(&to, EntryMode::FILE) {
            return Err(
                Error::new(ErrorKind::IsADirectory, "to path is a directory")
                    .with_operation(Operation::Rename)
                    .with_context("service", srv.info().scheme())
                    .with_context("to", to),
            );
        }

        if from == to {
            return Err(
                Error::new(ErrorKind::IsSameFile, "from and to paths are same")
                    .with_operation(Operation::Rename)
                    .with_context("service", srv.info().scheme())
                    .with_context("from", from)
                    .with_context("to", to),
            );
        }

        let args = OpRename::from_options(&srv.capability(), opts)
            .map_err(|err| err.with_context("service", srv.info().scheme()))?;
        srv.rename(&ctx, &from, &to, args).await?;

        Ok(())
    }

    /// Restore the given path from its latest deleted state.
    ///
    /// Calling `restore` on an already-live path succeeds. Calling it when no
    /// live object or recoverable deletion state exists returns
    /// [`ErrorKind::NotFound`].
    ///
    /// # Examples
    ///
    /// ```
    /// # use opendal_core::Operator;
    /// # use opendal_core::Result;
    /// # async fn test(op: Operator) -> Result<()> {
    /// op.restore("path/to/file").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn restore(&self, path: &str) -> Result<()> {
        self.restore_with(path).await
    }

    /// Restore the given path with additional options.
    ///
    /// # Examples
    ///
    /// Restore a specific version only if the path has not been recreated:
    ///
    /// ```
    /// # use opendal_core::Operator;
    /// # use opendal_core::Result;
    /// # async fn test(op: Operator, version: &str) -> Result<()> {
    /// op.restore_with("path/to/file")
    ///     .version(version)
    ///     .if_not_exists(true)
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn restore_with(&self, path: &str) -> FutureRestore<impl Future<Output = Result<()>>> {
        let path = normalize_path(path);

        OperatorFuture::new(
            self.context().clone(),
            self.service().clone(),
            path,
            options::RestoreOptions::default(),
            Self::restore_inner,
        )
    }

    /// Restore the given path with additional options.
    pub async fn restore_options(
        &self,
        path: &str,
        opts: impl Into<options::RestoreOptions>,
    ) -> Result<()> {
        let path = normalize_path(path);
        let opts = opts.into();

        Self::restore_inner(self.context().clone(), self.service().clone(), path, opts).await
    }

    async fn restore_inner(
        ctx: OperationContext,
        srv: Servicer,
        path: String,
        opts: options::RestoreOptions,
    ) -> Result<()> {
        if !validate_path(&path, EntryMode::FILE) {
            return Err(Error::new(ErrorKind::IsADirectory, "path is a directory")
                .with_operation(Operation::Restore)
                .with_context("service", srv.info().scheme())
                .with_context("path", path));
        }

        let args = OpRestore::from_options(&srv.capability(), opts).map_err(|err| {
            err.with_context("service", srv.info().scheme())
                .with_context("path", &path)
        })?;
        srv.restore(&ctx, &path, args).await?;
        Ok(())
    }

    /// Delete the given path.
    ///
    /// # Notes
    ///
    /// - Deleting a file that does not exist is a successful no-op.
    /// - On the `fs` service, deleting a symbolic link removes the link and
    ///   leaves its target intact. Use a path without a trailing `/` to delete
    ///   a dangling link.
    ///
    /// # Examples
    ///
    /// ```
    /// # use anyhow::Result;
    /// # use opendal_core::Operator;
    /// # async fn test(op: Operator) -> Result<()> {
    /// op.delete("test").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn delete(&self, path: &str) -> Result<()> {
        self.delete_with(path).await
    }

    /// Delete the given path with additional options.
    ///
    /// # Notes
    ///
    /// - Deleting a file that does not exist is a successful no-op, unless a
    ///   condition such as `if_match` fails first.
    /// - With recursion enabled, `"a"` removes the exact entry and the entire `"a/"` tree.
    ///   Pass `"a/"` to preserve a coexisting file `"a"`. Neither form deletes `"ab/"`.
    ///   Deleting `"/"` recursively clears the contents of the operator root.
    ///   Clearing the root requires [`crate::Capability::list`] and returns
    ///   [`ErrorKind::Unsupported`] for conditions or a version selector.
    ///   Without [`crate::Capability::delete_with_recursive`], recursion returns
    ///   [`ErrorKind::Unsupported`].
    ///
    /// # Options
    ///
    /// Visit [`options::DeleteOptions`] for all available options and the
    /// conditional delete contract.
    ///
    /// # Examples
    ///
    /// Delete a specific version of a file:
    ///
    /// ```
    /// # use opendal_core::Result;
    /// # use opendal_core::Operator;
    ///
    /// # async fn test(op: Operator, version: &str) -> Result<()> {
    /// op.delete_with("path/to/file").version(version).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// Recursively delete the `a/` directory:
    ///
    /// ```
    /// # use opendal_core::{Operator, Result};
    /// # async fn test(op: Operator) -> Result<()> {
    /// op.delete_with("a/").recursive(true).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn delete_with(&self, path: &str) -> FutureDelete<impl Future<Output = Result<()>>> {
        let path = normalize_path(path);

        OperatorFuture::new(
            self.context().clone(),
            self.service().clone(),
            path,
            options::DeleteOptions::default(),
            Self::delete_inner,
        )
    }

    /// Delete the given path with additional options.
    ///
    /// # Notes
    ///
    /// - Deleting a file that does not exist is a successful no-op, unless a
    ///   condition such as `if_match` fails first. Visit
    ///   [`options::DeleteOptions`] for the conditional delete contract.
    /// - With recursion enabled, `"a"` removes the exact entry and the entire `"a/"` tree.
    ///   Pass `"a/"` to preserve a coexisting file `"a"`. Neither form deletes `"ab/"`.
    ///   Deleting `"/"` recursively clears the contents of the operator root.
    ///   Clearing the root requires [`crate::Capability::list`] and returns
    ///   [`ErrorKind::Unsupported`] for conditions or a version selector.
    ///   Without [`crate::Capability::delete_with_recursive`], recursion returns
    ///   [`ErrorKind::Unsupported`].
    ///
    /// # Examples
    ///
    /// Delete a specific version of a file:
    ///
    /// ```
    /// # use opendal_core::Result;
    /// # use opendal_core::Operator;
    /// use opendal_core::options;
    ///
    /// # async fn test(op: Operator, version: &str) -> Result<()> {
    /// let mut options = options::DeleteOptions::default();
    /// options.version = Some(version.to_string());
    /// op.delete_options("path/to/file", options).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn delete_options(&self, path: &str, opts: options::DeleteOptions) -> Result<()> {
        let path = normalize_path(path);
        Self::delete_inner(self.context().clone(), self.service().clone(), path, opts).await
    }

    async fn delete_inner(
        ctx: OperationContext,
        srv: Servicer,
        path: String,
        opts: options::DeleteOptions,
    ) -> Result<()> {
        let mut deleter = Deleter::create(ctx, srv)?;
        deleter.delete((path, opts)).await?;
        deleter.close().await?;
        Ok(())
    }

    /// Delete an infallible iterator of paths.
    ///
    /// Also see:
    ///
    /// - [`Operator::delete_try_iter`]: delete a fallible iterator of paths.
    /// - `Operator::delete_stream` (with `futures`): delete an infallible stream of paths.
    /// - `Operator::delete_try_stream` (with `futures`): delete a fallible stream of paths.
    pub async fn delete_iter<I, D>(&self, iter: I) -> Result<()>
    where
        I: IntoIterator<Item = D>,
        D: IntoDeleteInput,
    {
        let mut deleter = self.deleter().await?;
        deleter.delete_iter(iter).await?;
        deleter.close().await?;
        Ok(())
    }

    /// Delete a fallible iterator of paths.
    ///
    /// Also see:
    ///
    /// - [`Operator::delete_iter`]: delete an infallible iterator of paths.
    /// - `Operator::delete_stream` (with `futures`): delete an infallible stream of paths.
    /// - `Operator::delete_try_stream` (with `futures`): delete a fallible stream of paths.
    pub async fn delete_try_iter<I, D>(&self, try_iter: I) -> Result<()>
    where
        I: IntoIterator<Item = Result<D>>,
        D: IntoDeleteInput,
    {
        let mut deleter = self.deleter().await?;
        deleter.delete_try_iter(try_iter).await?;
        deleter.close().await?;
        Ok(())
    }

    /// Delete an infallible stream of paths.
    ///
    /// Also see:
    ///
    /// - [`Operator::delete_iter`]: delete an infallible iterator of paths.
    /// - [`Operator::delete_try_iter`]: delete a fallible iterator of paths.
    /// - `Operator::delete_try_stream` (with `futures`): delete a fallible stream of paths.
    #[cfg(feature = "futures")]
    pub async fn delete_stream<S, D>(&self, stream: S) -> Result<()>
    where
        S: Stream<Item = D>,
        D: IntoDeleteInput,
    {
        let mut deleter = self.deleter().await?;
        deleter.delete_stream(stream).await?;
        deleter.close().await?;
        Ok(())
    }

    /// Delete a fallible stream of paths.
    ///
    /// Also see:
    ///
    /// - [`Operator::delete_iter`]: delete an infallible iterator of paths.
    /// - [`Operator::delete_try_iter`]: delete a fallible iterator of paths.
    /// - `Operator::delete_stream` (with `futures`): delete an infallible stream of paths.
    #[cfg(feature = "futures")]
    pub async fn delete_try_stream<S, D>(&self, try_stream: S) -> Result<()>
    where
        S: Stream<Item = Result<D>>,
        D: IntoDeleteInput,
    {
        let mut deleter = self.deleter().await?;
        deleter.delete_try_stream(try_stream).await?;
        deleter.close().await?;
        Ok(())
    }

    /// Create a [`Deleter`] to continuously remove content from storage.
    ///
    /// It leverages batch deletion capabilities provided by storage services for efficient removal.
    ///
    /// Users can have more control over the deletion process by using [`Deleter`] directly.
    // Keep this async to preserve the public API.
    #[allow(clippy::unused_async)]
    pub async fn deleter(&self) -> Result<Deleter> {
        self.deleter_options(options::DeleterOptions::default())
            .await
    }

    /// Create a [`Deleter`] with extra options.
    ///
    /// Refer to [`Self::deleter_with`] and [`options::DeleterOptions`] for
    /// details on each option.
    // Keep this async to match the other `*_options` methods.
    #[allow(clippy::unused_async)]
    pub async fn deleter_options(&self, opts: options::DeleterOptions) -> Result<Deleter> {
        Self::deleter_inner(
            self.context().clone(),
            self.service().clone(),
            String::new(),
            opts,
        )
        .await
    }

    /// Create a [`Deleter`] with a configurable concurrency limit.
    ///
    /// The default limit of one preserves [`Self::deleter`] behavior. Higher
    /// limits require an executor that can run background tasks on the active
    /// runtime. Use the OpenDAL facade's default executor or supply one through
    /// [`Self::with_context`]. Operations that dispatch work return an error if
    /// the executor is missing or rejects a task.
    ///
    /// A one-shot service can process one entry per task. A batch service accumulates a full batch
    /// before dispatching a task, and [`Deleter::close`] submits any remaining
    /// entries. A recursive delete uses one task for the entire entry, including
    /// any deletion work expanded by the service stack. Concurrent tasks may
    /// complete in any order, including tasks that contain the same path.
    ///
    /// ```
    /// # use opendal_core::{Operator, Result};
    /// # async fn example(op: Operator) -> Result<()> {
    /// let mut deleter = op.deleter_with().concurrent(4).await?;
    /// deleter.delete_iter(["path/a", "path/b"]).await?;
    /// deleter.close().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn deleter_with(&self) -> FutureDeleter<impl Future<Output = Result<Deleter>>> {
        OperatorFuture::new(
            self.context().clone(),
            self.service().clone(),
            String::new(),
            options::DeleterOptions::default(),
            Self::deleter_inner,
        )
    }

    // Keep this async so it can be used as an `OperatorFuture` factory.
    #[allow(clippy::unused_async)]
    async fn deleter_inner(
        ctx: OperationContext,
        srv: Servicer,
        _path: String,
        opts: options::DeleterOptions,
    ) -> Result<Deleter> {
        Deleter::create_with(ctx, srv, opts.concurrent.max(1))
    }

    /// List entries whose paths start with the given prefix `path`.
    ///
    /// # Semantics
    ///
    /// - Listing is **prefix-based**. It does not require the parent directory to exist.
    /// - If `path` itself exists (file or dir), it will be returned as an entry in addition to any prefixed children.
    /// - If `path` is absent but deeper objects exist (e.g. `path/child`), the list succeeds and returns those prefixed entries instead of an error.
    ///
    /// Listing may require an extra `stat` for each non-deleted entry with
    /// mode [`EntryMode::Unknown`], even with a glob filter. If `stat` returns
    /// `NotFound` or an unknown mode, the entry stays unchanged. Other errors
    /// fail the listing. See [`Lister`] for metadata completion details.
    ///
    /// ## Streaming List
    ///
    /// This function materializes the entire list into memory. For large listings, prefer [`Operator::lister`] to stream entries.
    ///
    /// # Examples
    ///
    /// This example will list all entries under the dir `path/to/dir/`.
    ///
    /// ```
    /// # use anyhow::Result;
    /// use opendal_core::EntryMode;
    /// use opendal_core::Operator;
    /// # async fn test(op: Operator) -> Result<()> {
    /// let mut entries = op.list("path/to/dir/").await?;
    /// for entry in entries {
    ///     match entry.metadata().mode() {
    ///         EntryMode::FILE => {
    ///             println!("Handling file")
    ///         }
    ///         EntryMode::DIR => {
    ///             println!("Handling dir {}", entry.path())
    ///         }
    ///         EntryMode::Unknown => continue,
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn list(&self, path: &str) -> Result<Vec<Entry>> {
        self.list_with(path).await
    }

    /// List entries whose paths start with the given prefix `path` with additional options.
    ///
    /// # Semantics
    ///
    /// Inherits the prefix semantics described in [`Operator::list`]: returns `path` itself if it exists and tolerates missing parents when prefixed objects exist.
    ///
    /// As with [`Operator::list`], metadata completion can add per-entry I/O
    /// even when a glob filters the listing.
    ///
    /// ## Streaming List
    ///
    /// This function materializes the entire list into memory. For large listings, prefer [`Operator::lister`] to stream entries.
    ///
    /// ## Options
    ///
    /// See [`options::ListOptions`] for the full set. Common knobs:
    /// - Traversal: `recursive` toggles recursive listing under the prefix. A `glob` pattern filters entries and determines how deeply to traverse.
    /// - Pagination: `limit` hints at page size. Use `start_after` for a key or `resume_token` for a saved checkpoint.
    /// - Versioning: `versions` / `deleted` ask versioned backends to return extra entries.
    ///
    /// # Examples
    ///
    /// This example will list all entries recursively under the prefix `path/to/prefix`.
    ///
    /// ```
    /// # use anyhow::Result;
    /// use opendal_core::EntryMode;
    /// use opendal_core::Operator;
    /// # async fn test(op: Operator) -> Result<()> {
    /// let mut entries = op.list_with("path/to/prefix").recursive(true).await?;
    /// for entry in entries {
    ///     match entry.metadata().mode() {
    ///         EntryMode::FILE => {
    ///             println!("Handling file")
    ///         }
    ///         EntryMode::DIR => {
    ///             println!("Handling dir like start a new list via meta.path()")
    ///         }
    ///         EntryMode::Unknown => continue,
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn list_with(&self, path: &str) -> FutureList<impl Future<Output = Result<Vec<Entry>>>> {
        let path = normalize_path(path);

        OperatorFuture::new(
            self.context().clone(),
            self.service().clone(),
            path,
            options::ListOptions::default(),
            Self::list_inner,
        )
    }

    /// List entries whose paths start with the given prefix `path` using explicit options.
    ///
    /// # Semantics
    ///
    /// Same prefix behavior as [`Operator::list`]: returns `path` itself if present and tolerates missing parents when prefixed objects exist.
    ///
    /// # Options
    ///
    /// Accepts [`options::ListOptions`] (see field docs for meaning).
    ///
    /// ## Streaming List
    ///
    /// Materializes the entire list; use [`Operator::lister`] to stream large result sets.
    ///
    /// # Examples
    ///
    /// This example will list all entries recursively under the prefix `path/to/prefix`.
    ///
    /// ```
    /// # use anyhow::Result;
    /// use opendal_core::options;
    /// use opendal_core::EntryMode;
    /// use opendal_core::Operator;
    /// # async fn test(op: Operator) -> Result<()> {
    /// let mut options = options::ListOptions::default();
    /// options.recursive = true;
    /// let mut entries = op.list_options("path/to/prefix", options).await?;
    /// for entry in entries {
    ///     match entry.metadata().mode() {
    ///         EntryMode::FILE => {
    ///             println!("Handling file")
    ///         }
    ///         EntryMode::DIR => {
    ///             println!("Handling dir like start a new list via meta.path()")
    ///         }
    ///         EntryMode::Unknown => continue,
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn list_options(&self, path: &str, opts: options::ListOptions) -> Result<Vec<Entry>> {
        let path = normalize_path(path);
        Self::list_inner(self.context().clone(), self.service().clone(), path, opts).await
    }

    #[inline]
    async fn list_inner(
        ctx: OperationContext,
        srv: Servicer,
        path: String,
        opts: options::ListOptions,
    ) -> Result<Vec<Entry>> {
        let mut lister = Self::lister_inner(ctx, srv, path, opts).await?;
        let mut entries = Vec::new();
        while let Some(entry) = lister.next().await? {
            entries.push(entry);
        }
        Ok(entries)
    }

    /// Create a streaming lister for entries whose paths start with the given prefix `path`.
    ///
    /// # Semantics
    ///
    /// Shares the same prefix semantics as [`Operator::list`]: the parent directory is not required to exist; the entry for `path` is yielded if present; missing parents with deeper objects are accepted.
    ///
    /// As it streams entries, [`Lister`] may issue a `stat` for each non-deleted
    /// entry with mode [`EntryMode::Unknown`]. A completion error other than
    /// `NotFound` ends the stream.
    ///
    /// # Options
    ///
    /// Use [`Operator::lister_with`] for glob filtering, pagination, and versioning.
    ///
    /// # Examples
    ///
    /// ```
    /// # use anyhow::Result;
    /// use opendal_core::EntryMode;
    /// use opendal_core::Operator;
    /// # async fn test(op: Operator) -> Result<()> {
    /// let mut ds = op.lister("path/to/dir/").await?;
    /// while let Some(mut de) = ds.next().await? {
    ///     match de.metadata().mode() {
    ///         EntryMode::FILE => {
    ///             println!("Handling file")
    ///         }
    ///         EntryMode::DIR => {
    ///             println!("Handling dir like start a new list via meta.path()")
    ///         }
    ///         EntryMode::Unknown => continue,
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn lister(&self, path: &str) -> Result<Lister> {
        self.lister_with(path).await
    }

    /// Create a new lister to list entries that start with the given prefix `path` using additional options.
    ///
    /// # Options
    ///
    /// See [`options::ListOptions`] for traversal, pagination, and versioning.
    /// A supporting lister can save its position with [`Lister::resume_token`].
    /// Resume with the same path and options, replacing any `start_after` with
    /// the saved token.
    /// As with [`Operator::lister`], metadata completion can add per-entry I/O.
    ///
    /// # Examples
    ///
    /// ## List all files recursively
    ///
    /// ```
    /// # use anyhow::Result;
    /// use opendal_core::EntryMode;
    /// use opendal_core::Operator;
    /// # async fn test(op: Operator) -> Result<()> {
    /// let mut lister = op.lister_with("path/to/dir/").recursive(true).await?;
    /// while let Some(mut entry) = lister.next().await? {
    ///     match entry.metadata().mode() {
    ///         EntryMode::FILE => {
    ///             println!("Handling file {}", entry.path())
    ///         }
    ///         EntryMode::DIR => {
    ///             println!("Handling dir {}", entry.path())
    ///         }
    ///         EntryMode::Unknown => continue,
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn lister_with(&self, path: &str) -> FutureLister<impl Future<Output = Result<Lister>>> {
        let path = normalize_path(path);

        OperatorFuture::new(
            self.context().clone(),
            self.service().clone(),
            path,
            options::ListOptions::default(),
            Self::lister_inner,
        )
    }

    /// Create a new lister to list entries that start with the given prefix `path` using additional options.
    ///
    /// # Semantics
    ///
    /// Inherits the prefix behavior of [`Operator::lister_with`].
    ///
    /// # Options
    ///
    /// Uses [`options::ListOptions`] to control traversal, pagination, and versioning.
    ///
    /// # Examples
    ///
    /// ## List all files recursively
    ///
    /// ```
    /// # use anyhow::Result;
    /// use opendal_core::options;
    /// use opendal_core::EntryMode;
    /// use opendal_core::Operator;
    /// # async fn test(op: Operator) -> Result<()> {
    /// let mut options = options::ListOptions::default();
    /// options.recursive = true;
    /// let mut lister = op.lister_options("path/to/dir/", options).await?;
    /// while let Some(mut entry) = lister.next().await? {
    ///     match entry.metadata().mode() {
    ///         EntryMode::FILE => {
    ///             println!("Handling file {}", entry.path())
    ///         }
    ///         EntryMode::DIR => {
    ///             println!("Handling dir {}", entry.path())
    ///         }
    ///         EntryMode::Unknown => continue,
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn lister_options(&self, path: &str, opts: options::ListOptions) -> Result<Lister> {
        let path = normalize_path(path);
        Self::lister_inner(self.context().clone(), self.service().clone(), path, opts).await
    }

    // Keep this async so it can be used as an `OperatorFuture` factory.
    #[allow(clippy::unused_async)]
    #[inline]
    async fn lister_inner(
        ctx: OperationContext,
        srv: Servicer,
        path: String,
        opts: options::ListOptions,
    ) -> Result<Lister> {
        let capability = srv.capability();
        let args = OpList::from_options(&capability, opts)
            .map_err(|err| err.with_context("service", srv.info().scheme()))?;
        let lister = srv.list(&ctx, &path, args)?;
        Ok(Lister::new(lister, capability.list_with_resume_token()))
    }
}

/// Operator presign API.
impl Operator {
    /// Presign an operation for stat(head).
    ///
    /// # Example
    ///
    /// ```
    /// use anyhow::Result;
    /// use opendal_core::Operator;
    /// use std::time::Duration;
    ///
    /// async fn test(op: Operator) -> Result<()> {
    ///     let signed_req = op.presign_stat("test",Duration::from_secs(3600)).await?;
    ///     let req: http::Request<()> = signed_req.into();
    ///
    /// #    Ok(())
    /// # }
    /// ```
    pub async fn presign_stat(&self, path: &str, expire: Duration) -> Result<PresignedRequest> {
        self.presign_stat_with(path, expire).await
    }

    /// Presign a stat request with [`options::StatOptions`].
    ///
    /// Returns [`ErrorKind::Unsupported`] if the service lacks [`Capability::presign_stat`]
    /// or cannot presign the requested version or conditions. Send the returned
    /// headers with the request so the service can evaluate the conditions.
    ///
    /// # Example
    ///
    /// ```
    /// # use opendal_core::{Operator, Result};
    /// # use std::time::Duration;
    /// # async fn test(op: Operator) -> Result<()> {
    /// let request = op
    ///     .presign_stat_with("file", Duration::from_secs(60))
    ///     .version("v1")
    ///     .checksum(true)
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn presign_stat_with(
        &self,
        path: &str,
        expire: Duration,
    ) -> FuturePresignStat<impl Future<Output = Result<PresignedRequest>>> {
        let path = normalize_path(path);

        OperatorFuture::new(
            self.context().clone(),
            self.service().clone(),
            path,
            (options::StatOptions::default(), expire),
            Self::presign_stat_inner,
        )
    }

    /// Presign an operation for stat(head) with additional options.
    ///
    /// # Options
    ///
    /// Visit [`options::StatOptions`] for all available options.
    ///
    /// # Example
    ///
    /// ```
    /// use anyhow::Result;
    /// use opendal_core::Operator;
    /// use opendal_core::options;
    /// use std::time::Duration;
    ///
    /// async fn test(op: Operator) -> Result<()> {
    ///     let mut options = options::StatOptions::default();
    ///     options.if_match = Some("<etag>".to_string());
    ///     let signed_req = op
    ///         .presign_stat_options("test", Duration::from_secs(3600), options)
    ///         .await?;
    ///     let req: http::Request<()> = signed_req.into();
    ///
    /// #    Ok(())
    /// # }
    /// ```
    pub async fn presign_stat_options(
        &self,
        path: &str,
        expire: Duration,
        opts: options::StatOptions,
    ) -> Result<PresignedRequest> {
        let path = normalize_path(path);
        Self::presign_stat_inner(
            self.context().clone(),
            self.service().clone(),
            path,
            (opts, expire),
        )
        .await
    }

    #[inline]
    async fn presign_stat_inner(
        ctx: OperationContext,
        srv: Servicer,
        path: String,
        (opts, expire): (options::StatOptions, Duration),
    ) -> Result<PresignedRequest> {
        let op = OpPresign::from_stat(&srv.capability(), opts, expire)
            .map_err(|err| err.with_context("service", srv.info().scheme()))?;
        let rp = srv.presign(&ctx, &path, op).await?;
        Ok(rp.into_presigned_request())
    }

    /// Presign an operation for read.
    ///
    /// # Notes
    ///
    /// ## Extra Options
    ///
    /// `presign_read` is a wrapper of [`Self::presign_read_with`] without any options. To use
    /// extra options like `override_content_disposition`, please use [`Self::presign_read_with`] or
    /// [`Self::presign_read_options] instead.
    ///
    /// # Example
    ///
    /// ```
    /// use anyhow::Result;
    /// use opendal_core::Operator;
    /// use std::time::Duration;
    ///
    /// async fn test(op: Operator) -> Result<()> {
    ///     let signed_req = op.presign_read("test.txt", Duration::from_secs(3600)).await?;
    /// #    Ok(())
    /// # }
    /// ```
    ///
    /// - `signed_req.method()`: `GET`
    /// - `signed_req.uri()`: `https://s3.amazonaws.com/examplebucket/test.txt?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=access_key_id/20130721/us-east-1/s3/aws4_request&X-Amz-Date=20130721T201207Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host&X-Amz-Signature=<signature-value>`
    /// - `signed_req.header()`: `{ "host": "s3.amazonaws.com" }`
    ///
    /// We can download this file via `curl` or other tools without credentials:
    ///
    /// ```shell
    /// curl "https://s3.amazonaws.com/examplebucket/test.txt?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=access_key_id/20130721/us-east-1/s3/aws4_request&X-Amz-Date=20130721T201207Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host&X-Amz-Signature=<signature-value>" -o /tmp/test.txt
    /// ```
    pub async fn presign_read(&self, path: &str, expire: Duration) -> Result<PresignedRequest> {
        self.presign_read_with(path, expire).await
    }

    /// Presign an operation for read with extra options.
    ///
    /// # Options
    ///
    /// Visit [`options::ReadOptions`] for all available options.
    ///
    /// # Example
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use anyhow::Result;
    /// use opendal_core::Operator;
    ///
    /// async fn test(op: Operator) -> Result<()> {
    ///     let signed_req = op
    ///         .presign_read_with("test.txt", Duration::from_secs(3600))
    ///         .override_content_type("text/plain")
    ///         .await?;
    ///     Ok(())
    /// }
    /// ```
    pub fn presign_read_with(
        &self,
        path: &str,
        expire: Duration,
    ) -> FuturePresignRead<impl Future<Output = Result<PresignedRequest>>> {
        let path = normalize_path(path);

        OperatorFuture::new(
            self.context().clone(),
            self.service().clone(),
            path,
            (options::ReadOptions::default(), expire),
            Self::presign_read_inner,
        )
    }

    /// Presign an operation for read with additional options.
    ///
    /// # Options
    ///
    /// Visit [`options::ReadOptions`] for all available options.
    ///
    /// # Example
    ///
    /// ```
    /// use anyhow::Result;
    /// use opendal_core::Operator;
    /// use opendal_core::options;
    /// use std::time::Duration;
    ///
    /// async fn test(op: Operator) -> Result<()> {
    ///     let mut options = options::ReadOptions::default();
    ///     options.override_content_disposition = Some("attachment; filename=\"othertext.txt\"".to_string());
    ///     let signed_req = op
    ///         .presign_read_options("file", Duration::from_secs(3600), options)
    ///         .await?;
    ///     let req: http::Request<()> = signed_req.into();
    ///
    /// #    Ok(())
    /// # }
    /// ```
    pub async fn presign_read_options(
        &self,
        path: &str,
        expire: Duration,
        opts: options::ReadOptions,
    ) -> Result<PresignedRequest> {
        let path = normalize_path(path);
        Self::presign_read_inner(
            self.context().clone(),
            self.service().clone(),
            path,
            (opts, expire),
        )
        .await
    }

    #[inline]
    async fn presign_read_inner(
        ctx: OperationContext,
        srv: Servicer,
        path: String,
        (opts, expire): (options::ReadOptions, Duration),
    ) -> Result<PresignedRequest> {
        let op = OpPresign::from_read(&srv.capability(), opts, expire)
            .map_err(|err| err.with_context("service", srv.info().scheme()))?;
        let rp = srv.presign(&ctx, &path, op).await?;
        Ok(rp.into_presigned_request())
    }

    /// Presign an operation for write.
    ///
    /// # Notes
    ///
    /// ## Extra Options
    ///
    /// `presign_write` is a wrapper of [`Self::presign_write_with`] without any options. To use
    /// extra options like `content_type`, please use [`Self::presign_write_with`] or
    /// [`Self::presign_write_options`] instead.
    ///
    /// # Example
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use anyhow::Result;
    /// use opendal_core::Operator;
    ///
    /// async fn test(op: Operator) -> Result<()> {
    ///     let signed_req = op
    ///         .presign_write("test.txt", Duration::from_secs(3600))
    ///         .await?;
    ///     Ok(())
    /// }
    /// ```
    ///
    /// - `signed_req.method()`: `PUT`
    /// - `signed_req.uri()`: `https://s3.amazonaws.com/examplebucket/test.txt?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=access_key_id/20130721/us-east-1/s3/aws4_request&X-Amz-Date=20130721T201207Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host&X-Amz-Signature=<signature-value>`
    /// - `signed_req.header()`: `{ "host": "s3.amazonaws.com" }`
    ///
    /// We can upload file as this file via `curl` or other tools without credential:
    ///
    /// ```shell
    /// curl -X PUT "https://s3.amazonaws.com/examplebucket/test.txt?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=access_key_id/20130721/us-east-1/s3/aws4_request&X-Amz-Date=20130721T201207Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host&X-Amz-Signature=<signature-value>" -d "Hello, World!"
    /// ```
    pub async fn presign_write(&self, path: &str, expire: Duration) -> Result<PresignedRequest> {
        self.presign_write_with(path, expire).await
    }

    /// Presign an operation for write with extra options.
    ///
    /// # Options
    ///
    /// Visit [`options::WriteOptions`] for all available options.
    ///
    /// # Example
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use anyhow::Result;
    /// use opendal_core::Operator;
    ///
    /// async fn test(op: Operator) -> Result<()> {
    ///     let signed_req = op
    ///         .presign_write_with("test", Duration::from_secs(3600))
    ///         .cache_control("no-store")
    ///         .await?;
    ///     let req: http::Request<()> = signed_req.into();
    ///
    ///     Ok(())
    /// }
    /// ```
    pub fn presign_write_with(
        &self,
        path: &str,
        expire: Duration,
    ) -> FuturePresignWrite<impl Future<Output = Result<PresignedRequest>>> {
        let path = normalize_path(path);

        OperatorFuture::new(
            self.context().clone(),
            self.service().clone(),
            path,
            (options::WriteOptions::default(), expire),
            Self::presign_write_inner,
        )
    }

    /// Presign a write with additional options.
    ///
    /// Presigned writes reject [`options::WriteOptions::resume_token`] with
    /// [`ErrorKind::Unsupported`].
    ///
    /// # Example
    ///
    /// ```
    /// use anyhow::Result;
    /// use opendal_core::Operator;
    /// use opendal_core::options;
    /// use std::time::Duration;
    ///
    /// async fn test(op: Operator) -> Result<()> {
    ///     let mut options = options::WriteOptions::default();
    ///     options.content_type = Some("application/json".to_string());
    ///     options.cache_control = Some("max-age=3600".to_string());
    ///     options.if_not_exists = true;
    ///     let signed_req = op
    ///         .presign_write_options("file", Duration::from_secs(3600), options)
    ///         .await?;
    ///     let req: http::Request<()> = signed_req.into();
    ///
    /// #    Ok(())
    /// # }
    /// ```
    pub async fn presign_write_options(
        &self,
        path: &str,
        expire: Duration,
        opts: options::WriteOptions,
    ) -> Result<PresignedRequest> {
        let path = normalize_path(path);
        Self::presign_write_inner(
            self.context().clone(),
            self.service().clone(),
            path,
            (opts, expire),
        )
        .await
    }

    #[inline]
    async fn presign_write_inner(
        ctx: OperationContext,
        srv: Servicer,
        path: String,
        (opts, expire): (options::WriteOptions, Duration),
    ) -> Result<PresignedRequest> {
        let op = OpPresign::from_write(&srv.capability(), opts, expire)
            .map_err(|err| err.with_context("service", srv.info().scheme()))?;
        let rp = srv.presign(&ctx, &path, op).await?;
        Ok(rp.into_presigned_request())
    }

    /// Presign an operation for delete.
    ///
    /// # Notes
    ///
    /// ## Extra Options
    ///
    /// `presign_delete` is a wrapper of [`Self::presign_delete_with`] without any options.
    ///
    /// # Example
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use anyhow::Result;
    /// use opendal_core::Operator;
    ///
    /// async fn test(op: Operator) -> Result<()> {
    ///     let signed_req = op
    ///         .presign_delete("test.txt", Duration::from_secs(3600))
    ///         .await?;
    ///     Ok(())
    /// }
    /// ```
    ///
    /// - `signed_req.method()`: `DELETE`
    /// - `signed_req.uri()`: `https://s3.amazonaws.com/examplebucket/test.txt?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=access_key_id/20130721/us-east-1/s3/aws4_request&X-Amz-Date=20130721T201207Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host&X-Amz-Signature=<signature-value>`
    /// - `signed_req.header()`: `{ "host": "s3.amazonaws.com" }`
    ///
    /// We can delete file as this file via `curl` or other tools without credential:
    ///
    /// ```shell
    /// curl -X DELETE "https://s3.amazonaws.com/examplebucket/test.txt?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=access_key_id/20130721/us-east-1/s3/aws4_request&X-Amz-Date=20130721T201207Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host&X-Amz-Signature=<signature-value>"
    /// ```
    pub async fn presign_delete(&self, path: &str, expire: Duration) -> Result<PresignedRequest> {
        self.presign_delete_with(path, expire).await
    }

    /// Presign a single-file delete with version or conditional options.
    ///
    /// Returns [`ErrorKind::Unsupported`] if the service lacks [`Capability::presign_delete`]
    /// or cannot presign the requested version or conditions. Send the returned
    /// headers with the request so the service can evaluate the conditions.
    pub fn presign_delete_with(
        &self,
        path: &str,
        expire: Duration,
    ) -> FuturePresignDelete<impl Future<Output = Result<PresignedRequest>>> {
        let path = normalize_path(path);

        OperatorFuture::new(
            self.context().clone(),
            self.service().clone(),
            path,
            (options::DeleteOptions::default(), expire),
            Self::presign_delete_inner,
        )
    }

    /// Presign an operation for delete with additional options.
    ///
    /// # Options
    ///
    /// See [`options::DeleteOptions`] for version and conditional options.
    /// Presigning a recursive delete returns [`ErrorKind::Unsupported`].
    ///
    /// # Example
    ///
    /// ```
    /// use anyhow::Result;
    /// use opendal_core::Operator;
    /// use opendal_core::options;
    /// use std::time::Duration;
    ///
    /// async fn test(op: Operator) -> Result<()> {
    ///     let signed_req = op
    ///         .presign_delete_options("path/to/file", Duration::from_secs(3600), options::DeleteOptions::default())
    ///         .await?;
    ///     let req: http::Request<()> = signed_req.into();
    ///
    /// #    Ok(())
    /// # }
    /// ```
    pub async fn presign_delete_options(
        &self,
        path: &str,
        expire: Duration,
        opts: options::DeleteOptions,
    ) -> Result<PresignedRequest> {
        let path = normalize_path(path);
        Self::presign_delete_inner(
            self.context().clone(),
            self.service().clone(),
            path,
            (opts, expire),
        )
        .await
    }

    #[inline]
    async fn presign_delete_inner(
        ctx: OperationContext,
        srv: Servicer,
        path: String,
        (opts, expire): (options::DeleteOptions, Duration),
    ) -> Result<PresignedRequest> {
        let op = OpPresign::from_delete(&srv.capability(), opts, expire)
            .map_err(|err| err.with_context("service", srv.info().scheme()))?;
        let rp = srv.presign(&ctx, &path, op).await?;
        Ok(rp.into_presigned_request())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_read_limit_rejects_chunk_and_concurrency() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        let err = op.read_with("missing").limit(0).chunk(2).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        let err = op
            .read_with("missing")
            .concurrent(2)
            .limit(2)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

        op.write("file", "data").await?;
        let buf = op.read_with("file").limit(2).concurrent(1).await?;
        assert_eq!(buf.to_bytes(), "da");
        Ok(())
    }

    #[tokio::test]
    async fn test_read_limit_accepts_zero_chunk() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        op.write("file", "data").await?;

        let buf = op.read_with("file").limit(2).chunk(0).await?;
        assert_eq!(buf.to_bytes(), "da");

        let buf = op
            .read_options(
                "file",
                options::ReadOptions {
                    limit: Some(2),
                    chunk: Some(0),
                    ..Default::default()
                },
            )
            .await?;
        assert_eq!(buf.to_bytes(), "da");
        Ok(())
    }

    #[tokio::test]
    async fn test_empty_limited_read_validates_conditions() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        assert!(!op.info().capability().read_with_if_match());

        let err = op
            .read_with("missing")
            .if_match("\"e\"")
            .limit(0)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported);
        let err = op
            .read_with("missing")
            .if_match("\"e\"")
            .range(1..1)
            .limit(5)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported);

        assert!(op.read_with("missing").limit(0).await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn test_limited_read_at_max_offset() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        op.write("file", "data").await?;

        let err = op
            .read_with("file")
            .range(u64::MAX..)
            .limit(1)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied);
        assert!(
            op.read_with("file")
                .range(u64::MAX..)
                .limit(0)
                .await?
                .is_empty()
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_limited_suffix_of_empty_file() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        op.write("empty", Buffer::new()).await?;

        let buf = op
            .read_with("empty")
            .range(BytesRange::suffix(4))
            .limit(2)
            .await?;
        assert!(buf.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn test_presign_read_rejects_limit() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        for limit in [0, 2] {
            let result = op
                .presign_read_options(
                    "file",
                    Duration::from_secs(60),
                    options::ReadOptions {
                        limit: Some(limit),
                        ..Default::default()
                    },
                )
                .await;
            assert_eq!(result.unwrap_err().kind(), ErrorKind::ConfigInvalid);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_bounded_read_requires_full_length() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        op.write("file", "data").await?;
        let err = op.read_with("file").range(2..6).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert_eq!(err.message(), "reader got too little data");
        Ok(())
    }

    #[derive(Debug)]
    struct AbortRecordingService {
        fail_on_write: Option<usize>,
        fail_on_close: bool,
        fail_on_abort: bool,
        write_calls: Arc<std::sync::atomic::AtomicUsize>,
        abort_calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    struct AbortRecordingWriter {
        fail_on_write: Option<usize>,
        fail_on_close: bool,
        fail_on_abort: bool,
        write_calls: Arc<std::sync::atomic::AtomicUsize>,
        abort_calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl oio::Write for AbortRecordingWriter {
        async fn write(&mut self, _: Buffer) -> Result<()> {
            let attempt = self
                .write_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                + 1;
            if self.fail_on_write == Some(attempt) {
                return Err(Error::new(ErrorKind::Unexpected, "injected write failure"));
            }
            Ok(())
        }

        async fn close(&mut self) -> Result<Metadata> {
            if self.fail_on_close {
                return Err(Error::new(
                    ErrorKind::ConditionNotMatch,
                    "injected close failure",
                ));
            }
            Ok(MetadataBuilder::unknown().build())
        }

        async fn abort(&mut self) -> Result<()> {
            self.abort_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if self.fail_on_abort {
                return Err(Error::new(ErrorKind::Unexpected, "injected abort failure"));
            }
            Ok(())
        }
    }

    impl Service for AbortRecordingService {
        type Reader = ();
        type Writer = AbortRecordingWriter;
        type Lister = ();
        type Deleter = ();
        type Copier = ();
        type Composer = ();

        fn info(&self) -> ServiceInfo {
            ServiceInfo::new("mock", "/", "abort-recording")
        }

        fn capability(&self) -> Capability {
            Capability::new()
                .with_write(true)
                .with_write_can_multi(true)
                .with_write_can_empty(true)
        }

        fn hints(&self) -> Hints {
            Hints::new()
        }

        async fn create_dir(
            &self,
            _: &OperationContext,
            _: &str,
            _: OpCreateDir,
        ) -> Result<RpCreateDir> {
            unreachable!()
        }

        async fn stat(&self, _: &OperationContext, _: &str, _: OpStat) -> Result<RpStat> {
            unreachable!()
        }

        fn read(&self, _: &OperationContext, _: &str, _: OpRead) -> Result<Self::Reader> {
            unreachable!()
        }

        fn write(&self, _: &OperationContext, _: &str, _: OpWrite) -> Result<Self::Writer> {
            Ok(AbortRecordingWriter {
                fail_on_write: self.fail_on_write,
                fail_on_close: self.fail_on_close,
                fail_on_abort: self.fail_on_abort,
                write_calls: self.write_calls.clone(),
                abort_calls: self.abort_calls.clone(),
            })
        }

        fn delete(&self, _: &OperationContext) -> Result<Self::Deleter> {
            unreachable!()
        }

        fn list(&self, _: &OperationContext, _: &str, _: OpList) -> Result<Self::Lister> {
            unreachable!()
        }

        fn copy(&self, _: &OperationContext, _: &str, _: &str, _: OpCopy) -> Result<Self::Copier> {
            unreachable!()
        }

        async fn rename(
            &self,
            _: &OperationContext,
            _: &str,
            _: &str,
            _: OpRename,
        ) -> Result<RpRename> {
            unreachable!()
        }

        async fn presign(&self, _: &OperationContext, _: &str, _: OpPresign) -> Result<RpPresign> {
            unreachable!()
        }
    }

    fn abort_recording_operator(
        fail_on_write: Option<usize>,
        fail_on_close: bool,
        fail_on_abort: bool,
    ) -> (
        Operator,
        Arc<std::sync::atomic::AtomicUsize>,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let write_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let abort_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let op = Operator::from_parts(
            OperationContext::new(),
            Arc::new(AbortRecordingService {
                fail_on_write,
                fail_on_close,
                fail_on_abort,
                write_calls: write_calls.clone(),
                abort_calls: abort_calls.clone(),
            }),
        );
        (op, write_calls, abort_calls)
    }

    #[tokio::test]
    async fn test_write_aborts_on_write_failure() {
        for fail_on_abort in [false, true] {
            let (op, write_calls, abort_calls) =
                abort_recording_operator(Some(2), false, fail_on_abort);

            let err = op
                .write_options(
                    "target",
                    "abcdefghi",
                    options::WriteOptions {
                        chunk: Some(4),
                        ..Default::default()
                    },
                )
                .await
                .expect_err("second chunk write must fail");

            assert_eq!(err.kind(), ErrorKind::Unexpected);
            assert_eq!(err.message(), "injected write failure");
            assert_eq!(write_calls.load(std::sync::atomic::Ordering::SeqCst), 2);
            assert_eq!(abort_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        }
    }

    #[tokio::test]
    async fn test_write_aborts_on_close_failure() {
        for fail_on_abort in [false, true] {
            let (op, write_calls, abort_calls) =
                abort_recording_operator(None, true, fail_on_abort);

            let err = op
                .write_options("target", "hello", options::WriteOptions::default())
                .await
                .expect_err("close must fail");

            assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
            assert_eq!(err.message(), "injected close failure");
            assert_eq!(write_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
            assert_eq!(abort_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        }
    }
}
