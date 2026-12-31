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

//! An operator that panics on demand, for testing panic containment.
//!
//! The .NET tests reach it through an export that exists only with the
//! `test-native-panics` feature.

use std::ffi::c_void;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use opendal::raw::*;
use opendal::{Buffer, BytesRange, Capability, Hints, Metadata, OperationContext, Result};

use crate::operator::OperatorHandle;
use crate::panic::catch_panic;
use crate::result::OpendalOperatorResult;
use crate::utils::require_op_handle;

/// Create an operator that panics on paths containing `panic` and on the root
/// path that `check` lists. Paths containing `panic-create` panic as soon as the
/// service creates a reader or writer. Other paths reach the wrapped operator.
///
/// # Safety
///
/// - `op_handle` must be a valid operator pointer from `operator_construct`.
/// - The returned pointer must be released with `operator_free`.
#[unsafe(no_mangle)]
pub extern "C" fn operator_layer_test_panic(
    op_handle: *const OperatorHandle,
) -> OpendalOperatorResult {
    match catch_panic(|| {
        let handle = require_op_handle(op_handle)?;
        let handle = handle.with_operator(handle.operator().layer(PanicLayer));
        Ok(Box::into_raw(Box::new(handle)) as *mut c_void)
    }) {
        Ok(value) => OpendalOperatorResult::ok(value),
        Err(error) => OpendalOperatorResult::from_error(error),
    }
}

fn is_marked(path: &str) -> bool {
    path == "/" || path.contains("panic")
}

/// Panic on a marked path after yielding, so that a spawned operation panics on
/// a later poll instead of its first one.
async fn panic_if_marked(operation: &str, path: &str) {
    if is_marked(path) {
        tokio::task::yield_now().await;
        panic!("panic during {operation}");
    }
}

#[derive(Debug)]
struct PanicLayer;

impl Layer for PanicLayer {
    fn apply_service(&self, inner: Servicer) -> Servicer {
        Arc::new(PanicService(inner))
    }
}

#[derive(Debug)]
struct PanicService(Servicer);

/// A body that panics on its first call only. Later calls reach the wrapped
/// body, so a caller that keeps using it after the panic could see a success.
struct PanicOnce<T> {
    inner: T,
    armed: AtomicBool,
}

impl<T> PanicOnce<T> {
    fn new(inner: T, path: &str) -> Self {
        Self {
            inner,
            armed: AtomicBool::new(is_marked(path)),
        }
    }

    async fn trigger(&self, operation: &str) {
        if self.armed.swap(false, Ordering::Relaxed) {
            tokio::task::yield_now().await;
            panic!("panic during {operation}");
        }
    }
}

impl oio::Read for PanicOnce<oio::Reader> {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        self.trigger("read").await;
        self.inner.open(range).await
    }

    async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
        self.trigger("read").await;
        self.inner.read(range).await
    }
}

impl oio::Write for PanicOnce<oio::Writer> {
    async fn write(&mut self, bs: Buffer) -> Result<()> {
        self.trigger("write").await;
        self.inner.write(bs).await
    }

    async fn close(&mut self) -> Result<Metadata> {
        self.trigger("close").await;
        self.inner.close().await
    }

    async fn abort(&mut self) -> Result<()> {
        self.trigger("abort").await;
        self.inner.abort().await
    }
}

impl oio::List for PanicOnce<oio::Lister> {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        self.trigger("list").await;
        self.inner.next().await
    }
}

struct PanicDeleter(oio::Deleter);

impl oio::Delete for PanicDeleter {
    async fn delete(&mut self, path: &str, args: OpDelete) -> Result<()> {
        panic_if_marked("delete", path).await;
        self.0.delete(path, args).await
    }

    async fn close(&mut self) -> Result<()> {
        self.0.close().await
    }
}

impl Service for PanicService {
    type Reader = PanicOnce<oio::Reader>;
    type Writer = PanicOnce<oio::Writer>;
    type Lister = PanicOnce<oio::Lister>;
    type Deleter = PanicDeleter;
    type Copier = oio::Copier;
    type Composer = oio::Composer;

    fn info(&self) -> ServiceInfo {
        self.0.info()
    }

    /// Declare the operations that the wrapped service lacks, so that marked
    /// paths reach this layer instead of failing the capability check.
    fn capability(&self) -> Capability {
        self.0
            .capability()
            .with_copy(true)
            .with_rename(true)
            .with_restore(true)
            .with_compose(true)
            .with_presign_read(true)
            .with_presign_write(true)
            .with_presign_stat(true)
            .with_presign_delete(true)
    }

    fn hints(&self) -> Hints {
        self.0.hints()
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        panic_if_marked("create_dir", path).await;
        self.0.create_dir(ctx, path, args).await
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        panic_if_marked("stat", path).await;
        self.0.stat(ctx, path, args).await
    }

    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        assert!(!path.contains("panic-create"), "panic during create");
        Ok(PanicOnce::new(self.0.read(ctx, path, args)?, path))
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        assert!(!path.contains("panic-create"), "panic during create");
        Ok(PanicOnce::new(self.0.write(ctx, path, args)?, path))
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        Ok(PanicDeleter(self.0.delete(ctx)?))
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        Ok(PanicOnce::new(self.0.list(ctx, path, args)?, path))
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        assert!(!is_marked(from), "panic during copy");
        self.0.copy(ctx, from, to, args)
    }

    fn compose(&self, ctx: &OperationContext, to: &str, args: OpCompose) -> Result<Self::Composer> {
        assert!(!is_marked(to), "panic during compose");
        self.0.compose(ctx, to, args)
    }

    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        panic_if_marked("rename", from).await;
        self.0.rename(ctx, from, to, args).await
    }

    async fn restore(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpRestore,
    ) -> Result<RpRestore> {
        panic_if_marked("restore", path).await;
        self.0.restore(ctx, path, args).await
    }

    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> Result<RpPresign> {
        panic_if_marked("presign", path).await;
        self.0.presign(ctx, path, args).await
    }
}
