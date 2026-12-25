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

use std::collections::{HashMap, VecDeque};
use std::future::pending;
use std::sync::{Arc, Mutex};

use anyhow::Result as AnyhowResult;
use bytes::Bytes;
use od::raw::oio;
use od::raw::*;
use od::{
    Buffer, BytesRange, Capability, Error, ErrorKind, Hints, MetadataBuilder, OperationContext,
    Result,
};
use opendal as od;

use crate::Operator;
use crate::layer::LayerBuilder;

static RETRY_ATTEMPT: std::sync::LazyLock<Arc<Mutex<usize>>> =
    std::sync::LazyLock::new(|| Arc::new(Mutex::new(0)));

const OPENDAL_TEST_UNSET_VALUE: &str = "__OPENDAL_TEST_UNSET__";

#[derive(Debug, Default)]
struct FlakyDeleterState {
    remaining_delete_failures: usize,
    remaining_close_failures: usize,
    delete_calls: u64,
    close_calls: u64,
    drop_count: u64,
}

pub struct FlakyDeleterFixture {
    state: Arc<Mutex<FlakyDeleterState>>,
    operator: Option<Operator>,
}

impl FlakyDeleterFixture {
    pub fn take_operator(&mut self) -> AnyhowResult<*mut Operator> {
        let op = self
            .operator
            .take()
            .ok_or_else(|| anyhow::anyhow!("flaky deleter operator already taken"))?;
        Ok(Box::into_raw(Box::new(op)))
    }

    pub fn delete_count(&self) -> u64 {
        self.state.lock().unwrap().delete_calls
    }

    pub fn close_count(&self) -> u64 {
        self.state.lock().unwrap().close_calls
    }

    pub fn drop_count(&self) -> u64 {
        self.state.lock().unwrap().drop_count
    }
}

pub fn new_flaky_deleter_fixture(
    fail_delete_times: u64,
    fail_close_times: u64,
) -> AnyhowResult<Box<FlakyDeleterFixture>> {
    od::install_default();
    let state = Arc::new(Mutex::new(FlakyDeleterState {
        remaining_delete_failures: fail_delete_times as usize,
        remaining_close_failures: fail_close_times as usize,
        ..Default::default()
    }));
    let op = od::Operator::new(od::services::Memory::default())?.layer(FlakyDeleterLayer {
        state: state.clone(),
    });
    let op = crate::into_blocking_operator(op)?;
    Ok(Box::new(FlakyDeleterFixture {
        state,
        operator: Some(op),
    }))
}

pub fn retryable_attempt_count() -> usize {
    *RETRY_ATTEMPT.lock().unwrap()
}

fn reset_retryable_attempts() {
    *RETRY_ATTEMPT.lock().unwrap() = 0;
}

fn build_operator(
    layers: &LayerBuilder,
    service: impl Service + 'static,
) -> AnyhowResult<*mut Operator> {
    let op = od::Operator::from_parts(OperationContext::default(), Arc::new(service));
    let op = layers.apply(op);
    let op = crate::into_blocking_operator(op)?;
    Ok(Box::into_raw(Box::new(op)))
}

pub fn new_operator_with_capability_overrides(
    scheme: &str,
    configs: Vec<crate::ffi::HashMapValue>,
    layers: &LayerBuilder,
    capability_overrides: &str,
) -> AnyhowResult<*mut Operator> {
    let map: HashMap<String, String> = configs
        .into_iter()
        .map(|value| (value.key, value.value))
        .collect();

    od::install_default();

    let mut op = od::Operator::via_iter(scheme, map)?;
    let overrides = capability_overrides.trim();
    if !overrides.is_empty() && overrides != OPENDAL_TEST_UNSET_VALUE {
        op = op.layer(od::layers::CapabilityOverrideLayer::from_overrides(
            overrides,
        )?);
    }
    let op = layers.apply(op);
    let op = crate::into_blocking_operator(op)?;
    Ok(Box::into_raw(Box::new(op)))
}

pub fn cleanup_path_versions(op: &Operator, path: &str) -> AnyhowResult<()> {
    let cap = op.0.info().capability();
    let normalized = od::raw::normalize_path(path);
    let mut first_err: Option<anyhow::Error> = None;

    if cap.list_with_versions() && cap.delete_with_version() {
        let entries = op.0.list_options(
            &normalized,
            od::options::ListOptions {
                recursive: cap.list_with_recursive(),
                versions: true,
                deleted: cap.list_with_deleted(),
                ..Default::default()
            },
        )?;
        for entry in entries {
            if entry.path() != normalized {
                continue;
            }
            let Some(version) = entry.metadata().version() else {
                if first_err.is_none() {
                    first_err = Some(anyhow::anyhow!(
                        "missing cleanup version ID for {normalized}"
                    ));
                }
                continue;
            };
            if let Err(err) = op.0.delete_options(
                &normalized,
                od::options::DeleteOptions {
                    version: Some(version.to_owned()),
                    ..Default::default()
                },
            ) && err.kind() != ErrorKind::NotFound
                && first_err.is_none()
            {
                first_err = Some(err.into());
            }
        }
        // Do not fall back to unversioned delete here: on versioned services,
        // unversioned delete creates a new delete marker. When
        // `!cap.list_with_deleted()`, delete markers cannot be listed here.
    } else if cap.delete()
        && let Err(err) = op.0.delete(&normalized)
        && err.kind() != ErrorKind::NotFound
        && first_err.is_none()
    {
        first_err = Some(err.into());
    }

    if let Some(err) = first_err {
        return Err(err);
    }
    Ok(())
}

pub fn new_hanging_operator(layers: &LayerBuilder) -> AnyhowResult<*mut Operator> {
    build_operator(layers, HangingService)
}

/// Build a memory operator holding an empty `path` with `content_language`,
/// which the C++ `WriteOptions` cannot set.
pub fn new_content_language_operator(
    path: &str,
    content_language: &str,
) -> AnyhowResult<*mut Operator> {
    let op = crate::into_blocking_operator(od::Operator::new(od::services::Memory::default())?)?;
    op.0.write_options(
        path,
        Buffer::new(),
        od::options::WriteOptions {
            content_language: Some(content_language.to_string()),
            ..Default::default()
        },
    )?;
    Ok(Box::into_raw(Box::new(op)))
}

pub fn new_retryable_operator(layers: &LayerBuilder) -> AnyhowResult<*mut Operator> {
    reset_retryable_attempts();
    build_operator(
        layers,
        RetryableService {
            attempt: RETRY_ATTEMPT.clone(),
        },
    )
}

#[derive(Debug, Clone, Default)]
struct HangingService;

impl Service for HangingService {
    type Reader = oio::StreamReader<HangingReader>;
    type Writer = ();
    type Lister = ();
    type Deleter = ();
    type Copier = ();
    type Composer = ();

    fn info(&self) -> ServiceInfo {
        ServiceInfo::with_scheme("mock-hanging")
    }

    fn capability(&self) -> Capability {
        Capability::new().with_read(true).with_stat(true)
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
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    async fn stat(&self, _: &OperationContext, _: &str, _: OpStat) -> Result<RpStat> {
        let metadata = MetadataBuilder::file(13);
        Ok(RpStat::new(metadata.build()))
    }

    fn read(&self, _: &OperationContext, _: &str, _: OpRead) -> Result<Self::Reader> {
        Ok(oio::StreamReader::new(HangingReader))
    }

    fn write(&self, _: &OperationContext, _: &str, _: OpWrite) -> Result<Self::Writer> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    fn delete(&self, _: &OperationContext) -> Result<Self::Deleter> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    fn list(&self, _: &OperationContext, _: &str, _: OpList) -> Result<Self::Lister> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    fn copy(&self, _: &OperationContext, _: &str, _: &str, _: OpCopy) -> Result<Self::Copier> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    async fn rename(
        &self,
        _: &OperationContext,
        _: &str,
        _: &str,
        _: OpRename,
    ) -> Result<RpRename> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    async fn presign(&self, _: &OperationContext, _: &str, _: OpPresign) -> Result<RpPresign> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }
}

#[derive(Debug, Clone, Default)]
struct HangingReader;

impl oio::StreamRead for HangingReader {
    async fn open(&self, _: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        pending::<()>().await;
        unreachable!()
    }
}

#[derive(Debug, Clone)]
struct RetryableService {
    attempt: Arc<Mutex<usize>>,
}

impl Service for RetryableService {
    type Reader = oio::StreamReader<RetryableReader>;
    type Writer = ();
    type Lister = ();
    type Deleter = ();
    type Copier = ();
    type Composer = ();

    fn info(&self) -> ServiceInfo {
        ServiceInfo::with_scheme("mock-retryable")
    }

    fn capability(&self) -> Capability {
        Capability::new().with_read(true).with_stat(true)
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
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    async fn stat(&self, _: &OperationContext, _: &str, _: OpStat) -> Result<RpStat> {
        let metadata = MetadataBuilder::file(13);
        Ok(RpStat::new(metadata.build()))
    }

    fn read(&self, _: &OperationContext, _: &str, _: OpRead) -> Result<Self::Reader> {
        Ok(oio::StreamReader::new(RetryableReader {
            attempt: self.attempt.clone(),
        }))
    }

    fn write(&self, _: &OperationContext, _: &str, _: OpWrite) -> Result<Self::Writer> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    fn delete(&self, _: &OperationContext) -> Result<Self::Deleter> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    fn list(&self, _: &OperationContext, _: &str, _: OpList) -> Result<Self::Lister> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    fn copy(&self, _: &OperationContext, _: &str, _: &str, _: OpCopy) -> Result<Self::Copier> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    async fn rename(
        &self,
        _: &OperationContext,
        _: &str,
        _: &str,
        _: OpRename,
    ) -> Result<RpRename> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    async fn presign(&self, _: &OperationContext, _: &str, _: OpPresign) -> Result<RpPresign> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }
}

#[derive(Debug, Clone)]
struct RetryableReader {
    attempt: Arc<Mutex<usize>>,
}

impl oio::StreamRead for RetryableReader {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let metadata = MetadataBuilder::file(13);
        let rp = RpRead::new(metadata.build());
        Ok((
            rp,
            Box::new(RetryableReadStream {
                buf: Bytes::from_static(b"Hello, World!").into(),
                range,
                attempt: self.attempt.clone(),
            }) as Box<dyn oio::ReadStreamDyn>,
        ))
    }
}

#[derive(Debug, Clone)]
struct RetryableReadStream {
    buf: Buffer,
    range: BytesRange,
    attempt: Arc<Mutex<usize>>,
}

impl oio::ReadStream for RetryableReadStream {
    async fn read(&mut self) -> Result<Buffer> {
        let mut attempt = self.attempt.lock().unwrap();
        *attempt += 1;

        // Two failures, then the full content, then a failure at EOF. Attempt 5
        // is only reached if the layer reopens the range it has exhausted.
        match *attempt {
            1 | 2 | 4 => Err(
                Error::new(ErrorKind::Unexpected, "retryable_error from reader").set_temporary(),
            ),
            3 | 5 => Ok(self.buf.slice(self.range.to_range_as_usize())),
            n => Err(Error::new(
                ErrorKind::Unexpected,
                format!("unexpected retryable attempt {n}"),
            )),
        }
    }
}

#[derive(Debug, Clone)]
struct FlakyDeleterLayer {
    state: Arc<Mutex<FlakyDeleterState>>,
}

impl Layer for FlakyDeleterLayer {
    fn apply_service(&self, inner: Servicer) -> Servicer {
        Arc::new(FlakyDeleterService {
            inner,
            state: self.state.clone(),
        })
    }
}

#[derive(Debug, Clone)]
struct FlakyDeleterService {
    inner: Servicer,
    state: Arc<Mutex<FlakyDeleterState>>,
}

impl Service for FlakyDeleterService {
    type Reader = oio::Reader;
    type Writer = oio::Writer;
    type Lister = oio::Lister;
    type Deleter = FlakyDeleter;
    type Copier = oio::Copier;
    type Composer = oio::Composer;

    fn info(&self) -> ServiceInfo {
        self.inner.info()
    }

    fn capability(&self) -> Capability {
        self.inner.capability()
    }

    fn hints(&self) -> Hints {
        self.inner.hints()
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        self.inner.create_dir(ctx, path, args).await
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        self.inner.stat(ctx, path, args).await
    }

    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        self.inner.read(ctx, path, args)
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        self.inner.write(ctx, path, args)
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        Ok(FlakyDeleter {
            inner: self.inner.delete(ctx)?,
            pending: VecDeque::new(),
            state: self.state.clone(),
        })
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        self.inner.list(ctx, path, args)
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        self.inner.copy(ctx, from, to, args)
    }

    fn compose(&self, ctx: &OperationContext, to: &str, args: OpCompose) -> Result<Self::Composer> {
        self.inner.compose(ctx, to, args)
    }

    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        self.inner.rename(ctx, from, to, args).await
    }

    async fn restore(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpRestore,
    ) -> Result<RpRestore> {
        self.inner.restore(ctx, path, args).await
    }

    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> Result<RpPresign> {
        self.inner.presign(ctx, path, args).await
    }
}

struct FlakyDeleter {
    inner: oio::Deleter,
    pending: VecDeque<(String, OpDelete)>,
    state: Arc<Mutex<FlakyDeleterState>>,
}

impl oio::Delete for FlakyDeleter {
    async fn delete(&mut self, path: &str, args: OpDelete) -> Result<()> {
        let should_fail = {
            let mut state = self.state.lock().unwrap();
            state.delete_calls += 1;
            if state.remaining_delete_failures > 0 {
                state.remaining_delete_failures -= 1;
                true
            } else {
                false
            }
        };
        if should_fail {
            let err = Error::new(ErrorKind::Unexpected, "transient delete error").set_temporary();
            return Err(err);
        }

        self.pending.push_back((path.to_owned(), args));
        Ok(())
    }

    async fn close(&mut self) -> Result<()> {
        let should_fail = {
            let mut state = self.state.lock().unwrap();
            state.close_calls += 1;
            if state.remaining_close_failures > 0 {
                state.remaining_close_failures -= 1;
                true
            } else {
                false
            }
        };
        if should_fail {
            return Err(Error::new(ErrorKind::Unexpected, "transient close error").set_temporary());
        }

        while let Some((path, args)) = self.pending.front() {
            oio::Delete::delete(&mut self.inner, path, args.clone()).await?;
            self.pending.pop_front();
        }
        oio::Delete::close(&mut self.inner).await
    }
}

impl Drop for FlakyDeleter {
    fn drop(&mut self) {
        self.state.lock().unwrap().drop_count += 1;
    }
}

#[derive(Debug, Default)]
struct MockRestoreState {
    call_count: u64,
    last_path: String,
    last_version: Option<String>,
    last_if_not_exists: bool,
    error: Option<(ErrorKind, String)>,
}

pub struct MockRestoreFixture {
    state: Arc<Mutex<MockRestoreState>>,
    operator: Option<Operator>,
}

impl MockRestoreFixture {
    pub fn take_operator(&mut self) -> AnyhowResult<*mut Operator> {
        let op = self
            .operator
            .take()
            .ok_or_else(|| anyhow::anyhow!("mock restore operator already taken"))?;
        Ok(Box::into_raw(Box::new(op)))
    }

    pub fn set_error(&self, kind: &str, message: &str) -> AnyhowResult<()> {
        let kind = match kind {
            "ConditionNotMatch" => ErrorKind::ConditionNotMatch,
            "NotFound" => ErrorKind::NotFound,
            other => anyhow::bail!("unsupported mock restore error kind: {other}"),
        };
        self.state.lock().unwrap().error = Some((kind, message.to_owned()));
        Ok(())
    }

    pub fn clear_error(&self) {
        self.state.lock().unwrap().error = None;
    }

    pub fn call_count(&self) -> u64 {
        self.state.lock().unwrap().call_count
    }

    pub fn last_path(&self) -> String {
        self.state.lock().unwrap().last_path.clone()
    }

    pub fn last_has_version(&self) -> bool {
        self.state.lock().unwrap().last_version.is_some()
    }

    pub fn last_version(&self) -> String {
        self.state
            .lock()
            .unwrap()
            .last_version
            .clone()
            .unwrap_or_default()
    }

    pub fn last_if_not_exists(&self) -> bool {
        self.state.lock().unwrap().last_if_not_exists
    }
}

pub fn new_restore_fixture(
    cap_restore: bool,
    cap_restore_with_version: bool,
    cap_restore_with_if_not_exists: bool,
) -> AnyhowResult<Box<MockRestoreFixture>> {
    od::install_default();
    let state = Arc::new(Mutex::new(MockRestoreState::default()));
    let service = MockRestoreService {
        cap_restore,
        cap_restore_with_version,
        cap_restore_with_if_not_exists,
        state: state.clone(),
    };
    let op = od::Operator::from_parts(OperationContext::default(), Arc::new(service));
    let op = crate::into_blocking_operator(op)?;
    Ok(Box::new(MockRestoreFixture {
        state,
        operator: Some(op),
    }))
}

#[derive(Debug, Clone)]
struct MockRestoreService {
    cap_restore: bool,
    cap_restore_with_version: bool,
    cap_restore_with_if_not_exists: bool,
    state: Arc<Mutex<MockRestoreState>>,
}

impl Service for MockRestoreService {
    type Reader = ();
    type Writer = ();
    type Lister = ();
    type Deleter = ();
    type Copier = ();
    type Composer = ();

    fn info(&self) -> ServiceInfo {
        ServiceInfo::with_scheme("mock-restore")
    }

    fn capability(&self) -> Capability {
        Capability::new()
            .with_restore(self.cap_restore)
            .with_restore_with_version(self.cap_restore_with_version)
            .with_restore_with_if_not_exists(self.cap_restore_with_if_not_exists)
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
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    async fn stat(&self, _: &OperationContext, _: &str, _: OpStat) -> Result<RpStat> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    fn read(&self, _: &OperationContext, _: &str, _: OpRead) -> Result<Self::Reader> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    fn write(&self, _: &OperationContext, _: &str, _: OpWrite) -> Result<Self::Writer> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    fn delete(&self, _: &OperationContext) -> Result<Self::Deleter> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    fn list(&self, _: &OperationContext, _: &str, _: OpList) -> Result<Self::Lister> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    fn copy(&self, _: &OperationContext, _: &str, _: &str, _: OpCopy) -> Result<Self::Copier> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    async fn rename(
        &self,
        _: &OperationContext,
        _: &str,
        _: &str,
        _: OpRename,
    ) -> Result<RpRename> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    async fn restore(
        &self,
        _: &OperationContext,
        path: &str,
        args: OpRestore,
    ) -> Result<RpRestore> {
        let mut state = self.state.lock().unwrap();
        state.call_count += 1;
        state.last_path = path.to_owned();
        state.last_version = args.version().map(str::to_owned);
        state.last_if_not_exists = args.if_not_exists();
        if let Some((kind, message)) = state.error.clone() {
            return Err(Error::new(kind, message));
        }
        Ok(RpRestore::new())
    }

    async fn presign(&self, _: &OperationContext, _: &str, _: OpPresign) -> Result<RpPresign> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }
}
