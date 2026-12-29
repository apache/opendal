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
        let mut options = od::options::ListOptions::default();
        options.recursive = cap.list_with_recursive();
        options.versions = true;
        options.deleted = cap.list_with_deleted();
        let entries = op.0.list_options(&normalized, options)?;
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
            if let Err(err) = op.0.delete_options(&normalized, {
                let mut options = od::options::DeleteOptions::default();
                options.version = Some(version.to_owned());
                options
            }) && err.kind() != ErrorKind::NotFound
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
    op.0.write_options(path, Buffer::new(), {
        let mut options = od::options::WriteOptions::default();
        options.content_language = Some(content_language.to_string());
        options
    })?;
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

#[derive(Debug, Clone)]
struct RecordedComposeSource {
    path: String,
    version: Option<String>,
    if_match: Option<String>,
}

#[derive(Debug, Default)]
struct MockComposeState {
    call_count: u64,
    last_target: String,
    last_cache_control: Option<String>,
    last_content_type: Option<String>,
    last_content_disposition: Option<String>,
    last_content_encoding: Option<String>,
    last_user_metadata: Option<Vec<(String, String)>>,
    last_if_match: Option<String>,
    last_if_none_match: Option<String>,
    last_if_version_match: Option<String>,
    last_if_version_not_match: Option<String>,
    last_if_not_exists: bool,
    last_concurrent: usize,
    last_sources: Vec<RecordedComposeSource>,
    error: Option<(ErrorKind, String)>,
    response_content_length: u64,
    response_etag: Option<String>,
    response_version: Option<String>,
}

pub struct MockComposeFixture {
    state: Arc<Mutex<MockComposeState>>,
    operator: Option<Operator>,
}

impl MockComposeFixture {
    pub fn take_operator(&mut self) -> AnyhowResult<*mut Operator> {
        let op = self
            .operator
            .take()
            .ok_or_else(|| anyhow::anyhow!("mock compose operator already taken"))?;
        Ok(Box::into_raw(Box::new(op)))
    }

    pub fn set_error(&self, kind: &str, message: &str) -> AnyhowResult<()> {
        let kind = match kind {
            "ConditionNotMatch" => ErrorKind::ConditionNotMatch,
            "NotFound" => ErrorKind::NotFound,
            "Conflict" => ErrorKind::Conflict,
            "Unsupported" => ErrorKind::Unsupported,
            other => anyhow::bail!("unsupported mock compose error kind: {other}"),
        };
        self.state.lock().unwrap().error = Some((kind, message.to_owned()));
        Ok(())
    }

    pub fn clear_error(&self) {
        self.state.lock().unwrap().error = None;
    }

    pub fn set_response_metadata(&self, content_length: u64, etag: &str, version: &str) {
        let mut state = self.state.lock().unwrap();
        state.response_content_length = content_length;
        state.response_etag = (!etag.is_empty()).then(|| etag.to_owned());
        state.response_version = (!version.is_empty()).then(|| version.to_owned());
    }

    pub fn call_count(&self) -> u64 {
        self.state.lock().unwrap().call_count
    }

    pub fn last_target(&self) -> String {
        self.state.lock().unwrap().last_target.clone()
    }

    pub fn last_has_option(&self, field: &str) -> bool {
        let state = self.state.lock().unwrap();
        match field {
            "cache_control" => state.last_cache_control.is_some(),
            "content_type" => state.last_content_type.is_some(),
            "content_disposition" => state.last_content_disposition.is_some(),
            "content_encoding" => state.last_content_encoding.is_some(),
            "user_metadata" => state.last_user_metadata.is_some(),
            "if_match" => state.last_if_match.is_some(),
            "if_none_match" => state.last_if_none_match.is_some(),
            "if_version_match" => state.last_if_version_match.is_some(),
            "if_version_not_match" => state.last_if_version_not_match.is_some(),
            _ => false,
        }
    }

    pub fn last_option(&self, field: &str) -> String {
        let state = self.state.lock().unwrap();
        let value = match field {
            "cache_control" => state.last_cache_control.as_deref(),
            "content_type" => state.last_content_type.as_deref(),
            "content_disposition" => state.last_content_disposition.as_deref(),
            "content_encoding" => state.last_content_encoding.as_deref(),
            "if_match" => state.last_if_match.as_deref(),
            "if_none_match" => state.last_if_none_match.as_deref(),
            "if_version_match" => state.last_if_version_match.as_deref(),
            "if_version_not_match" => state.last_if_version_not_match.as_deref(),
            _ => None,
        };
        value.unwrap_or_default().to_owned()
    }

    pub fn last_user_metadata(&self) -> Vec<crate::ffi::HashMapValue> {
        self.state
            .lock()
            .unwrap()
            .last_user_metadata
            .clone()
            .unwrap_or_default()
            .into_iter()
            .map(|(key, value)| crate::ffi::HashMapValue { key, value })
            .collect()
    }

    pub fn last_if_not_exists(&self) -> bool {
        self.state.lock().unwrap().last_if_not_exists
    }

    pub fn last_concurrent(&self) -> usize {
        self.state.lock().unwrap().last_concurrent
    }

    pub fn last_source_count(&self) -> usize {
        self.state.lock().unwrap().last_sources.len()
    }

    pub fn last_source_path(&self, index: usize) -> String {
        self.state
            .lock()
            .unwrap()
            .last_sources
            .get(index)
            .map(|source| source.path.clone())
            .unwrap_or_default()
    }

    pub fn last_source_has_version(&self, index: usize) -> bool {
        self.state
            .lock()
            .unwrap()
            .last_sources
            .get(index)
            .is_some_and(|source| source.version.is_some())
    }

    pub fn last_source_version(&self, index: usize) -> String {
        self.state
            .lock()
            .unwrap()
            .last_sources
            .get(index)
            .and_then(|source| source.version.clone())
            .unwrap_or_default()
    }

    pub fn last_source_has_if_match(&self, index: usize) -> bool {
        self.state
            .lock()
            .unwrap()
            .last_sources
            .get(index)
            .is_some_and(|source| source.if_match.is_some())
    }

    pub fn last_source_if_match(&self, index: usize) -> String {
        self.state
            .lock()
            .unwrap()
            .last_sources
            .get(index)
            .and_then(|source| source.if_match.clone())
            .unwrap_or_default()
    }
}

#[allow(clippy::too_many_arguments)]
pub fn new_compose_fixture(
    cap_compose: bool,
    cap_user_metadata: bool,
    cap_if_match: bool,
    cap_if_none_match: bool,
    cap_if_version_match: bool,
    cap_if_version_not_match: bool,
    cap_if_not_exists: bool,
    cap_source_version: bool,
    cap_source_if_match: bool,
) -> AnyhowResult<Box<MockComposeFixture>> {
    od::install_default();
    let state = Arc::new(Mutex::new(MockComposeState::default()));
    let service = MockComposeService {
        capability: Capability::new()
            .with_compose(cap_compose)
            .with_compose_with_user_metadata(cap_user_metadata)
            .with_compose_with_if_match(cap_if_match)
            .with_compose_with_if_none_match(cap_if_none_match)
            .with_compose_with_if_version_match(cap_if_version_match)
            .with_compose_with_if_version_not_match(cap_if_version_not_match)
            .with_compose_with_if_not_exists(cap_if_not_exists)
            .with_compose_with_source_version(cap_source_version)
            .with_compose_with_source_if_match(cap_source_if_match),
        state: state.clone(),
    };
    let op = od::Operator::from_parts(OperationContext::default(), Arc::new(service));
    let op = crate::into_blocking_operator(op)?;
    Ok(Box::new(MockComposeFixture {
        state,
        operator: Some(op),
    }))
}

#[derive(Debug, Clone)]
struct MockComposeService {
    capability: Capability,
    state: Arc<Mutex<MockComposeState>>,
}

impl Service for MockComposeService {
    type Reader = ();
    type Writer = ();
    type Lister = ();
    type Deleter = ();
    type Copier = ();
    type Composer = MockComposer;

    fn info(&self) -> ServiceInfo {
        ServiceInfo::with_scheme("mock-compose")
    }

    fn capability(&self) -> Capability {
        self.capability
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

    fn compose(&self, _: &OperationContext, to: &str, args: OpCompose) -> Result<Self::Composer> {
        let mut state = self.state.lock().unwrap();
        state.call_count += 1;
        state.last_target = to.to_owned();
        state.last_cache_control = args.cache_control().map(str::to_owned);
        state.last_content_type = args.content_type().map(str::to_owned);
        state.last_content_disposition = args.content_disposition().map(str::to_owned);
        state.last_content_encoding = args.content_encoding().map(str::to_owned);
        state.last_user_metadata = args.user_metadata().map(|meta| {
            meta.into_iter()
                .map(|(k, v)| (k.to_owned(), v.to_owned()))
                .collect()
        });
        state.last_if_match = args.if_match().map(str::to_owned);
        state.last_if_none_match = args.if_none_match().map(str::to_owned);
        state.last_if_version_match = args.if_version_match().map(str::to_owned);
        state.last_if_version_not_match = args.if_version_not_match().map(str::to_owned);
        state.last_if_not_exists = args.if_not_exists();
        state.last_concurrent = args.concurrent();
        state.last_sources.clear();

        Ok(MockComposer {
            state: self.state.clone(),
            sources: Vec::new(),
            cache_control: args.cache_control().map(str::to_owned),
            content_type: args.content_type().map(str::to_owned),
            content_disposition: args.content_disposition().map(str::to_owned),
            content_encoding: args.content_encoding().map(str::to_owned),
            user_metadata: args.user_metadata().map(|meta| {
                meta.into_iter()
                    .map(|(k, v)| (k.to_owned(), v.to_owned()))
                    .collect()
            }),
        })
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

struct MockComposer {
    state: Arc<Mutex<MockComposeState>>,
    sources: Vec<RecordedComposeSource>,
    cache_control: Option<String>,
    content_type: Option<String>,
    content_disposition: Option<String>,
    content_encoding: Option<String>,
    user_metadata: Option<HashMap<String, String>>,
}

impl oio::Compose for MockComposer {
    async fn compose(&mut self, path: &str, args: OpRead) -> Result<()> {
        let entry = RecordedComposeSource {
            path: path.to_owned(),
            version: args.version().map(str::to_owned),
            if_match: args.if_match().map(str::to_owned),
        };
        self.sources.push(entry.clone());
        self.state.lock().unwrap().last_sources.push(entry);
        Ok(())
    }

    async fn close(&mut self) -> Result<od::Metadata> {
        if self.sources.is_empty() {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "compose requires at least one source",
            ));
        }

        let state = self.state.lock().unwrap();
        if let Some((kind, message)) = state.error.clone() {
            return Err(Error::new(kind, message));
        }

        let mut builder = MetadataBuilder::file(state.response_content_length);
        if let Some(etag) = state.response_etag.clone() {
            builder.etag(etag);
        }
        if let Some(version) = state.response_version.clone() {
            builder.version(version);
        }
        if let Some(cache_control) = self.cache_control.clone() {
            builder.cache_control(cache_control);
        }
        if let Some(content_type) = self.content_type.clone() {
            builder.content_type(content_type);
        }
        if let Some(content_disposition) = self.content_disposition.clone() {
            builder.content_disposition(content_disposition);
        }
        if let Some(content_encoding) = self.content_encoding.clone() {
            builder.content_encoding(content_encoding);
        }
        if let Some(user_metadata) = self.user_metadata.clone() {
            builder.user_metadata(user_metadata);
        }
        Ok(builder.build())
    }
}
