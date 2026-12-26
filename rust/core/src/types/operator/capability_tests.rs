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

use crate::raw::*;
use crate::*;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crate::Capability;
use crate::Hints;

use crate::Metadata;
use crate::Operator;
use crate::raw::oio;

#[derive(Debug, Default)]
struct MockService {
    capability: Capability,
    calls: Arc<AtomicUsize>,
    checksum_hints: Arc<Mutex<Vec<(Operation, bool)>>>,
    last_presign: Mutex<Option<PresignOperation>>,
    list: Option<fn(OpList) -> Result<MockLister>>,
}

impl Builder for MockService {
    type Config = ();

    fn build(self) -> Result<impl Service> {
        Ok(self)
    }
}

impl Service for MockService {
    type Reader = MockReader;
    type Writer = MockWriter;
    type Lister = MockLister;
    type Deleter = MockDeleter;
    type Copier = MockCopier;
    type Composer = MockComposer;

    fn info(&self) -> ServiceInfo {
        ServiceInfo::with_scheme("memory")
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

    async fn stat(&self, _: &OperationContext, _: &str, args: OpStat) -> Result<RpStat> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.checksum_hints
            .lock()
            .unwrap()
            .push((Operation::Stat, args.checksum()));
        Ok(RpStat::new(MetadataBuilder::file(0).build()))
    }

    fn read(&self, _ctx: &OperationContext, _: &str, args: OpRead) -> Result<Self::Reader> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.checksum_hints
            .lock()
            .unwrap()
            .push((Operation::Read, args.checksum()));
        Ok(MockReader)
    }

    fn write(&self, _ctx: &OperationContext, _: &str, _: OpWrite) -> Result<Self::Writer> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(MockWriter)
    }

    fn list(&self, _ctx: &OperationContext, _: &str, args: OpList) -> Result<Self::Lister> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        match self.list {
            Some(list) => list(args),
            None => Ok(MockLister(None)),
        }
    }

    fn delete(&self, _ctx: &OperationContext) -> Result<Self::Deleter> {
        Ok(MockDeleter)
    }

    fn copy(&self, _: &OperationContext, _: &str, _: &str, _: OpCopy) -> Result<Self::Copier> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(MockCopier)
    }

    fn compose(&self, _: &OperationContext, _: &str, _: OpCompose) -> Result<Self::Composer> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(MockComposer {
            sources: Vec::new(),
            calls: self.calls.clone(),
        })
    }

    async fn rename(
        &self,
        _: &OperationContext,
        _: &str,
        _: &str,
        _: OpRename,
    ) -> Result<RpRename> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(RpRename::default())
    }

    async fn restore(&self, _: &OperationContext, _: &str, _: OpRestore) -> Result<RpRestore> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(RpRestore::default())
    }

    async fn presign(&self, _: &OperationContext, _: &str, args: OpPresign) -> Result<RpPresign> {
        *self.last_presign.lock().unwrap() = Some(args.into_parts().1);
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }
}

struct MockReader;

impl oio::Read for MockReader {
    async fn open(&self, _: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        Ok((
            RpRead::new({
                let metadata = MetadataBuilder::file(0);
                metadata.build()
            }),
            Box::new(Buffer::new()) as Box<dyn oio::ReadStreamDyn>,
        ))
    }

    async fn read(&self, _: BytesRange) -> Result<(RpRead, Buffer)> {
        Ok((
            RpRead::new({
                let metadata = MetadataBuilder::file(0);
                metadata.build()
            }),
            Buffer::new(),
        ))
    }
}

struct MockWriter;

impl oio::Write for MockWriter {
    async fn write(&mut self, _: Buffer) -> Result<()> {
        Ok(())
    }

    async fn close(&mut self) -> Result<Metadata> {
        Ok(MetadataBuilder::unknown().build())
    }

    async fn abort(&mut self) -> Result<()> {
        Ok(())
    }
}

struct MockDeleter;

impl oio::Delete for MockDeleter {
    async fn delete(&mut self, _: &str, _: OpDelete) -> Result<()> {
        Ok(())
    }

    async fn close(&mut self) -> Result<()> {
        Ok(())
    }
}

struct MockCopier;

impl oio::Copy for MockCopier {
    async fn next(&mut self) -> Result<Option<usize>> {
        Ok(None)
    }

    async fn close(&mut self) -> Result<Metadata> {
        Ok(MetadataBuilder::file(0).build())
    }

    async fn abort(&mut self) -> Result<()> {
        Ok(())
    }
}

struct MockComposer {
    sources: Vec<String>,
    calls: Arc<AtomicUsize>,
}

impl oio::Compose for MockComposer {
    async fn compose(&mut self, path: &str, _: OpRead) -> Result<()> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.sources.push(path.to_string());
        Ok(())
    }

    async fn close(&mut self) -> Result<Metadata> {
        if self.sources.is_empty() {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "compose requires at least one source object",
            ));
        }
        let mut metadata = MetadataBuilder::file(self.sources.len() as u64);
        metadata.etag(self.sources.join(","));
        Ok(metadata.build())
    }
}

fn new_test_operator(capability: Capability) -> Operator {
    let srv = MockService {
        capability,
        ..Default::default()
    };

    Operator::from_parts(OperationContext::default(), Arc::new(srv))
}

async fn assert_override_rejects(
    capability: Capability,
    overrides: &str,
    operation: impl AsyncFn(&Operator) -> Result<()>,
) -> Result<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let op = Operator::new(MockService {
        capability,
        calls: calls.clone(),
        ..Default::default()
    })?;
    let overridden = op
        .clone()
        .layer(crate::layers::CapabilityOverrideLayer::from_overrides(
            overrides,
        )?);

    let result = operation(&overridden).await;
    assert_eq!(calls.load(Ordering::Relaxed), 0, "{overrides}");
    let err = result.expect_err(overrides);
    assert_eq!(err.kind(), ErrorKind::Unsupported, "{overrides}: {err}");

    operation(&op).await?;
    assert_eq!(calls.load(Ordering::Relaxed), 1, "{overrides}");
    Ok(())
}

#[tokio::test]
async fn test_stat_honors_capability_override() -> Result<()> {
    assert_override_rejects(
        Capability::new()
            .with_stat(true)
            .with_stat_with_if_match(true),
        "stat_with_if_match=false",
        async |op| op.stat_with("path").if_match("etag").await.map(drop),
    )
    .await?;

    let timestamp = Timestamp::from_second(1)?;
    assert_override_rejects(
        Capability::new()
            .with_stat(true)
            .with_stat_with_if_unmodified_since(true),
        "stat_with_if_unmodified_since=false",
        async |op| {
            op.stat_with("path")
                .if_unmodified_since(timestamp)
                .await
                .map(drop)
        },
    )
    .await
}

#[tokio::test]
async fn test_read_and_reader_honor_capability_override() -> Result<()> {
    let capability = Capability::new()
        .with_read(true)
        .with_read_with_if_match(true)
        .with_read_with_version(true);
    assert_override_rejects(capability, "read_with_if_match=false", async |op| {
        op.read_with("path").if_match("etag").await.map(drop)
    })
    .await?;
    assert_override_rejects(capability, "read_with_version=false", async |op| {
        op.reader_with("path").version("version").await.map(drop)
    })
    .await
}

#[tokio::test]
async fn test_checksum_metadata_hint_reaches_read_and_stat_services() -> Result<()> {
    let hints = Arc::new(Mutex::new(Vec::new()));
    let op = Operator::new(MockService {
        capability: Capability::new().with_stat(true).with_read(true),
        checksum_hints: hints.clone(),
        ..Default::default()
    })?;

    let meta = op.stat_with("path").checksum(true).await?;
    assert_eq!(meta.checksum(), None);
    op.stat("path").await?;
    op.read_with("path").checksum(true).await?;
    op.read("path").await?;
    let reader = op.reader_with("path").checksum(true).await?;
    reader.read(..).await?;
    op.reader("path").await?;
    op.reader_with("path")
        .checksum(true)
        .checksum(false)
        .await?;

    assert_eq!(
        *hints.lock().unwrap(),
        [
            (Operation::Stat, true),
            (Operation::Stat, false),
            (Operation::Read, true),
            (Operation::Read, false),
            (Operation::Read, true),
            (Operation::Read, false),
            (Operation::Read, false),
        ]
    );
    Ok(())
}

#[tokio::test]
async fn test_copy_and_copier_honor_capability_override() -> Result<()> {
    let capability = Capability::new()
        .with_copy(true)
        .with_copy_with_if_match(true)
        .with_copy_with_if_not_exists(true);
    assert_override_rejects(capability, "copy_with_if_match=false", async |op| {
        op.copy_with("from", "to").if_match("etag").await.map(drop)
    })
    .await?;
    assert_override_rejects(capability, "copy_with_if_not_exists=false", async |op| {
        op.copier_with("from", "to")
            .if_not_exists(true)
            .await
            .map(drop)
    })
    .await
}

#[tokio::test]
async fn test_list_and_lister_honor_capability_override() -> Result<()> {
    let capability = Capability::new()
        .with_list(true)
        .with_list_with_glob(true)
        .with_list_with_start_after(true)
        .with_list_with_versions(true)
        .with_list_with_deleted(true);
    assert_override_rejects(capability, "list_with_glob=false", async |op| {
        op.list_with("path/").glob("*.jpg").await.map(drop)
    })
    .await?;
    assert_override_rejects(capability, "list_with_start_after=false", async |op| {
        op.lister_with("path/")
            .start_after("path/key")
            .await
            .map(drop)
    })
    .await?;
    assert_override_rejects(capability, "list_with_versions=false", async |op| {
        op.list_with("path/").versions(true).await.map(drop)
    })
    .await?;
    assert_override_rejects(capability, "list_with_deleted=false", async |op| {
        op.list_with("path/").deleted(true).await.map(drop)
    })
    .await
}

#[tokio::test]
async fn test_rename_honors_capability_override() -> Result<()> {
    assert_override_rejects(
        Capability::new()
            .with_rename(true)
            .with_rename_with_if_not_exists(true),
        "rename_with_if_not_exists=false",
        async |op| op.rename_with("from", "to").if_not_exists(true).await,
    )
    .await
}

#[tokio::test]
async fn test_restore_honors_capability_override() -> Result<()> {
    assert_override_rejects(
        Capability::new()
            .with_restore(true)
            .with_restore_with_version(true),
        "restore_with_version=false",
        async |op| op.restore_with("path").version("version").await,
    )
    .await
}

#[tokio::test]
async fn test_compose_destination_honors_capability_override() -> Result<()> {
    assert_override_rejects(
        Capability::new()
            .with_compose(true)
            .with_compose_with_if_match(true),
        "compose_with_if_match=false",
        async |op| op.composer_with("to").if_match("etag").await.map(drop),
    )
    .await
}

#[tokio::test]
async fn test_compose_source_honors_capability_override() -> Result<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let op = Operator::new(MockService {
        capability: Capability::new()
            .with_compose(true)
            .with_compose_with_source_version(true),
        calls: calls.clone(),
        ..Default::default()
    })?;
    let overridden = op
        .clone()
        .layer(crate::layers::CapabilityOverrideLayer::from_overrides(
            "compose_with_source_version=false",
        )?);
    let mut composer = overridden.composer("to").await?;
    let before_source = calls.load(Ordering::Relaxed);
    let err = composer
        .compose_with("from")
        .version("version")
        .await
        .expect_err("overridden source version must be rejected");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert_eq!(calls.load(Ordering::Relaxed), before_source);

    let mut composer = op.composer("to").await?;
    let before_source = calls.load(Ordering::Relaxed);
    composer.compose_with("from").version("version").await?;
    assert_eq!(calls.load(Ordering::Relaxed), before_source + 1);
    Ok(())
}

#[tokio::test]
async fn test_read() {
    let op = new_test_operator(Capability::new().with_read(true));
    let res = op.read_with("path").version("version").await;
    assert!(res.is_err());
    assert_eq!(res.unwrap_err().kind(), ErrorKind::Unsupported);

    let op = new_test_operator(
        Capability::new()
            .with_read(true)
            .with_read_with_version(true),
    );
    let res = op.read_with("path").version("version").await;
    assert!(res.is_ok());
}

#[tokio::test]
async fn test_stat() {
    let op = new_test_operator(Capability::new().with_stat(true));
    let res = op.stat_with("path").version("version").await;
    assert!(res.is_err());
    assert_eq!(res.unwrap_err().kind(), ErrorKind::Unsupported);

    let op = new_test_operator(
        Capability::new()
            .with_stat(true)
            .with_stat_with_version(true),
    );
    let res = op.stat_with("path").version("version").await;
    assert!(res.is_ok());
}

#[tokio::test]
async fn test_write_with() {
    let op = new_test_operator(
        Capability::new()
            .with_write(true)
            .with_write_with_if_not_exists(true),
    );
    let res = op.write_with("path", "".as_bytes()).append(true).await;
    assert!(res.is_err());
    assert_eq!(res.unwrap_err().kind(), ErrorKind::Unsupported);

    for etag in ["etag", "*"] {
        let err = op
            .write_with("path", "".as_bytes())
            .if_none_match(etag)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported, "{err:?}");
        assert!(err.is_permanent(), "{err:?}");
        let diagnostic = err.to_string();
        assert!(diagnostic.contains(" at write,"), "{err:?}");
        assert!(err.message().contains("if_none_match"), "{err:?}");
        assert_eq!(diagnostic.contains("if_not_exists"), etag == "*", "{err:?}");
    }

    let res = op
        .write_with("path", "".as_bytes())
        .if_not_exists(true)
        .await;
    assert!(res.is_ok());

    let op = new_test_operator(
        Capability::new()
            .with_write(true)
            .with_write_can_append(true)
            .with_write_with_if_not_exists(true)
            .with_write_with_if_none_match(true),
    );
    let res = op.writer_with("path").append(true).await;
    assert!(res.is_ok());
}

#[tokio::test]
async fn test_write_requires_user_metadata_support_before_dispatch() -> Result<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let op = Operator::new(MockService {
        capability: Capability::new().with_write(true),
        calls: calls.clone(),
        ..Default::default()
    })?;
    for user_metadata in [
        HashMap::new(),
        HashMap::from([("owner".into(), "team".into())]),
    ] {
        let error = op
            .writer_with("object")
            .user_metadata(user_metadata)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unsupported);
        assert!(error.to_string().contains("user_metadata"));
    }
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    op.writer_with("object")
        .content_type("text/plain")
        .await?
        .abort()
        .await?;
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    Ok(())
}

#[tokio::test]
async fn test_write_with_unsupported_expiration() {
    let op = Operator::new(crate::services::Memory::default()).unwrap();
    for expires in [Duration::ZERO, Duration::from_secs(60)] {
        let err = op
            .write_with("path", "data")
            .expires(expires)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported);

        let err = op
            .writer_with("path")
            .expires(expires)
            .await
            .expect_err("writer with expiration must fail");
        assert_eq!(err.kind(), ErrorKind::Unsupported);
    }
    assert!(!op.exists("path").await.unwrap());
}

#[tokio::test]
async fn test_writer_with_zero_expiration() {
    let op = new_test_operator(
        Capability::new()
            .with_write(true)
            .with_write_with_expires(true),
    );
    let err = op
        .writer_with("path")
        .expires(Duration::ZERO)
        .await
        .expect_err("zero expiration must fail when opening the writer");
    assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

    let err = op
        .writer_with("path")
        .if_match("etag")
        .expires(Duration::ZERO)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.message().contains("if_match"));
}

#[tokio::test]
async fn test_delete() {
    let op = new_test_operator(Capability::new().with_delete(true));
    let res = op.delete_with("path").version("version").await;
    assert!(res.is_err());
    assert_eq!(res.unwrap_err().kind(), ErrorKind::Unsupported);

    let op = new_test_operator(
        Capability::new()
            .with_delete(true)
            .with_delete_with_version(true),
    );
    let res = op.delete_with("path").version("version").await;
    assert!(res.is_ok())
}

#[tokio::test]
async fn test_list() {
    let op = new_test_operator(Capability::new().with_list(true));
    let err = op.list_with("path/").recursive(true).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.message().contains("recursive"));
    let err = op
        .list_with("path/")
        .start_after("path/key")
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.message().contains("start_after"));
    let err = op.list_with("path/").versions(true).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.message().contains("versions"));
    let err = op.list_with("path/").deleted(true).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.message().contains("deleted"));
    let err = op.list_with("path/").glob("*.jpg").await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.message().contains("glob"));
    assert!(
        op.list_with("path/")
            .recursive(false)
            .versions(false)
            .deleted(false)
            .await
            .is_ok()
    );

    let op = new_test_operator(
        Capability::new()
            .with_list(true)
            .with_list_with_recursive(true),
    );
    let err = op
        .list_with("path/")
        .recursive(true)
        .start_after("path/key")
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.message().contains("start_after"));

    let op = new_test_operator(
        Capability::new()
            .with_list(true)
            .with_list_with_recursive(true)
            .with_list_with_start_after(true)
            .with_list_with_versions(true)
            .with_list_with_deleted(true),
    );
    assert!(op.list_with("path/").recursive(true).await.is_ok());
    assert!(op.list_with("path/").start_after("path/key").await.is_ok());
    assert!(op.list_with("path/").versions(true).await.is_ok());
    assert!(op.list_with("path/").deleted(true).await.is_ok());
}

struct MockLister(Option<Result<oio::Entry>>);

impl oio::List for MockLister {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        self.0.take().transpose()
    }
}

#[cfg(feature = "blocking")]
#[test]
fn test_blocking_check_list_limit_and_errors() -> Result<()> {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let check = |list: fn(OpList) -> Result<MockLister>| {
        let op = Operator::new(MockService {
            capability: Capability::new().with_list(true),
            list: Some(list),
            ..Default::default()
        })?;
        let op = {
            let _guard = rt.enter();
            blocking::Operator::new(op)?
        };
        op.check()
    };

    let err = check(|args| {
        assert_eq!(args.limit(), Some(1));
        Err(Error::new(ErrorKind::NotFound, "opening list"))
    })
    .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::NotFound);

    check(|_| {
        let err = Error::new(ErrorKind::NotFound, "first entry");
        Ok(MockLister(Some(Err(err))))
    })?;
    let err = check(|_| {
        let err = Error::new(ErrorKind::PermissionDenied, "first entry");
        Ok(MockLister(Some(Err(err))))
    })
    .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::PermissionDenied);

    check(|_| Ok(MockLister(None)))?;
    check(|_| {
        let entry = oio::Entry::new("file", MetadataBuilder::file(1).build());
        Ok(MockLister(Some(Ok(entry))))
    })
}

/// `limit` is a backend hint, so it is not gated on a capability.
#[tokio::test]
async fn test_list_limit_needs_no_capability() {
    let op = new_test_operator(Capability::new().with_list(true));
    assert!(op.list_with("path/").limit(1).await.is_ok());
}

#[tokio::test]
async fn test_compose() {
    let op = new_test_operator(Capability::new().with_compose(true));

    let err = op
        .compose(
            [(
                "from",
                options::ComposeSourceOptions {
                    version: Some("version".to_string()),
                    ..Default::default()
                },
            )],
            "to",
        )
        .await
        .expect_err("source version must require a capability");
    assert_eq!(err.kind(), ErrorKind::Unsupported);

    let mut composer = op
        .composer("etag-target")
        .await
        .expect("compose capability must create a composer");
    let err = composer
        .compose_with("from")
        .if_match("etag")
        .await
        .expect_err("source ETag must require a capability");
    assert_eq!(err.kind(), ErrorKind::Unsupported);

    op.compose_with(["from"], "to")
        .content_type("text/plain")
        .await
        .expect("presentation headers are accepted as best-effort options");

    let err = op
        .compose(Vec::<String>::new(), "to")
        .await
        .expect_err("empty composition must fail");
    assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

    let err = op
        .compose(["same"], "same")
        .await
        .expect_err("a destination cannot be its own source");
    assert_eq!(err.kind(), ErrorKind::IsSameFile);

    let op = new_test_operator(
        Capability::new()
            .with_compose(true)
            .with_compose_with_source_version(true),
    );
    op.compose_with(
        [(
            "from",
            options::ComposeSourceOptions {
                version: Some("version".to_string()),
                ..Default::default()
            },
        )],
        "to",
    )
    .content_type("text/plain")
    .await
    .expect("supported compose options must be forwarded");
}

#[cfg(feature = "blocking")]
#[test]
fn test_blocking_compose_forwards_inputs_and_options() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let op = {
        let _guard = rt.enter();
        crate::blocking::Operator::new(new_test_operator(Capability::new().with_compose(true)))
            .unwrap()
    };

    let metadata = op
        .compose(["a", "a", "b"], "to")
        .expect("compose capability must compose");
    assert_eq!(
        metadata.etag(),
        Some("a,a,b"),
        "mock lists sources in order"
    );

    let err = op
        .compose(
            [(
                "a",
                options::ComposeSourceOptions {
                    version: Some("version".to_string()),
                    ..Default::default()
                },
            )],
            "to",
        )
        .expect_err("source version must require a capability");
    assert_eq!(err.kind(), ErrorKind::Unsupported);

    op.compose_options(
        ["a"],
        "to",
        options::ComposeOptions {
            content_type: Some("text/plain".to_string()),
            ..Default::default()
        },
    )
    .expect("presentation headers are accepted as best-effort options");
}

#[tokio::test]
async fn test_copy_metadata_options_and_error_order() -> Result<()> {
    let cap = Capability::new().with_copy(true);
    let calls = Arc::new(AtomicUsize::new(0));
    let op = Operator::new(MockService {
        capability: cap,
        calls: calls.clone(),
        ..Default::default()
    })?;

    for options in [
        options::CopyOptions {
            user_metadata: Some(HashMap::new()),
            ..Default::default()
        },
        options::CopyOptions {
            content_type: Some(String::new()),
            ..Default::default()
        },
        options::CopyOptions {
            content_language: Some("en".to_owned()),
            ..Default::default()
        },
    ] {
        for to in ["same", "other"] {
            let copy = op.copy_options("/same", to, options.clone()).await;
            let copier = op.copier_options("/same", to, options.clone()).await;
            assert_eq!(copy.unwrap_err().kind(), ErrorKind::ConfigInvalid);
            assert_eq!(copier.unwrap_err().kind(), ErrorKind::ConfigInvalid);
        }
    }

    assert_eq!(
        op.copy("/same", "same").await.unwrap_err().kind(),
        ErrorKind::IsSameFile
    );
    assert_eq!(
        op.copier("/same", "same").await.unwrap_err().kind(),
        ErrorKind::IsSameFile
    );
    let err = op
        .copy_with("same", "same")
        .replace_metadata(true)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.to_string().contains("replace_metadata"));
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    let op = op.layer(crate::layers::CapabilityOverrideLayer::new(|cap| {
        cap.with_copy_with_replace_metadata(true)
            .with_copy_with_source_version(true)
    }));
    let err = op
        .copier_with("same", "same")
        .replace_metadata(true)
        .user_metadata([])
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.to_string().contains("user_metadata"));
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    op.copy_with("same", "same")
        .replace_metadata(true)
        .content_type("text/plain")
        .content_language("en")
        .await?;
    op.copier_with("same", "same")
        .replace_metadata(true)
        .await?
        .close()
        .await?;
    op.copy_with("same", "same").source_version("v1").await?;
    assert_eq!(calls.load(Ordering::Relaxed), 3);
    Ok(())
}

#[tokio::test]
async fn test_version_preconditions_are_forwarded() -> Result<()> {
    let op = new_test_operator(
        Capability::new()
            .with_stat(true)
            .with_stat_with_version(true)
            .with_stat_with_if_version_match(true)
            .with_read(true)
            .with_read_with_if_version_match(true)
            .with_write(true)
            .with_write_with_if_match(true)
            .with_write_with_if_version_match(true)
            .with_delete(true)
            .with_delete_with_if_version_match(true)
            .with_delete_with_if_version_not_match(true)
            .with_copy(true)
            .with_copy_with_if_version_match(true),
    );

    op.stat_with("path").if_version_match("version").await?;
    op.read_with("path").if_version_match("version").await?;
    op.write_with("path", "")
        .if_version_match("version")
        .await?;
    op.delete_with("path").if_version_match("version").await?;
    op.copy_with("from", "to")
        .if_version_match("version")
        .await?;

    op.write_with("path", "")
        .if_match("etag")
        .if_version_match("version")
        .await?;

    op.stat_with("path")
        .version("selected")
        .if_version_match("current")
        .await?;

    op.delete_with("path")
        .if_version_match("matched")
        .if_version_not_match("not-matched")
        .await?;

    Ok(())
}

#[tokio::test]
async fn test_if_not_changed_lowers_before_capability_check() -> Result<()> {
    let op = new_test_operator(
        Capability::new()
            .with_write(true)
            .with_write_with_if_match(true)
            .with_write_with_if_version_match(true)
            .with_delete(true)
            .with_delete_with_if_match(true)
            .with_copy(true)
            .with_copy_with_if_match(true),
    );
    let metadata = {
        let mut metadata = MetadataBuilder::unknown();
        metadata.etag("etag").version("version");
        metadata.build()
    };

    let err = op
        .write_with("path", "")
        .if_not_changed(&MetadataBuilder::unknown().build())
        .await
        .expect_err("metadata without an identity must fail during lowering");
    assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

    op.write_with("path", "")
        .if_match("other-etag")
        .if_version_match("version")
        .if_not_changed(&metadata)
        .await?;

    let err = op
        .write_with("path", "")
        .if_version_match("other-version")
        .if_not_changed(&metadata)
        .await
        .expect_err("different selected version must fail");
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);

    op.copy_with("from", "to")
        .if_match("etag")
        .if_not_changed(&metadata)
        .await?;
    let err = op
        .copy_with("from", "to")
        .if_match("other-etag")
        .if_not_changed(&metadata)
        .await
        .expect_err("different selected etag must fail");
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);

    op.delete_with("path")
        .if_match("etag")
        .if_not_changed(&metadata)
        .await?;
    let err = op
        .delete_with("path")
        .if_match("other-etag")
        .if_not_changed(&metadata)
        .await
        .expect_err("different selected etag must fail");
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);

    let op = new_test_operator(
        Capability::new()
            .with_write(true)
            .with_write_with_if_match(true)
            .with_delete(true)
            .with_delete_with_if_match(true)
            .with_copy(true)
            .with_copy_with_if_match(true)
            .with_compose(true)
            .with_compose_with_if_match(true)
            .with_compose_with_source_if_match(true),
    );

    op.write_with("path", "")
        .if_match("etag")
        .if_not_changed(&metadata)
        .await?;

    op.copy_with("from", "to")
        .if_match("etag")
        .if_not_changed(&metadata)
        .await?;

    op.delete_with("path")
        .if_match("etag")
        .if_not_changed(&metadata)
        .await?;

    op.compose_with(["from"], "to")
        .if_match("etag")
        .if_not_changed(&metadata)
        .await?;

    op.compose(
        [(
            "from",
            options::ComposeSourceOptions {
                if_not_changed: Some(metadata.clone()),
                ..Default::default()
            },
        )],
        "to",
    )
    .await?;

    let err = op
        .compose(
            [(
                "from",
                options::ComposeSourceOptions {
                    if_not_changed: Some(MetadataBuilder::unknown().build()),
                    ..Default::default()
                },
            )],
            "to",
        )
        .await
        .expect_err("source metadata without an identity must fail during lowering");
    assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

    let op = new_test_operator(
        Capability::new()
            .with_write(true)
            .with_delete(true)
            .with_copy(true)
            .with_compose(true),
    );

    let err = op
        .write_with("path", "")
        .if_not_changed(&metadata)
        .await
        .expect_err("the derived write condition must be capability checked");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.to_string().contains("if_match"));

    let err = op
        .copy_with("from", "to")
        .if_not_changed(&metadata)
        .await
        .expect_err("the derived copy condition must be capability checked");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.to_string().contains("if_match"));

    let err = op
        .delete_with("path")
        .if_not_changed(&metadata)
        .await
        .expect_err("the derived delete condition must be capability checked");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.to_string().contains("if_match"));

    let err = op
        .compose_with(["from"], "to")
        .if_not_changed(&metadata)
        .await
        .expect_err("the derived destination condition must be capability checked");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.to_string().contains("if_match"));

    let err = op
        .compose(
            [(
                "from",
                options::ComposeSourceOptions {
                    if_not_changed: Some(metadata),
                    ..Default::default()
                },
            )],
            "to",
        )
        .await
        .expect_err("the derived source condition must be capability checked");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.to_string().contains("source_if_match"));

    Ok(())
}

#[tokio::test]
async fn presign_capabilities_are_independent_of_direct_operations() -> Result<()> {
    use std::time::Duration;

    let expire = Duration::from_secs(60);
    let op = new_test_operator(
        Capability::new()
            .with_read(true)
            .with_write(true)
            .with_stat(true)
            .with_delete(true),
    );
    for result in [
        op.presign_stat("file", expire).await,
        op.presign_read("file", expire).await,
        op.presign_write("file", expire).await,
        op.presign_delete("file", expire).await,
    ] {
        let error = result.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unsupported);
        assert!(error.message().contains("operation presign"));
    }

    let op = new_test_operator(Capability::new().with_presign_read(true));
    let error = op
        .presign_read_with("file", expire)
        .override_content_type("text/plain")
        .await
        .unwrap_err();
    assert_eq!(error.message(), "operation is not supported");
    let error = op.presign_stat("file", expire).await.unwrap_err();
    assert!(error.message().contains("operation presign"));
    Ok(())
}

#[tokio::test]
async fn presign_forwards_stat_and_delete_options() -> Result<()> {
    let service = Arc::new(MockService {
        capability: Capability::new()
            .with_presign_stat(true)
            .with_stat_with_version(true)
            .with_stat_with_if_modified_since(true)
            .with_stat_with_if_unmodified_since(true)
            .with_stat_with_if_version_match(true)
            .with_stat_with_if_version_not_match(true)
            .with_presign_delete(true)
            .with_delete_with_version(true)
            .with_delete_with_if_match(true)
            .with_delete_with_if_none_match(true)
            .with_delete_with_if_version_match(true)
            .with_delete_with_if_version_not_match(true),
        ..Default::default()
    });
    let op = Operator::from_parts(OperationContext::default(), service.clone());
    let expire = Duration::from_secs(60);
    let start = Timestamp::from_second(1_700_000_000)?;
    let end = start + Duration::from_secs(3600);
    for checksum in [true, false] {
        op.presign_stat_with("file", expire)
            .version("v2")
            .if_version_match("v2")
            .if_version_not_match("v1")
            .if_modified_since(start)
            .if_unmodified_since(end)
            .checksum(checksum)
            .await
            .expect_err("mock service rejects presign");
        let Some(PresignOperation::Stat(stat)) = service.last_presign.lock().unwrap().take() else {
            panic!("expected a stat request");
        };
        assert_eq!(stat.version(), Some("v2"));
        assert_eq!(stat.if_version_match(), Some("v2"));
        assert_eq!(stat.if_version_not_match(), Some("v1"));
        assert_eq!(stat.if_modified_since(), Some(start));
        assert_eq!(stat.if_unmodified_since(), Some(end));
        assert_eq!(stat.checksum(), checksum);
    }

    op.presign_delete_with("file", expire)
        .version("v2")
        .if_match("current")
        .if_none_match("old")
        .if_version_match("v2")
        .if_version_not_match("v1")
        .await
        .expect_err("mock service rejects presign");
    let Some(PresignOperation::Delete(delete)) = service.last_presign.lock().unwrap().take() else {
        panic!("expected a delete request");
    };
    assert_eq!(delete.version(), Some("v2"));
    assert_eq!(delete.if_match(), Some("current"));
    assert_eq!(delete.if_none_match(), Some("old"));
    assert_eq!(delete.if_version_match(), Some("v2"));
    assert_eq!(delete.if_version_not_match(), Some("v1"));

    let mut metadata = MetadataBuilder::unknown();
    metadata.etag("current");
    let err = op
        .presign_delete_with("file", expire)
        .if_not_changed(&metadata.build())
        .if_match("old")
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
    Ok(())
}

#[tokio::test]
async fn test_presign_conditions_validate_against_capabilities() {
    let op = new_test_operator(
        Capability::new()
            .with_presign_stat(true)
            .with_presign_read(true)
            .with_presign_delete(true),
    );

    let err = op
        .presign_stat_options(
            "path",
            std::time::Duration::from_secs(60),
            options::StatOptions {
                if_version_match: Some("version".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect_err("presign_stat rejects unsupported stat conditions");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.to_string().contains("if_version_match"));

    let err = op
        .presign_read_options(
            "path",
            std::time::Duration::from_secs(60),
            options::ReadOptions {
                if_match: Some("etag".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect_err("presign_read rejects unsupported read conditions");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.to_string().contains("if_match"));

    let err = op
        .presign_delete_options(
            "path",
            std::time::Duration::from_secs(60),
            options::DeleteOptions {
                if_none_match: Some("etag".to_string()),
                if_version_not_match: Some("version".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect_err("presign_delete rejects unsupported delete conditions");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.to_string().contains("if_none_match"));

    let op = new_test_operator(
        Capability::new()
            .with_presign_stat(true)
            .with_presign_read(true)
            .with_stat_with_if_version_match(true)
            .with_read_with_if_match(true),
    );
    let err = op
        .presign_stat_options(
            "path",
            std::time::Duration::from_secs(60),
            options::StatOptions {
                if_version_match: Some("version".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect_err("mock service rejects presign");
    assert!(err.to_string().contains("operation is not supported"));

    let err = op
        .presign_read_options(
            "path",
            std::time::Duration::from_secs(60),
            options::ReadOptions {
                if_match: Some("etag".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect_err("mock service rejects presign");
    assert!(err.to_string().contains("operation is not supported"));

    let op = new_test_operator(
        Capability::new()
            .with_presign_write(true)
            .with_write_with_if_match(true),
    );
    let err = op
        .presign_write_options(
            "path",
            std::time::Duration::from_secs(60),
            options::WriteOptions {
                if_not_changed: Some({
                    let mut metadata = MetadataBuilder::unknown();
                    metadata.etag("etag");
                    metadata.build()
                }),
                ..Default::default()
            },
        )
        .await
        .expect_err("mock service rejects presign");
    assert!(err.to_string().contains("operation is not supported"));

    let metadata = {
        let mut metadata = MetadataBuilder::unknown();
        metadata.version("version").etag("etag");
        metadata.build()
    };
    let err = op
        .presign_write_options(
            "path",
            std::time::Duration::from_secs(60),
            options::WriteOptions {
                if_not_changed: Some(metadata.clone()),
                ..Default::default()
            },
        )
        .await
        .expect_err("mock service rejects presign");
    assert!(err.to_string().contains("operation is not supported"));

    let op = new_test_operator(
        Capability::new()
            .with_presign_delete(true)
            .with_delete_with_if_match(true),
    );
    let err = op
        .presign_delete_options(
            "path",
            std::time::Duration::from_secs(60),
            options::DeleteOptions {
                if_not_changed: Some(metadata),
                ..Default::default()
            },
        )
        .await
        .expect_err("mock service rejects presign");
    assert!(err.to_string().contains("operation is not supported"));
}

#[tokio::test]
async fn test_rename_with_if_not_exists() {
    let op = new_test_operator(Capability::new().with_rename(true));
    let res = op.rename_with("from", "to").if_not_exists(true).await;
    assert!(res.is_err());
    assert_eq!(res.unwrap_err().kind(), ErrorKind::Unsupported);

    let op = new_test_operator(
        Capability::new()
            .with_rename(true)
            .with_rename_with_if_not_exists(true),
    );
    let res = op.rename_with("from", "to").if_not_exists(true).await;
    assert!(res.is_ok());
}

#[tokio::test]
async fn test_conditional_write_honors_capability_override() {
    // #8640: a conditional write disabled by an outer capability override
    // must fail instead of reaching the service.
    let op = Operator::new(crate::services::Memory::default())
        .unwrap()
        .layer(
            crate::layers::CapabilityOverrideLayer::from_overrides(
                "write_with_if_not_exists=false",
            )
            .unwrap(),
        );
    assert!(!op.info().capability().write_with_if_not_exists());

    let err = op
        .write_with("new", "data")
        .if_not_exists(true)
        .await
        .expect_err("if_not_exists write must fail when overridden off");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(!op.exists("new").await.unwrap());

    let err = op
        .writer_with("new")
        .if_not_exists(true)
        .await
        .expect_err("if_not_exists writer must fail when overridden off");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(!op.exists("new").await.unwrap());

    // The same conditional write still works without the override.
    let op = Operator::new(crate::services::Memory::default()).unwrap();
    assert!(op.info().capability().write_with_if_not_exists());
    op.write_with("new", "data")
        .if_not_exists(true)
        .await
        .expect("if_not_exists write must succeed when supported");
    assert!(op.exists("new").await.unwrap());
}

#[tokio::test]
async fn test_conditional_delete_honors_capability_override() {
    // #8640: the same bypass for deletes; the deleter handle must check too.
    let op = Operator::new(crate::services::Memory::default())
        .unwrap()
        .layer(
            crate::layers::CapabilityOverrideLayer::from_overrides("delete_with_recursive=false")
                .unwrap(),
        );
    assert!(!op.info().capability().delete_with_recursive());

    op.write("dir/file", "data").await.unwrap();
    let err = op
        .delete_with("dir/")
        .recursive(true)
        .await
        .expect_err("recursive delete must fail when overridden off");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(op.exists("dir/file").await.unwrap());

    let mut deleter = op.deleter().await.unwrap();
    let err = deleter
        .delete((
            "dir/".to_string(),
            options::DeleteOptions {
                recursive: true,
                ..Default::default()
            },
        ))
        .await
        .expect_err("recursive delete via handle must fail when overridden off");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(op.exists("dir/file").await.unwrap());

    // Without the override, the recursive delete succeeds.
    let op = Operator::new(crate::services::Memory::default()).unwrap();
    op.write("dir/file", "data").await.unwrap();
    op.delete_with("dir/").recursive(true).await.unwrap();
    assert!(!op.exists("dir/file").await.unwrap());
}

#[tokio::test]
async fn test_presign_write_honors_capability_override() {
    // #8640 follow-up: presigned writes must validate against the
    // effective capability, not just the inner service's.
    let op = new_test_operator(
        Capability::new()
            .with_presign_write(true)
            .with_write_with_if_match(true),
    )
    .layer(
        crate::layers::CapabilityOverrideLayer::from_overrides("write_with_if_match=false")
            .unwrap(),
    );
    assert!(!op.info().capability().write_with_if_match());

    let err = op
        .presign_write_options(
            "path",
            std::time::Duration::from_secs(60),
            options::WriteOptions {
                if_match: Some("etag".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect_err("presigned write with if_match must fail when overridden off");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.to_string().contains("if_match"));

    // Without the override, the presign reaches the service.
    let op = new_test_operator(
        Capability::new()
            .with_presign_write(true)
            .with_write_with_if_match(true),
    );
    let err = op
        .presign_write_options(
            "path",
            std::time::Duration::from_secs(60),
            options::WriteOptions {
                if_match: Some("etag".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect_err("mock service rejects presign");
    assert!(err.to_string().contains("operation is not supported"));
}

#[tokio::test]
async fn test_presign_delete_honors_capability_override() {
    // #8640 follow-up: presigned deletes and conditional deletes must
    // validate against the effective capability.
    let op = new_test_operator(
        Capability::new()
            .with_delete(true)
            .with_presign_delete(true)
            .with_delete_with_if_match(true),
    )
    .layer(
        crate::layers::CapabilityOverrideLayer::from_overrides("delete_with_if_match=false")
            .unwrap(),
    );
    assert!(!op.info().capability().delete_with_if_match());

    let err = op
        .presign_delete_options(
            "path",
            std::time::Duration::from_secs(60),
            options::DeleteOptions {
                if_match: Some("etag".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect_err("presigned delete with if_match must fail when overridden off");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.to_string().contains("if_match"));

    let err = op
        .delete_with("path")
        .if_match("etag")
        .await
        .expect_err("conditional delete must fail when overridden off");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.to_string().contains("if_match"));

    // Without the override, both reach the service.
    let op = new_test_operator(
        Capability::new()
            .with_delete(true)
            .with_presign_delete(true)
            .with_delete_with_if_match(true),
    );
    let err = op
        .presign_delete_options(
            "path",
            std::time::Duration::from_secs(60),
            options::DeleteOptions {
                if_match: Some("etag".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect_err("mock service rejects presign");
    assert!(err.to_string().contains("operation is not supported"));
    op.delete_with("path").if_match("etag").await.unwrap();
}

#[tokio::test]
async fn test_presign_read_compact_size_bounds() {
    let op = new_test_operator(
        Capability::new()
            .with_presign_read(true)
            .with_read_with_version(true),
    );
    let err = op
        .presign_read_options(
            "path",
            Duration::from_secs(60),
            options::ReadOptions {
                version: Some("v".repeat(u16::MAX as usize - 3)),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
}

#[tokio::test]
async fn test_presign_stat_and_read_validate_all_options_and_honor_override() {
    let since = Timestamp::from_second(1_700_000_000).unwrap();

    // Unsupported options fail fast before reaching the service.
    let op = new_test_operator(
        Capability::new()
            .with_presign_stat(true)
            .with_presign_read(true),
    );
    for (name, stat_opts) in [
        (
            "version",
            options::StatOptions {
                version: Some("v1".to_string()),
                ..Default::default()
            },
        ),
        (
            "if_match",
            options::StatOptions {
                if_match: Some("etag".to_string()),
                ..Default::default()
            },
        ),
        (
            "if_none_match",
            options::StatOptions {
                if_none_match: Some("etag".to_string()),
                ..Default::default()
            },
        ),
        (
            "if_version_match",
            options::StatOptions {
                if_version_match: Some("v1".to_string()),
                ..Default::default()
            },
        ),
        (
            "if_version_not_match",
            options::StatOptions {
                if_version_not_match: Some("v1".to_string()),
                ..Default::default()
            },
        ),
        (
            "if_modified_since",
            options::StatOptions {
                if_modified_since: Some(since),
                ..Default::default()
            },
        ),
        (
            "if_unmodified_since",
            options::StatOptions {
                if_unmodified_since: Some(since),
                ..Default::default()
            },
        ),
    ] {
        let err = op
            .presign_stat_options("path", std::time::Duration::from_secs(60), stat_opts)
            .await
            .expect_err(name);
        assert_eq!(err.kind(), ErrorKind::Unsupported, "{name}: {err}");
        assert!(err.to_string().contains(name), "{name}: {err}");
    }

    for (name, read_opts) in [
        (
            "version",
            options::ReadOptions {
                version: Some("v1".to_string()),
                ..Default::default()
            },
        ),
        (
            "if_match",
            options::ReadOptions {
                if_match: Some("etag".to_string()),
                ..Default::default()
            },
        ),
        (
            "if_none_match",
            options::ReadOptions {
                if_none_match: Some("etag".to_string()),
                ..Default::default()
            },
        ),
        (
            "if_version_match",
            options::ReadOptions {
                if_version_match: Some("v1".to_string()),
                ..Default::default()
            },
        ),
        (
            "if_version_not_match",
            options::ReadOptions {
                if_version_not_match: Some("v1".to_string()),
                ..Default::default()
            },
        ),
        (
            "if_modified_since",
            options::ReadOptions {
                if_modified_since: Some(since),
                ..Default::default()
            },
        ),
        (
            "if_unmodified_since",
            options::ReadOptions {
                if_unmodified_since: Some(since),
                ..Default::default()
            },
        ),
    ] {
        let err = op
            .presign_read_options("path", std::time::Duration::from_secs(60), read_opts)
            .await
            .expect_err(name);
        assert_eq!(err.kind(), ErrorKind::Unsupported, "{name}: {err}");
        assert!(err.to_string().contains(name), "{name}: {err}");
    }

    // CapabilityOverrideLayer disabling stat_with_version / read_with_version
    // rejects presign_stat / presign_read before reaching the service.
    let op = new_test_operator(
        Capability::new()
            .with_presign_stat(true)
            .with_presign_read(true)
            .with_stat_with_version(true)
            .with_read_with_version(true),
    )
    .layer(
        crate::layers::CapabilityOverrideLayer::from_overrides(
            "stat_with_version=false,read_with_version=false",
        )
        .unwrap(),
    );

    let err = op
        .presign_stat_options(
            "path",
            std::time::Duration::from_secs(60),
            options::StatOptions {
                version: Some("v1".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect_err("presign_stat must honor CapabilityOverrideLayer");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.to_string().contains("version"));

    let err = op
        .presign_read_options(
            "path",
            std::time::Duration::from_secs(60),
            options::ReadOptions {
                version: Some("v1".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect_err("presign_read must honor CapabilityOverrideLayer");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.to_string().contains("version"));
}
