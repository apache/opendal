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

use std::sync::{Arc, Mutex};

use opendal_core::raw::*;
use opendal_core::*;

#[derive(Default)]
struct MockService {
    capability: Capability,
    list: Option<fn(OpList) -> Result<MockLister>>,
    writer: Mutex<Option<oio::Writer>>,
}

impl std::fmt::Debug for MockService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MockService").finish_non_exhaustive()
    }
}

impl Builder for MockService {
    type Config = ();

    fn build(self) -> Result<impl Service> {
        Ok(self)
    }
}

impl Service for MockService {
    type Reader = ();
    type Writer = oio::Writer;
    type Lister = MockLister;
    type Deleter = ();
    type Copier = ();
    type Composer = MockComposer;

    fn info(&self) -> ServiceInfo {
        ServiceInfo::with_scheme("mock")
    }

    fn capability(&self) -> Capability {
        self.capability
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
        ().create_dir(ctx, path, args).await
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        ().stat(ctx, path, args).await
    }

    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<()> {
        ().read(ctx, path, args)
    }

    fn write(&self, _: &OperationContext, _: &str, _: OpWrite) -> Result<Self::Writer> {
        Ok(self
            .writer
            .lock()
            .unwrap()
            .take()
            .expect("missing test writer"))
    }

    fn delete(&self, ctx: &OperationContext) -> Result<()> {
        ().delete(ctx)
    }

    fn list(&self, _: &OperationContext, _: &str, args: OpList) -> Result<MockLister> {
        self.list.expect("missing test list")(args)
    }

    fn copy(&self, ctx: &OperationContext, from: &str, to: &str, args: OpCopy) -> Result<()> {
        ().copy(ctx, from, to, args)
    }

    fn compose(&self, _: &OperationContext, _: &str, args: OpCompose) -> Result<MockComposer> {
        Ok(MockComposer {
            sources: Vec::new(),
            content_type: args.content_type().map(str::to_owned),
        })
    }

    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        ().rename(ctx, from, to, args).await
    }

    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> Result<RpPresign> {
        ().presign(ctx, path, args).await
    }
}

pub(crate) fn operator_with_writer(writer: impl oio::Write + 'static) -> Result<crate::Operator> {
    let service = MockService {
        capability: Capability::new()
            .with_write(true)
            .with_write_can_multi(true),
        writer: Mutex::new(Some(Box::new(writer))),
        ..Default::default()
    };
    crate::Operator::new(Operator::from_parts(
        OperationContext::default(),
        Arc::new(service),
    ))
}

struct MockLister(Option<Result<oio::Entry>>);

impl oio::List for MockLister {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        self.0.take().transpose()
    }
}

#[test]
fn blocking_adapters_implement_expected_traits() {
    fn check<T: Unpin + Send + Sync + 'static>() {}
    check::<crate::StdBytesIterator>();
    check::<crate::StdReader>();
    check::<crate::StdWriter>();
}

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
            crate::Operator::new(op)?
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

struct MockComposer {
    sources: Vec<String>,
    content_type: Option<String>,
}

impl oio::Compose for MockComposer {
    async fn compose(&mut self, path: &str, _: OpRead) -> Result<()> {
        self.sources.push(path.to_string());
        Ok(())
    }

    async fn close(&mut self) -> Result<Metadata> {
        let mut metadata = MetadataBuilder::file(self.sources.len() as u64);
        metadata.etag(self.sources.join(","));
        if let Some(content_type) = &self.content_type {
            metadata.content_type(content_type);
        }
        Ok(metadata.build())
    }
}

#[test]
fn test_blocking_compose_forwards_inputs_and_options() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let op = {
        let _guard = rt.enter();
        crate::Operator::new(
            Operator::new(MockService {
                capability: Capability::new().with_compose(true),
                ..Default::default()
            })
            .unwrap(),
        )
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

    let mut source = options::ComposeSourceOptions::default();
    source.version = Some("version".to_string());
    let err = op
        .compose([("a", source)], "to")
        .expect_err("source version must require a capability");
    assert_eq!(err.kind(), ErrorKind::Unsupported);

    let mut options = options::ComposeOptions::default();
    options.content_type = Some("text/plain".to_string());
    let metadata = op
        .compose_options(["a"], "to", options)
        .expect("presentation headers are accepted as best-effort options");
    assert_eq!(metadata.content_type(), Some("text/plain"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_blocking_read_options_limit() -> Result<()> {
    let op = Operator::new(services::Memory::default())?;
    op.write("file", "data").await?;
    let op = crate::Operator::new(op)?;
    let buf = tokio::task::spawn_blocking(move || {
        let mut options = options::ReadOptions::default();
        options.range = BytesRange::from(2..);
        options.limit = Some(u64::MAX);
        op.read_options("file", options)
    })
    .await
    .expect("blocking read task must complete")?;
    assert_eq!(buf.to_bytes(), "ta");
    Ok(())
}

#[test]
fn test_write_inputs() -> Result<()> {
    #[derive(Default)]
    struct RangeWriter(Buffer);

    impl oio::Write for RangeWriter {
        async fn write(&mut self, _: Buffer) -> Result<()> {
            panic!("reader input must reach write_source")
        }

        async fn write_source(
            &mut self,
            reader: Arc<dyn oio::ReadDyn>,
            range: std::ops::Range<u64>,
        ) -> Result<()> {
            (_, self.0) = oio::Read::read(&reader, range.into()).await?;
            Ok(())
        }

        async fn close(&mut self) -> Result<Metadata> {
            assert_eq!(self.0.to_bytes(), "at");
            Ok(MetadataBuilder::file(self.0.len() as u64).build())
        }

        async fn abort(&mut self) -> Result<()> {
            Ok(())
        }
    }

    let rt = tokio::runtime::Runtime::new().unwrap();
    let source = Operator::new(services::Memory::default())?;
    let (op, first, second) = {
        let _guard = rt.enter();
        (
            crate::Operator::new(source.clone())?,
            operator_with_writer(RangeWriter::default())?,
            operator_with_writer(RangeWriter::default())?,
        )
    };

    op.write("file", "data")?;
    first.write("out", (op.reader("file")?, 1..3))?;
    let reader = rt.block_on(source.reader("file"))?;
    second.write_options("out", (reader, 1..3), Default::default())?;

    op.write("other", WriteInput::from_buffer("other data"))?;
    assert_eq!(op.read("other")?.to_bytes(), "other data");
    Ok(())
}

#[test]
fn test_blocking_into_std_write_terminal_drops_in_tokio_runtime() -> Result<()> {
    use std::sync::atomic::{AtomicBool, Ordering};

    struct DropCheckWriter {
        inner: oio::Writer,
        fail_abort: bool,
        dropped: Arc<AtomicBool>,
        dropped_in_runtime: Arc<AtomicBool>,
    }

    impl oio::Write for DropCheckWriter {
        async fn write(&mut self, bs: Buffer) -> Result<()> {
            self.inner.write(bs).await
        }

        async fn close(&mut self) -> Result<Metadata> {
            self.inner.close().await
        }

        async fn abort(&mut self) -> Result<()> {
            if self.fail_abort {
                return Err(Error::new(ErrorKind::Unexpected, "abort failed"));
            }
            self.inner.abort().await
        }
    }

    impl Drop for DropCheckWriter {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
            self.dropped_in_runtime.store(
                tokio::runtime::Handle::try_current().is_ok(),
                Ordering::SeqCst,
            );
        }
    }

    for case in ["close", "abort_ok", "abort_err"] {
        let dropped = Arc::new(AtomicBool::new(false));
        let dropped_in_runtime = Arc::new(AtomicBool::new(false));

        let op = Operator::new(services::Memory::default())?;
        let (ctx, inner) = op.into_parts();
        let writer = DropCheckWriter {
            inner: inner.write(&ctx, "target", OpWrite::new())?,
            fail_abort: case == "abort_err",
            dropped: dropped.clone(),
            dropped_in_runtime: dropped_in_runtime.clone(),
        };
        let rt = tokio::runtime::Runtime::new().unwrap();
        let blocking_op = {
            let _guard = rt.enter();
            operator_with_writer(writer)?
        };

        let mut w = blocking_op.writer(&format!("std-drop-{case}"))?;
        w.write("old")?;
        match case {
            "close" => {
                w.close()?;
            }
            "abort_ok" => {
                w.abort()?;
            }
            "abort_err" => {
                assert!(w.abort().is_err());
            }
            _ => unreachable!(),
        }

        // Converting a terminal writer on a non-runtime thread must not drop it there;
        // StdWriter::drop handles the final drop inside self.handle.block_on(...).
        let std_w = w.into_std_write();
        assert!(!dropped.load(Ordering::SeqCst), "case={case}");
        drop(std_w);
        assert!(dropped.load(Ordering::SeqCst), "case={case}");
        assert!(dropped_in_runtime.load(Ordering::SeqCst), "case={case}");
    }

    Ok(())
}
