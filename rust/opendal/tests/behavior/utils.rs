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

use std::collections::BTreeSet;
use std::panic::AssertUnwindSafe;

use futures::FutureExt;

use opendal::*;
use rand::distr::uniform::SampleRange;
use rand::prelude::*;
use rand::rng;
use sha2::Digest;
use sha2::Sha256;

const DEFAULT_CONTENT_MAX_SIZE: usize = 4 * 1024 * 1024;

// A gzip representation of "hello".
pub(crate) const GZIP_HELLO: &[u8] = &[
    31, 139, 8, 0, 0, 0, 0, 0, 2, 3, 203, 72, 205, 201, 201, 7, 0, 134, 166, 16, 54, 5, 0, 0, 0,
];

// These services use the S3 connector and share its response-override contract.
pub fn uses_s3_presign(op: &Operator) -> bool {
    matches!(op.info().scheme(), "s3" | "oci" | "r2" | "supabase")
}

pub(crate) async fn stat_and_check_contents(
    op: &Operator,
    path: &str,
    contents: &Buffer,
) -> anyhow::Result<Metadata> {
    let metadata = op.stat(path).await?;
    assert!(metadata.is_file());
    assert_eq!(metadata.content_length(), contents.len() as u64);
    assert_eq!(op.read(path).await?.to_bytes(), contents.to_bytes());
    Ok(metadata)
}

pub(crate) async fn assert_presentation_header(
    metadata: &Metadata,
    field: fn(&Metadata) -> Option<&str>,
    requested: &str,
    require_persistence: bool,
    unhinted: impl AsyncFnOnce() -> anyhow::Result<Metadata>,
) -> anyhow::Result<()> {
    let actual = field(metadata);
    if require_persistence {
        assert_eq!(actual, Some(requested));
    } else if let Some(actual) = actual
        && actual != requested
    {
        let metadata = unhinted().await?;
        assert_eq!(
            Some(actual),
            field(&metadata),
            "stat should return the requested header ({requested:?}) or the service default"
        );
    }
    Ok(())
}

pub fn sha256_digest(data: impl AsRef<[u8]>) -> String {
    use std::fmt::Write;

    let digest = Sha256::digest(data);
    let mut output = String::with_capacity(digest.len() * 2);
    for byte in digest {
        write!(&mut output, "{byte:02x}").expect("writing to String must succeed");
    }
    output
}

pub fn gen_bytes_with_range(range: impl SampleRange<usize>) -> (Vec<u8>, usize) {
    let mut rng = rng();

    let size = rng.random_range(range);
    let mut content = vec![0; size];
    rng.fill_bytes(&mut content);

    (content, size)
}

pub fn gen_bytes(cap: Capability) -> (Vec<u8>, usize) {
    gen_bytes_with_range(1..content_max_size(cap))
}

pub fn gen_fixed_bytes(size: usize) -> Vec<u8> {
    let (content, _) = gen_bytes_with_range(size..=size);

    content
}

pub fn gen_offset_length(size: usize) -> (u64, u64) {
    // A one-byte file has no non-empty partial range.
    if size == 1 {
        return (0, 1);
    }

    let mut rng = rng();
    let offset = rng.random_range(0..size - 1);
    let length = rng.random_range(1..(size - offset));

    (offset as u64, length as u64)
}

pub(crate) type AsyncRun = Box<
    dyn FnOnce(Operator, &mut Fixture) -> futures::future::LocalBoxFuture<'_, anyhow::Result<()>>
        + Send,
>;

pub(crate) struct Case<F = AsyncRun> {
    pub name: String,
    // Some legacy cases predate the portable specifications.
    pub spec: Option<&'static str>,
    pub requires: bool,
    pub run: F,
}

macro_rules! case {
    // The dev coverage test reads these targets. Only requirements affect dispatch.
    ($test:ident, covers($($flag:ident),+), covers($($more:ident),+), $($args:tt)*) => {
        compile_error!("use a single covers(...) group per case")
    };
    ($test:ident, covers($($flag:ident),+), $($args:tt)*) => {
        case!($test, $($args)*)
    };
    ($test:ident, $requires:expr $(,)?) => {
        case!($test, $requires, None)
    };
    ($test:ident, $requires:expr, $spec:literal $(,)?) => {
        case!($test, $requires, Some($spec))
    };
    ($test:ident, $requires:expr, $spec:expr $(,)?) => {
        Case::<AsyncRun> {
            name: stringify!($test).into(),
            spec: $spec,
            requires: $requires,
            run: Box::new(|op, fixture| Box::pin($test(op, fixture))),
        }
    };
}

pub(crate) async fn run_case(op: Operator, run: AsyncRun) -> anyhow::Result<()> {
    let mut fixture = Fixture::default();
    let result = AssertUnwindSafe(async { run(op.clone(), &mut fixture).await })
        .catch_unwind()
        .await;
    fixture.finish(&op, result).await
}

#[derive(Default)]
pub struct Fixture {
    paths: BTreeSet<String>,
    deferred: Vec<futures::future::LocalBoxFuture<'static, anyhow::Result<()>>>,
}

impl Fixture {
    /// Register a path under a unique top-level name before attempting the mutation.
    pub fn track(&mut self, path: String) -> String {
        // Writes can create implicit directories even if the operation later fails.
        for (index, _) in path.match_indices('/') {
            self.paths.insert(path[..=index].to_owned());
        }
        self.paths.insert(path.clone());
        path
    }

    /// Version inventories need explicit cleanup. A plain delete can leave a new marker.
    pub fn defer(&mut self, cleanup: impl Future<Output = anyhow::Result<()>> + 'static) {
        self.deferred.push(cleanup.boxed_local());
    }

    /// Create a new dir path
    pub fn new_dir_path(&mut self) -> String {
        self.track(format!("{}/", uuid::Uuid::new_v4()))
    }

    /// Create a new file path
    pub fn new_file_path(&mut self) -> String {
        self.track(format!("{}", uuid::Uuid::new_v4()))
    }

    /// Create a new file with random content
    pub fn new_file(&mut self, op: impl Into<Operator>) -> (String, Vec<u8>, usize) {
        let max_size = content_max_size(op.into().info().capability());

        self.new_file_with_range(uuid::Uuid::new_v4().to_string(), 1..max_size)
    }

    pub fn new_file_with_path(
        &mut self,
        op: impl Into<Operator>,
        path: &str,
    ) -> (String, Vec<u8>, usize) {
        let max_size = content_max_size(op.into().info().capability());

        self.new_file_with_range(path, 1..max_size)
    }

    /// Create a new file with random content in range.
    fn new_file_with_range(
        &mut self,
        path: impl Into<String>,
        range: impl SampleRange<usize>,
    ) -> (String, Vec<u8>, usize) {
        let path = self.track(path.into());

        let mut rng = rng();

        let size = rng.random_range(range);
        let mut content = vec![0; size];
        rng.fill_bytes(&mut content);

        (path, content, size)
    }

    pub async fn finish(
        self,
        op: &Operator,
        result: std::thread::Result<anyhow::Result<()>>,
    ) -> anyhow::Result<()> {
        let mut failures = Vec::new();
        for cleanup in self.deferred {
            if let Err(err) = cleanup.await {
                failures.push(format!("{err:#}"));
            }
        }
        if op.info().capability().delete() {
            // A directory sorts before its children. Reverse the order so each
            // non-recursive delete touches only an owned, empty directory.
            for path in self.paths.into_iter().rev() {
                if let Err(err) = op.delete(&path).await {
                    failures.push(format!("{path}: {err:#}"));
                }
            }
        }
        if !failures.is_empty() {
            let message = format!("fixture cleanup failed: {}", failures.join(", "));
            match result {
                Ok(Ok(())) => anyhow::bail!(message),
                Ok(Err(err)) => anyhow::bail!("{err:#}\n{message}"),
                Err(panic) => {
                    eprintln!("{message}");
                    std::panic::resume_unwind(panic);
                }
            }
        }
        result.unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    }
}

fn content_max_size(cap: Capability) -> usize {
    cap.write_total_max_size()
        .map_or(DEFAULT_CONTENT_MAX_SIZE, |size| {
            size.min(DEFAULT_CONTENT_MAX_SIZE as u64) as usize
        })
}
