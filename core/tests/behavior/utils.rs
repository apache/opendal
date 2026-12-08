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

use std::mem;
use std::sync::Mutex;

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

pub fn aws_s3_checksum_fixture(op: &Operator) -> bool {
    op.info().scheme() == "s3"
        && std::env::var("OPENDAL_TEST_AWS_S3_CHECKSUMS").as_deref() == Ok("true")
}

// These services use the S3 connector and share its response-override contract.
pub fn uses_s3_presign(op: &Operator) -> bool {
    matches!(
        op.info().scheme(),
        "s3" | "akamai"
            | "b2-s3"
            | "ceph-rgw"
            | "cos-s3"
            | "exoscale"
            | "garage"
            | "gcs-s3"
            | "hetzner"
            | "ibm-cos"
            | "idrive-e2"
            | "ionos"
            | "lakefs-s3"
            | "minio"
            | "neon"
            | "obs-s3"
            | "oci"
            | "oss-s3"
            | "ovhcloud"
            | "qingstor"
            | "r2"
            | "rustfs"
            | "scaleway"
            | "seaweedfs"
            | "spaces"
            | "storj"
            | "supabase"
            | "swift-s3api"
            | "tigris"
            | "tos-s3"
            | "wasabi"
    )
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

#[macro_export]
macro_rules! async_trials {
    ($op:ident, $($test:ident),*) => {
        vec![$(
            $crate::build_async_trial(stringify!($test), $op, $test),
        )*]
    };
}

#[macro_export]
macro_rules! blocking_trials {
    ($op:ident, $($test:ident),*) => {
        vec![$(
            $crate::build_blocking_trial(stringify!($test), $op, $test),
        )*]
    };
}

pub struct Fixture {
    pub paths: Mutex<Vec<String>>,
}

impl Default for Fixture {
    fn default() -> Self {
        Self::new()
    }
}

impl Fixture {
    /// Create a new fixture
    pub const fn new() -> Self {
        Self {
            paths: Mutex::new(vec![]),
        }
    }

    /// Add a path.
    pub fn add_path(&self, path: String) {
        self.paths.lock().unwrap().push(path);
    }

    /// Create a new dir path
    pub fn new_dir_path(&self) -> String {
        let path = format!("{}/", uuid::Uuid::new_v4());
        self.add_path(path.clone());

        path
    }

    /// Create a new file path
    pub fn new_file_path(&self) -> String {
        let path = format!("{}", uuid::Uuid::new_v4());
        self.add_path(path.clone());

        path
    }

    /// Create a new file with random content
    pub fn new_file(&self, op: impl Into<Operator>) -> (String, Vec<u8>, usize) {
        let max_size = content_max_size(op.into().info().capability());

        self.new_file_with_range(uuid::Uuid::new_v4().to_string(), 1..max_size)
    }

    pub fn new_file_with_path(
        &self,
        op: impl Into<Operator>,
        path: &str,
    ) -> (String, Vec<u8>, usize) {
        let max_size = content_max_size(op.into().info().capability());

        self.new_file_with_range(path, 1..max_size)
    }

    /// Create a new file with random content in range.
    fn new_file_with_range(
        &self,
        path: impl Into<String>,
        range: impl SampleRange<usize>,
    ) -> (String, Vec<u8>, usize) {
        let path = path.into();
        self.add_path(path.clone());

        let mut rng = rng();

        let size = rng.random_range(range);
        let mut content = vec![0; size];
        rng.fill_bytes(&mut content);

        (path, content, size)
    }

    /// Perform cleanup
    pub async fn cleanup(&self, op: impl Into<Operator>) {
        let op = op.into();
        // Don't cleanup data if delete is not supported
        if !op.info().capability().delete() {
            return;
        }

        let paths: Vec<_> = mem::take(self.paths.lock().unwrap().as_mut());
        // Don't call delete if paths is empty
        if paths.is_empty() {
            return;
        }

        // We try our best to clean up fixtures, but won't panic if failed.
        let _ = op.delete_iter(paths).await;
    }
}

fn content_max_size(cap: Capability) -> usize {
    cap.write_total_max_size()
        .map_or(DEFAULT_CONTENT_MAX_SIZE, |size| {
            size.min(DEFAULT_CONTENT_MAX_SIZE as u64) as usize
        })
}
