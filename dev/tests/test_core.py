# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

from pathlib import Path

from odev.lint import core


def write(root: Path, rel: str, content: str) -> Path:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    return path


def test_core_no_thread_local(tmp_path):
    write(
        tmp_path,
        "layers/timeout.rs",
        """
std::thread_local! {
    static ACTIVE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}
thread_local! {
    static OTHER: u8 = 0;
}
// thread_local! { static COMMENTED: u8 = 0; }
const DOC: &str = "thread_local! { static LIT: u8 = 0; }";
#[cfg(test)]
mod tests {
    thread_local! {
        static TEST_ONLY: u8 = 0;
    }
}
""",
    )
    findings = list(core.check([core.NO_THREAD_LOCAL], tmp_path))
    assert len(findings) == 2
    assert all(rule == core.NO_THREAD_LOCAL for rule, _ in findings)
    assert [v.location.rsplit(":", 1)[1] for _, v in findings] == ["2", "5"]


def test_core_ops_no_sync_primitives(tmp_path):
    write(
        tmp_path,
        "raw/ops.rs",
        """
use std::sync::{Arc, Mutex as Lock};
use std::sync::atomic::AtomicBool;
use ::{std::cell::Cell};

pub struct OpWrite {
    backchannel: Option<Arc<Mutex<usize>>>,
    flag: AtomicU64,
}

impl OpWrite {
    fn touch() {
        let _ = RwLock::new(1);
        let _ = std::cell::Cell::new(0);
        let _ = Mutex::<u8>::new(0);
    }
}

// Mutex<u8> in comment is ignored.
const TEXT: &str = "OnceLock<u8>";

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    fn ok() {
        let _ = Mutex::new(1);
    }
}
""",
    )
    # Non-ops files are allowed to use synchronization primitives.
    write(
        tmp_path,
        "types/context/read.rs",
        """
use std::sync::OnceLock;
pub struct ReadContext { meta: OnceLock<usize> }
""",
    )
    findings = list(core.check([core.OPS_NO_SYNC], tmp_path))
    assert all(rule == core.OPS_NO_SYNC for rule, _ in findings)
    lines = [int(v.location.rsplit(":", 1)[1]) for _, v in findings]
    assert lines == [2, 3, 4, 7, 8, 13, 14, 15]


def test_core_oio_no_public_handles(tmp_path):
    write(
        tmp_path,
        "raw/oio/write/api.rs",
        """
use crate::Reader as PublicReader;
use crate::types::write::Writer;
use crate::types::context::read::ReadContext;
use crate::types::resume::session_write_resume_token;
use crate::raw::oio;

pub trait Write {
    fn bad_direct(&mut self, r: crate::Reader);
    fn bad_context(&mut self, ctx: crate::types::WriteContext);
    fn bad_call(&mut self) {
        let _ = crate::Reader::new();
        let _ = crate::types::write::Writer::<u8>::new();
    }
    fn good_oio(&mut self, r: std::sync::Arc<dyn oio::ReadDyn>, buf: crate::Buffer);
}

#[cfg(test)]
mod tests {
    use crate::Reader;
}
""",
    )
    findings = list(core.check([core.OIO_NO_PUBLIC_HANDLES], tmp_path))
    assert all(rule == core.OIO_NO_PUBLIC_HANDLES for rule, _ in findings)
    lines = [int(v.location.rsplit(":", 1)[1]) for _, v in findings]
    assert lines == [2, 3, 4, 9, 10, 12, 13]


def test_core_no_vendor_protocol_names(tmp_path):
    write(
        tmp_path,
        "types/write/resume.rs",
        """
pub enum WriteResumeState {
    Multipart,
    Session { session: String, offset: u64 },
    GcsResumable { session_uri: String },
    OneDriveSession,
}

pub trait Write {
    type S3Receipt;
    fn s3_complete(&mut self);
}

pub fn gcs_write_resume_token() {}
pub fn azblob_block_id() {}

// Ordinary English words and string literals must not trigger false positives.
pub fn observed_at() -> usize { 0 }
pub fn cost_budget() -> usize { 0 }
pub const HEADER: &str = "x-amz-s3session-token";

#[cfg(test)]
mod tests {
    fn s3_mock_helper() {}
}
""",
    )
    # services/memory is outside raw/ and types/.
    write(tmp_path, "services/memory/backend.rs", "pub fn gcs_like() {}\n")
    findings = list(core.check([core.NO_VENDOR_NAMES], tmp_path))
    assert all(rule == core.NO_VENDOR_NAMES for rule, _ in findings)
    lines = [int(v.location.rsplit(":", 1)[1]) for _, v in findings]
    assert lines == [5, 6, 10, 11, 14, 15]
