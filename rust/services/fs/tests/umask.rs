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

//! Process-isolated `umask` regression tests for `copy`.
//!
//! These live in a dedicated single-test integration target so mutating the
//! process-global `umask` cannot race with other tests running in parallel.

#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;

use opendal_core::Operator;
use opendal_service_fs::Fs;

struct UmaskGuard(libc::mode_t);

impl UmaskGuard {
    fn set(mask: libc::mode_t) -> Self {
        // SAFETY: `umask` is always safe to call; this integration binary runs
        // a single test function so no concurrent threads rely on the umask.
        Self(unsafe { libc::umask(mask) })
    }
}

impl Drop for UmaskGuard {
    fn drop(&mut self) {
        // SAFETY: Restores the previous process umask captured on entry.
        unsafe {
            libc::umask(self.0);
        }
    }
}

#[tokio::test]
async fn test_umask_preserves_copy_permissions() {
    let temp_dir = tempfile::tempdir().unwrap();
    let root = temp_dir.path();
    let op = Operator::new(Fs::default().root(root.to_str().unwrap())).unwrap();

    // Under umask 022, copying a 0600 file must keep 0600 (not expose 0644),
    // and copying a 0755 executable must keep its executable bits.
    let _guard = UmaskGuard::set(0o022);

    for (name, mode) in [("private.txt", 0o600), ("exec.sh", 0o755)] {
        let src = root.join(name);
        std::fs::write(&src, b"data").unwrap();
        std::fs::set_permissions(&src, std::fs::Permissions::from_mode(mode)).unwrap();

        let dst = format!("copied_{name}");
        op.copy(name, &dst).await.unwrap();
        let got = std::fs::metadata(root.join(&dst))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(got, mode, "{name}: expected {mode:o}, got {got:o}");
    }

    // Overwriting an existing permissive (0644) file with a 0600 source must
    // tighten the destination permissions to 0600.
    let existing = root.join("existing_public.txt");
    std::fs::write(&existing, b"old public").unwrap();
    std::fs::set_permissions(&existing, std::fs::Permissions::from_mode(0o644)).unwrap();
    op.copy("private.txt", "existing_public.txt").await.unwrap();
    let got = std::fs::metadata(&existing).unwrap().permissions().mode() & 0o777;
    assert_eq!(got, 0o600, "overwritten destination must tighten to 0600");
}
