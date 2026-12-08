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

use anyhow::Result;

use crate::*;

pub fn tests(op: &Operator, tests: &mut Vec<Trial>) {
    let cap = op.info().capability();

    if cap.read() && cap.write() && cap.compose() {
        tests.extend(blocking_trials!(op, test_blocking_compose_ordered_sources));
    }

    if cap.read()
        && cap.write()
        && cap.stat()
        && cap.compose()
        && cap.compose_with_if_version_match()
    {
        tests.extend(blocking_trials!(
            op,
            test_blocking_compose_with_stale_version
        ));
    }
}

pub fn test_blocking_compose_ordered_sources(op: blocking::Operator) -> Result<()> {
    let first = TEST_FIXTURE.new_file_path();
    let second = TEST_FIXTURE.new_file_path();
    let target = TEST_FIXTURE.new_file_path();

    op.write(&first, "a")?;
    op.write(&second, "bc")?;

    let metadata = op.compose([first.as_str(), first.as_str(), second.as_str()], &target)?;

    assert_eq!(metadata.content_length(), 4);
    assert_eq!(op.read(&target)?.to_bytes().as_ref(), b"aabc");
    Ok(())
}

pub fn test_blocking_compose_with_stale_version(op: blocking::Operator) -> Result<()> {
    let source = TEST_FIXTURE.new_file_path();
    let target = TEST_FIXTURE.new_file_path();

    op.write(&source, "new")?;
    op.write(&target, "old")?;
    let stale = op.stat(&target)?;
    let version = stale
        .version()
        .expect("version match capability requires stat to return a version");
    op.write(&target, "replacement")?;

    let err = op
        .compose_options(
            [source.as_str()],
            &target,
            options::ComposeOptions {
                if_version_match: Some(version.to_string()),
                ..Default::default()
            },
        )
        .expect_err("a stale destination version must fail");
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
    assert_eq!(op.read(&target)?.to_bytes().as_ref(), b"replacement");
    Ok(())
}
