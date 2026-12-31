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

type BlockingCase = Case<fn(blocking::Operator, &mut Fixture) -> Result<()>>;

pub fn tests(op: &Operator) -> [BlockingCase; 2] {
    let cap = op.info().capability();
    let compose = cap.read() && cap.write() && cap.compose();
    [
        Case {
            name: stringify!(test_blocking_compose_ordered_sources).into(),
            spec: Some("metadata#content-length"),
            requires: compose,
            run: test_blocking_compose_ordered_sources,
        },
        Case {
            name: stringify!(test_blocking_compose_with_stale_version).into(),
            spec: Some("conditional-operations#behavior-when-the-file-exists"),
            requires: compose && cap.stat() && cap.compose_with_if_version_match(),
            run: test_blocking_compose_with_stale_version,
        },
    ]
}

pub fn test_blocking_compose_ordered_sources(
    op: blocking::Operator,
    fixture: &mut Fixture,
) -> Result<()> {
    let first = fixture.new_file_path();
    let second = fixture.new_file_path();
    let target = fixture.new_file_path();

    op.write(&first, "a")?;
    op.write(&second, "bc")?;

    let metadata = op.compose([first.as_str(), first.as_str(), second.as_str()], &target)?;

    assert_eq!(metadata.content_length(), 4);
    assert_eq!(op.read(&target)?.to_bytes().as_ref(), b"aabc");
    Ok(())
}

pub fn test_blocking_compose_with_stale_version(
    op: blocking::Operator,
    fixture: &mut Fixture,
) -> Result<()> {
    let source = fixture.new_file_path();
    let target = fixture.new_file_path();

    op.write(&source, "new")?;
    op.write(&target, "old")?;
    let stale = op.stat(&target)?;
    let version = stale
        .version()
        .expect("version match capability requires stat to return a version");
    op.write(&target, "replacement")?;

    let err = op
        .compose_options([source.as_str()], &target, {
            let mut options = options::ComposeOptions::default();
            options.if_version_match = Some(version.to_string());
            options
        })
        .expect_err("a stale destination version must fail");
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
    assert_eq!(op.read(&target)?.to_bytes().as_ref(), b"replacement");
    Ok(())
}
