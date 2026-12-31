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

pub fn tests(op: &Operator, tests: &mut Vec<Case>) {
    let cap = op.info().capability();

    tests.push(case!(
        test_create_dir,
        covers(create_dir),
        cap.create_dir() && cap.stat()
    ));
}

/// Create dir with dir path should succeed.
pub async fn test_create_dir(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let path = fixture.new_dir_path();

    op.create_dir(path.trim_end_matches('/')).await?;

    let meta = op.stat(&path).await?;
    assert_eq!(meta.mode(), EntryMode::DIR);

    op.create_dir(&path).await?;
    assert_eq!(op.stat(&path).await?.mode(), EntryMode::DIR);
    Ok(())
}
