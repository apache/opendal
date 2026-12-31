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
    let rename = cap.read() && cap.write() && cap.rename();

    tests.extend([
        case!(test_rename_file, covers(rename), rename),
        case!(test_rename_non_existing_source, rename),
        case!(test_rename_source_dir, rename && cap.create_dir()),
        case!(test_rename_target_dir, rename && cap.create_dir()),
        case!(test_rename_self, rename),
        case!(test_rename_nested, rename),
        case!(test_rename_overwrite, rename),
        case!(
            test_rename_with_if_not_exists,
            covers(rename_with_if_not_exists),
            rename && cap.rename_with_if_not_exists(),
            "conditional-operations"
        ),
        case!(
            test_rename_with_if_not_exists_nested,
            rename && cap.rename_with_if_not_exists(),
            "conditional-operations"
        ),
        case!(
            test_rename_with_if_not_exists_returns_condition_not_match,
            rename && cap.rename_with_if_not_exists(),
            "conditional-operations"
        ),
        case!(
            test_rename_with_if_not_exists_race,
            rename && cap.rename_with_if_not_exists(),
            "conditional-operations"
        ),
    ]);
}

/// Rename a file and test with stat.
pub async fn test_rename_file(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let source_path = fixture.new_file_path();
    let (source_content, _) = gen_bytes(op.info().capability());

    op.write(&source_path, source_content.clone()).await?;

    let target_path = fixture.new_file_path();

    op.rename(&source_path, &target_path).await?;

    let err = op.stat(&source_path).await.expect_err("stat must fail");
    assert_eq!(err.kind(), ErrorKind::NotFound);

    let target_content = op
        .read(&target_path)
        .await
        .expect("read must succeed")
        .to_bytes();
    assert_eq!(
        sha256_digest(target_content),
        sha256_digest(&source_content),
    );

    Ok(())
}

/// Rename a nonexistent source should return an error.
pub async fn test_rename_non_existing_source(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let source_path = fixture.new_file_path();
    let target_path = fixture.new_file_path();

    let err = op
        .rename(&source_path, &target_path)
        .await
        .expect_err("rename must fail");
    assert_eq!(err.kind(), ErrorKind::NotFound);
    Ok(())
}

/// Rename a dir as source should return an error.
pub async fn test_rename_source_dir(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let source_path = fixture.new_dir_path();
    let target_path = fixture.new_file_path();

    op.create_dir(&source_path).await?;

    let err = op
        .rename(&source_path, &target_path)
        .await
        .expect_err("rename must fail");
    assert_eq!(err.kind(), ErrorKind::IsADirectory);
    Ok(())
}

/// Rename to a dir should return an error.
pub async fn test_rename_target_dir(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let source_path = fixture.new_file_path();
    let (content, _) = gen_bytes(op.info().capability());

    op.write(&source_path, content).await?;

    let target_path = fixture.new_dir_path();

    op.create_dir(&target_path).await?;

    let err = op
        .rename(&source_path, &target_path)
        .await
        .expect_err("rename must fail");
    assert_eq!(err.kind(), ErrorKind::IsADirectory);

    Ok(())
}

/// Rename a file to self should return an error.
pub async fn test_rename_self(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let source_path = fixture.new_file_path();
    let (content, _) = gen_bytes(op.info().capability());

    op.write(&source_path, content).await?;

    let err = op
        .rename(&source_path, &source_path)
        .await
        .expect_err("rename must fail");
    assert_eq!(err.kind(), ErrorKind::IsSameFile);

    Ok(())
}

/// Rename to a nested path, parent path should be created successfully.
pub async fn test_rename_nested(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let source_path = fixture.new_file_path();
    let (source_content, _) = gen_bytes(op.info().capability());

    op.write(&source_path, source_content.clone()).await?;

    let target_path = fixture.track(format!(
        "{}/{}/{}",
        uuid::Uuid::new_v4(),
        uuid::Uuid::new_v4(),
        uuid::Uuid::new_v4()
    ));

    op.rename(&source_path, &target_path).await?;

    let err = op.stat(&source_path).await.expect_err("stat must fail");
    assert_eq!(err.kind(), ErrorKind::NotFound);

    let target_content = op
        .read(&target_path)
        .await
        .expect("read must succeed")
        .to_bytes();
    assert_eq!(
        sha256_digest(target_content),
        sha256_digest(&source_content),
    );

    Ok(())
}

/// Rename to a exist path should overwrite successfully.
pub async fn test_rename_overwrite(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let source_path = fixture.new_file_path();
    let (source_content, _) = gen_bytes(op.info().capability());

    op.write(&source_path, source_content.clone()).await?;

    let target_path = fixture.new_file_path();
    let (target_content, _) = gen_bytes(op.info().capability());
    assert_ne!(source_content, target_content);

    op.write(&target_path, target_content).await?;

    op.rename(&source_path, &target_path).await?;

    let err = op.stat(&source_path).await.expect_err("stat must fail");
    assert_eq!(err.kind(), ErrorKind::NotFound);

    let target_content = op
        .read(&target_path)
        .await
        .expect("read must succeed")
        .to_bytes();
    assert_eq!(
        sha256_digest(target_content),
        sha256_digest(&source_content),
    );

    Ok(())
}

/// Rename to a non-exist path should succeed when if_not_exists is set.
pub async fn test_rename_with_if_not_exists(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let source_path = fixture.new_file_path();
    let (source_content, _) = gen_bytes(op.info().capability());

    op.write(&source_path, source_content.clone()).await?;

    let target_path = fixture.new_file_path();

    op.rename_with(&source_path, &target_path)
        .if_not_exists(true)
        .await?;

    let err = op.stat(&source_path).await.expect_err("stat must fail");
    assert_eq!(err.kind(), ErrorKind::NotFound);

    let target_content = op
        .read(&target_path)
        .await
        .expect("read must succeed")
        .to_bytes();
    assert_eq!(
        sha256_digest(target_content),
        sha256_digest(&source_content),
    );

    Ok(())
}

/// Rename to a nested path should succeed when if_not_exists is set.
pub async fn test_rename_with_if_not_exists_nested(
    op: Operator,
    fixture: &mut Fixture,
) -> Result<()> {
    let source_path = fixture.new_file_path();
    let (source_content, _) = gen_bytes(op.info().capability());

    op.write(&source_path, source_content.clone()).await?;

    let target_path = fixture.track(format!(
        "{}/{}/{}",
        uuid::Uuid::new_v4(),
        uuid::Uuid::new_v4(),
        uuid::Uuid::new_v4()
    ));

    op.rename_with(&source_path, &target_path)
        .if_not_exists(true)
        .await?;

    let err = op.stat(&source_path).await.expect_err("stat must fail");
    assert_eq!(err.kind(), ErrorKind::NotFound);

    let target_content = op
        .read(&target_path)
        .await
        .expect("read must succeed")
        .to_bytes();
    assert_eq!(
        sha256_digest(target_content),
        sha256_digest(&source_content),
    );

    Ok(())
}

/// Rename to an existing path should return ConditionNotMatch when if_not_exists is set.
pub async fn test_rename_with_if_not_exists_returns_condition_not_match(
    op: Operator,
    fixture: &mut Fixture,
) -> Result<()> {
    let source_path = fixture.new_file_path();
    let (source_content, _) = gen_bytes(op.info().capability());
    op.write(&source_path, source_content.clone()).await?;

    let target_path = fixture.new_file_path();
    let (target_content, _) = gen_bytes(op.info().capability());
    assert_ne!(source_content, target_content);
    op.write(&target_path, target_content.clone()).await?;

    let err = op
        .rename_with(&source_path, &target_path)
        .if_not_exists(true)
        .await
        .expect_err("rename must fail");
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);

    let source_content_after = op
        .read(&source_path)
        .await
        .expect("read source must succeed")
        .to_bytes();
    assert_eq!(
        sha256_digest(source_content_after),
        sha256_digest(&source_content),
    );

    let target_content_after = op
        .read(&target_path)
        .await
        .expect("read target must succeed")
        .to_bytes();
    assert_eq!(
        sha256_digest(target_content_after),
        sha256_digest(&target_content),
    );

    Ok(())
}

/// Concurrent conditional renames preserve the winner and the losing source.
pub async fn test_rename_with_if_not_exists_race(
    op: Operator,
    fixture: &mut Fixture,
) -> Result<()> {
    for _ in 0..8 {
        let first_path = fixture.new_file_path();
        let second_path = fixture.new_file_path();
        let target_path = fixture.new_file_path();
        let first_content = first_path.as_bytes().to_vec();
        let second_content = second_path.as_bytes().to_vec();
        op.write(&first_path, first_content.clone()).await?;
        op.write(&second_path, second_content.clone()).await?;

        let barrier = tokio::sync::Barrier::new(2);
        let (first_result, second_result) = tokio::join!(
            async {
                barrier.wait().await;
                op.rename_with(&first_path, &target_path)
                    .if_not_exists(true)
                    .await
            },
            async {
                barrier.wait().await;
                op.rename_with(&second_path, &target_path)
                    .if_not_exists(true)
                    .await
            }
        );
        let (winner, loser, winner_content, loser_content) = match (first_result, second_result) {
            (Ok(()), Err(err)) => {
                assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
                (&first_path, &second_path, &first_content, &second_content)
            }
            (Err(err), Ok(())) => {
                assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
                (&second_path, &first_path, &second_content, &first_content)
            }
            results => panic!("expected one conditional rename to succeed: {results:?}"),
        };
        assert!(!op.exists(winner).await?);
        assert_eq!(&op.read(loser).await?.to_vec(), loser_content);
        assert_eq!(&op.read(&target_path).await?.to_vec(), winner_content);
    }
    Ok(())
}
