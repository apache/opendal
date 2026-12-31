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
    let compose = cap.read() && cap.write() && cap.compose();

    tests.extend([
        case!(test_compose_ordered_sources, covers(compose), compose),
        case!(test_compose_incrementally, compose),
        case!(test_compose_empty, compose),
        case!(test_compose_self, compose),
        case!(test_compose_more_than_provider_request_limit, compose),
        case!(
            test_compose_with_content_type,
            compose && cap.stat(),
            "metadata#presentation-headers"
        ),
        case!(
            test_compose_with_source_version,
            covers(compose_with_source_version),
            compose && cap.stat() && cap.compose_with_source_version()
        ),
        case!(
            test_compose_with_source_if_not_changed,
            compose
                && cap.stat()
                && (cap.compose_with_source_version() || cap.compose_with_source_if_match()),
            "conditional-operations#if_not_changed-lowering"
        ),
        case!(
            test_compose_with_if_version_match,
            covers(compose_with_if_version_match),
            compose && cap.stat() && cap.compose_with_if_version_match(),
            "conditional-operations"
        ),
        case!(
            test_compose_with_if_not_changed,
            compose
                && cap.stat()
                && (cap.compose_with_if_version_match() || cap.compose_with_if_match()),
            "conditional-operations#if_not_changed-lowering"
        ),
        case!(
            test_compose_with_if_not_exists,
            compose && cap.compose_with_if_not_exists(),
            "conditional-operations"
        ),
    ]);
}

pub async fn test_compose_ordered_sources(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let first = fixture.new_file_path();
    let second = fixture.new_file_path();
    let target = fixture.new_file_path();

    op.write(&first, "hello").await?;
    op.write(&second, " world").await?;
    op.write(&target, "stale").await?;

    op.compose([first.as_str(), second.as_str(), first.as_str()], &target)
        .await?;

    assert_eq!(
        op.read(&target).await?.to_bytes().as_ref(),
        b"hello worldhello"
    );
    assert_eq!(op.read(&first).await?.to_bytes().as_ref(), b"hello");
    assert_eq!(op.read(&second).await?.to_bytes().as_ref(), b" world");
    Ok(())
}

pub async fn test_compose_incrementally(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let first = fixture.new_file_path();
    let second = fixture.new_file_path();
    let target = fixture.new_file_path();

    op.write(&first, "a").await?;
    op.write(&second, "b").await?;

    let mut composer = op.composer_with(&target).concurrent(2).await?;
    composer.compose(first.as_str()).await?;
    composer
        .compose_options(second.as_str(), options::ComposeSourceOptions::default())
        .await?;
    let metadata = composer.close().await?;

    assert_eq!(metadata.content_length(), 2);
    assert_eq!(op.read(&target).await?.to_bytes().as_ref(), b"ab");
    assert_eq!(composer.close().await?.content_length(), 2);
    Ok(())
}

pub async fn test_compose_empty(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let target = fixture.new_file_path();
    let err = op
        .compose(Vec::<String>::new(), &target)
        .await
        .expect_err("empty composition must fail");
    assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

    if op.info().capability().stat() {
        assert!(!op.exists(&target).await?);
    }
    Ok(())
}

pub async fn test_compose_self(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let path = fixture.new_file_path();
    op.write(&path, "content").await?;

    let err = op
        .compose([path.as_str()], &path)
        .await
        .expect_err("composing a destination from itself must fail");
    assert_eq!(err.kind(), ErrorKind::IsSameFile);
    assert_eq!(op.read(&path).await?.to_bytes().as_ref(), b"content");
    Ok(())
}

pub async fn test_compose_more_than_provider_request_limit(
    op: Operator,
    fixture: &mut Fixture,
) -> Result<()> {
    let target = fixture.new_file_path();
    let mut sources = Vec::with_capacity(65);

    for index in 0..65_u8 {
        let path = fixture.new_file_path();
        op.write(&path, vec![index]).await?;
        sources.push(path);
    }

    op.compose_with(sources.iter().map(String::as_str), &target)
        .concurrent(4)
        .await?;

    assert_eq!(
        op.read(&target).await?.to_bytes(),
        (0..65_u8).collect::<Vec<_>>()
    );
    Ok(())
}

pub async fn test_compose_with_content_type(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let source = fixture.new_file_path();
    let target = fixture.new_file_path();
    let contents = Buffer::from(GZIP_HELLO);
    op.write(&source, contents.clone()).await?;

    let content_type = "text/plain";
    let cache_control = "private, max-age=137";
    let content_disposition = r#"attachment; filename="hello.txt""#;
    let content_encoding = "gzip";
    op.compose_with([source.as_str()], &target)
        .content_type(content_type)
        .cache_control(cache_control)
        .content_disposition(content_disposition)
        .content_encoding(content_encoding)
        .await?;

    let metadata = stat_and_check_contents(&op, &target, &contents).await?;
    let require_content_type = matches!(op.info().scheme(), "gcs" | "memory");
    let fields = [
        (
            Metadata::content_type as fn(&Metadata) -> Option<&str>,
            content_type,
            require_content_type,
        ),
        (Metadata::cache_control, cache_control, false),
        (Metadata::content_disposition, content_disposition, false),
        (Metadata::content_encoding, content_encoding, false),
    ];
    let mut control_metadata: Option<Metadata> = None;
    for (field, requested, require_persistence) in fields {
        assert_presentation_header(
            &metadata,
            field,
            requested,
            require_persistence,
            async || {
                if let Some(metadata) = &control_metadata {
                    return Ok(metadata.clone());
                }
                let control = fixture.new_file_path();
                op.compose([source.as_str()], &control).await?;
                let metadata = stat_and_check_contents(&op, &control, &contents).await?;
                control_metadata = Some(metadata.clone());
                Ok(metadata)
            },
        )
        .await?;
    }
    Ok(())
}

pub async fn test_compose_with_source_version(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let source = fixture.new_file_path();
    let target = fixture.new_file_path();
    op.write(&source, "content").await?;
    let metadata = op.stat(&source).await?;
    let version = metadata
        .version()
        .expect("source version capability requires stat to return a version");

    let mut composer = op.composer(&target).await?;
    composer
        .compose_with(source.as_str())
        .version(version)
        .await?;
    composer.close().await?;

    assert_eq!(op.read(&target).await?.to_bytes().as_ref(), b"content");
    Ok(())
}

pub async fn test_compose_with_source_if_not_changed(
    op: Operator,
    fixture: &mut Fixture,
) -> Result<()> {
    let source = fixture.new_file_path();
    let other = fixture.new_file_path();
    let target = fixture.new_file_path();
    let rejected_target = fixture.new_file_path();

    op.write(&source, "source").await?;
    let expected = op.stat(&source).await?;

    op.write(&other, "other").await?;
    op.write(&other, "unrelated").await?;
    let unrelated = op.stat(&other).await?;

    op.compose(
        [(source.as_str(), {
            let mut options = options::ComposeSourceOptions::default();
            options.if_not_changed = Some(expected);
            options
        })],
        &target,
    )
    .await?;

    assert_eq!(op.read(&target).await?.to_bytes().as_ref(), b"source");
    assert_eq!(op.read(&source).await?.to_bytes().as_ref(), b"source");

    op.compose(
        [(source.as_str(), {
            let mut options = options::ComposeSourceOptions::default();
            options.if_not_changed = Some(unrelated);
            options
        })],
        &rejected_target,
    )
    .await
    .expect_err("an unrelated source identity must not be ignored");

    assert!(!op.exists(&rejected_target).await?);
    assert_eq!(op.read(&source).await?.to_bytes().as_ref(), b"source");
    Ok(())
}

pub async fn test_compose_with_if_version_match(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let source = fixture.new_file_path();
    let target = fixture.new_file_path();
    op.write(&source, "new").await?;
    op.write(&target, "old").await?;
    let metadata = op.stat(&target).await?;
    let version = metadata
        .version()
        .expect("version match capability requires stat to return a version");

    op.compose_with([source.as_str()], &target)
        .if_version_match(version)
        .await?;

    assert_eq!(op.read(&target).await?.to_bytes().as_ref(), b"new");
    Ok(())
}

pub async fn test_compose_with_if_not_changed(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let source = fixture.new_file_path();
    let target = fixture.new_file_path();

    op.write(&source, "composed").await?;
    op.write(&target, "initial").await?;
    let expected = op.stat(&target).await?;

    op.compose_with([source.as_str()], &target)
        .if_not_changed(&expected)
        .await?;
    assert_eq!(op.read(&target).await?.to_bytes().as_ref(), b"composed");

    let stale = op.stat(&target).await?;
    op.write(&target, "replacement").await?;
    let err = op
        .compose_with([source.as_str()], &target)
        .if_not_changed(&stale)
        .await
        .expect_err("stale destination metadata must fail");
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
    assert_eq!(op.read(&target).await?.to_bytes().as_ref(), b"replacement");
    Ok(())
}

pub async fn test_compose_with_if_not_exists(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let source = fixture.new_file_path();
    let target = fixture.new_file_path();
    op.write(&source, "new").await?;
    op.write(&target, "existing").await?;

    let err = op
        .compose_with([source.as_str()], &target)
        .if_not_exists(true)
        .await
        .expect_err("composition must not replace an existing destination");
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
    assert_eq!(op.read(&target).await?.to_bytes().as_ref(), b"existing");
    Ok(())
}
