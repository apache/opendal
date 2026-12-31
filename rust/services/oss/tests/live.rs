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

use std::env;
use std::panic::AssertUnwindSafe;

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures_util::FutureExt;
use libtest_mimic::{Arguments, Completion, Trial};
use opendal_core::{Checksum, ChecksumAlgo, ErrorKind, Operator, OperatorRegistry, WriteChecksum};
use opendal_service_oss::{OSS_SCHEME, register_oss_service};
use uuid::Uuid;

fn main() {
    let selected = env::var("OPENDAL_TEST").as_deref() == Ok(OSS_SCHEME);
    let test = Trial::ignorable_test("test_oss_writer_with_fast_checksum", move || {
        if !selected {
            return Ok(Completion::ignored_with("requires OPENDAL_TEST=oss"));
        }
        opendal_executor_tokio::install_default();
        opendal_http_transport_reqwest::install_default();
        register_oss_service(OperatorRegistry::get());
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(test_oss_writer_with_fast_checksum())?;
        Ok(Completion::Completed)
    })
    .with_ignored_flag(!selected);
    libtest_mimic::run(&Arguments::from_args(), vec![test]).exit();
}

fn operator() -> Result<Operator> {
    let setting = |name: &str| {
        env::var(name)
            .ok()
            .filter(|v| !v.is_empty() && v != "__OPENDAL_TEST_UNSET__")
    };
    let root = setting("OPENDAL_OSS_ROOT").unwrap_or_default();
    let mut config = vec![
        (
            "root".to_owned(),
            format!("{root}/oss-live-{}/", Uuid::new_v4()),
        ),
        ("disable_config_load".to_owned(), "true".to_owned()),
    ];
    for key in ["bucket", "endpoint", "access_key_id", "access_key_secret"] {
        let name = format!("OPENDAL_OSS_{}", key.to_uppercase());
        config.push((
            key.to_owned(),
            setting(&name).with_context(|| format!("missing {name}"))?,
        ));
    }
    for key in ["security_token", "addressing_style"] {
        if let Some(value) = setting(&format!("OPENDAL_OSS_{}", key.to_uppercase())) {
            config.push((key.to_owned(), value));
        }
    }
    Ok(Operator::via_iter(OSS_SCHEME, config)?)
}

async fn test_oss_writer_with_fast_checksum() -> Result<()> {
    let op = operator()?;
    let chunk = usize::try_from(
        op.info()
            .capability()
            .write_multi_min_size()
            .unwrap_or(1024),
    )?;
    let mut content = vec![1; chunk];
    content.resize(chunk * 2, 2);
    content.push(3);
    let crc = crc_fast::checksum(crc_fast::CrcAlgorithm::Crc64Xz, &content);
    let content = Bytes::from(content);
    let path = "checksum";
    let mut writer = op
        .writer_with(path)
        .chunk(chunk)
        .concurrent(3)
        .checksum(WriteChecksum::Fast)
        .await?;
    let mut receipt = None;
    let result = AssertUnwindSafe(async {
        writer.write(content.clone()).await?;
        let metadata = receipt.insert(writer.close().await?);
        ensure!(
            metadata.checksum() == Some(Checksum::new(ChecksumAlgo::Crc64Ecma, crc.to_be_bytes())),
            "wrong full-object CRC64-ECMA receipt"
        );
        ensure!(
            op.read(path).await?.to_bytes() == content,
            "readback differs from uploaded data"
        );
        Ok::<_, anyhow::Error>(())
    })
    .catch_unwind()
    .await;

    if receipt.is_none()
        && let Err(err) = writer.abort().await
    {
        eprintln!("OSS abort failed for {}: {err:#}", op.info().root());
    }
    let cleanup = cleanup_object(&op, path, receipt.as_ref().and_then(|meta| meta.version())).await;
    if let Err(err) = &cleanup {
        eprintln!("OSS cleanup failed for {}: {err:#}", op.info().root());
    }
    result.unwrap_or_else(|panic| std::panic::resume_unwind(panic))?;
    cleanup
}

async fn cleanup_object(op: &Operator, path: &str, version: Option<&str>) -> Result<()> {
    if let Some(id) = version {
        op.delete_with(path).version(id).await?;
        return Ok(());
    }
    // Completion can commit the object even if receipt verification fails.
    // Recover its version before deleting to avoid leaving a delete marker.
    match op.stat(path).await {
        Ok(meta) => match meta.version() {
            Some(id) => op.delete_with(path).version(id).await?,
            None => op.delete(path).await?,
        },
        Err(err) if err.kind() == ErrorKind::NotFound => (),
        Err(err) => return Err(err.into()),
    }
    Ok(())
}
