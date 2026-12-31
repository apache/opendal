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

#[cfg(target_arch = "wasm32")]
fn main() {}

#[cfg(not(target_arch = "wasm32"))]
fn main() {
    use libtest_mimic::{Arguments, Completion, Trial};
    use opendal_service_baidu_netdisk::BAIDU_NETDISK_SCHEME;

    let selected = matches!(
        std::env::var("OPENDAL_TEST").as_deref(),
        Ok(BAIDU_NETDISK_SCHEME | "baidu_netdisk")
    );
    if selected {
        let _ = dotenvy::dotenv();
        opendal_executor_tokio::install_default();
        opendal_http_transport_reqwest::install_default();
    }
    let case = Trial::ignorable_test("test_baidu_netdisk_filename_copy", move || {
        if !selected {
            return Ok(Completion::ignored_with(
                "requires OPENDAL_TEST=baidu-netdisk",
            ));
        }
        test_baidu_netdisk_filename_copy()?;
        Ok(Completion::Completed)
    })
    .with_ignored_flag(!selected);
    libtest_mimic::run(&Arguments::from_args(), vec![case]).exit();
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::main(flavor = "current_thread")]
async fn test_baidu_netdisk_filename_copy() -> anyhow::Result<()> {
    use std::panic::AssertUnwindSafe;

    use anyhow::Context;
    use futures_util::FutureExt;
    use opendal_core::{ErrorKind, Operator};
    use opendal_layer_retry::RetryLayer;
    use opendal_service_baidu_netdisk::BaiduNetdisk;
    use uuid::Uuid;

    let setting = |name: &str| {
        std::env::var(name)
            .ok()
            .filter(|v| !v.is_empty() && v != "__OPENDAL_TEST_UNSET__")
            .with_context(|| format!("missing {name}"))
    };
    let builder = BaiduNetdisk::default()
        .root(&setting("OPENDAL_BAIDU_NETDISK_ROOT")?)
        .access_token(&setting("OPENDAL_BAIDU_NETDISK_ACCESS_TOKEN")?);
    let op = Operator::new(builder)?.layer(RetryLayer::new().with_max_times(4).with_jitter());
    let dir = format!("filename-copy-{}/", Uuid::new_v4());
    let result = AssertUnwindSafe(async {
        for name in ["🐂🍺中文.docx", "😈🐅Français.docx"] {
            let path = format!("{dir}{name}");
            let err = op.write(&path, "filename probe").await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
            assert!(err.to_string().contains("errno: 31023"), "{err}");
        }
        let source = format!("{dir}中文.docx");
        let target = format!("{dir}Français.docx");
        op.write(&source, "copy contents").await?;
        op.copy(&source, &target).await?;
        assert_eq!(
            op.read(&target).await?.to_bytes().as_ref(),
            b"copy contents"
        );
        anyhow::Ok(())
    })
    .catch_unwind()
    .await;
    let cleanup = op.delete_with(&dir).recursive(true).await;
    if let Err(err) = &cleanup {
        eprintln!("Failed to clean up {dir}: {err}");
    }
    result.unwrap_or_else(|panic| std::panic::resume_unwind(panic))?;
    cleanup?;
    Ok(())
}
