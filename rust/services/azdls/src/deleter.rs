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

use std::sync::Arc;

use http::StatusCode;

use super::core::parse_error;
use super::core::*;
use super::lister::AzdlsLister;
use opendal_core::raw::oio::List;
use opendal_core::raw::*;
use opendal_core::*;

pub struct AzdlsDeleter {
    core: Arc<AzdlsCore>,
    ctx: OperationContext,
}

impl AzdlsDeleter {
    pub fn new(core: Arc<AzdlsCore>, ctx: OperationContext) -> Self {
        Self { core, ctx }
    }

    async fn delete_path(&self, path: &str, args: &OpDelete) -> Result<()> {
        let resp = if args.recursive() {
            self.core
                .azdls_recursive_delete(&self.ctx, path, args)
                .await?
        } else {
            self.core.azdls_delete(&self.ctx, path, args).await?
        };

        let status = resp.status();
        let error_ctx = ErrorContext::new(if args.recursive() {
            ServiceOperation("RecursiveDeletePath")
        } else {
            ServiceOperation("DeletePath")
        })
        .with_delete_match_condition(args.if_match().is_some());

        match status {
            StatusCode::OK => Ok(()),
            StatusCode::NOT_FOUND if args.if_match().is_none() => Ok(()),
            _ => Err(parse_error(error_ctx, resp)),
        }
    }
}

impl oio::OneShotDelete for AzdlsDeleter {
    async fn delete_once(&self, path: String, args: OpDelete) -> Result<()> {
        if path != "/" {
            return self.delete_path(&path, &args).await;
        }
        if !args.recursive()
            || args.is_conditional()
            || args.version().is_some()
            || self.core.root == "/"
        {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "cannot delete the configured root",
            ));
        }

        // Finish listing before deletion so mutations cannot invalidate continuation tokens.
        let mut lister = oio::PageLister::new(AzdlsLister::new(
            self.core.clone(),
            self.ctx.clone(),
            path,
            None,
        ));
        let mut children = Vec::new();
        while let Some(entry) = lister.next().await? {
            let (child, _) = entry.into_parts();
            if child == "/" {
                continue;
            }
            let name = child.strip_suffix('/').unwrap_or(&child);
            if matches!(name, "" | "." | "..") || name.contains('/') {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "expected a direct child of the configured root",
                ));
            }
            children.push(child);
        }
        for child in children {
            self.delete_path(&child, &args).await?;
        }
        Ok(())
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use bytes::Bytes;
    use http::{Response, StatusCode};
    use opendal_core::ErrorKind;

    use crate::backend::AzdlsBuilder;
    use crate::backend::test_util::{ScriptedTransport, test_operator, test_operator_with_builder};

    #[tokio::test]
    async fn root_protection_rejects_deletion_before_io() {
        let transport = ScriptedTransport::new(vec![]);
        let filesystem = test_operator(transport.clone());
        let scoped = test_operator_with_builder(AzdlsBuilder::default().root("scope"), transport);
        let err = filesystem
            .delete_with("/")
            .recursive(true)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported);
        assert_eq!(
            scoped.delete("/").await.unwrap_err().kind(),
            ErrorKind::Unsupported
        );
    }

    #[tokio::test]
    async fn recursive_delete_only_targets_listed_root_children() {
        let transport = ScriptedTransport::new(vec![
            Response::new(Bytes::from_static(br#"{"paths":[
                {"name":"scope/file","contentLength":"1","lastModified":"Sat, 26 Nov 2022 10:43:05 GMT"},
                {"name":"scope/dir","isDirectory":"true","contentLength":"0","lastModified":"Sat, 26 Nov 2022 10:43:05 GMT"}
            ]}"#)),
            Response::new(Bytes::new()),
            Response::new(Bytes::new()),
        ]);
        let op =
            test_operator_with_builder(AzdlsBuilder::default().root("scope"), transport.clone());
        op.delete_with("/").recursive(true).await.unwrap();
        let requests = transport.requests();
        assert!(requests[0].uri.contains("directory=scope"));
        let mut targets = requests
            .iter()
            .filter(|r| r.method == http::Method::DELETE)
            .map(|r| {
                let uri = r.uri.parse::<http::Uri>().unwrap();
                assert!(uri.query().unwrap().contains("recursive=true"));
                uri.path().to_owned()
            })
            .collect::<Vec<_>>();
        targets.sort();
        assert_eq!(targets, ["/test/scope/dir", "/test/scope/file"]);
    }

    #[tokio::test]
    async fn recursive_delete_rejects_out_of_scope_page_before_mutation() {
        let transport = ScriptedTransport::new(vec![
            Response::builder().header("x-ms-continuation", "next").body(Bytes::from_static(
                br#"{"paths":[{"name":"scope/file","contentLength":"1","lastModified":"Sat, 26 Nov 2022 10:43:05 GMT"}]}"#,
            )).unwrap(),
            Response::new(Bytes::from_static(
                br#"{"paths":[{"name":"other/file","contentLength":"1","lastModified":"Sat, 26 Nov 2022 10:43:05 GMT"}]}"#,
            )),
        ]);
        let op =
            test_operator_with_builder(AzdlsBuilder::default().root("scope"), transport.clone());
        let err = op.delete_with("/").recursive(true).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(
            transport
                .requests()
                .iter()
                .all(|r| r.method == http::Method::GET)
        );
    }

    #[tokio::test]
    async fn delete_with_if_match_404_returns_condition_not_match() {
        let transport = ScriptedTransport::new(vec![
            Response::builder()
                .status(StatusCode::NOT_FOUND)
                .header("x-ms-error-code", "PathNotFound")
                .body(Bytes::from_static(
                    br#"{"error":{"code":"PathNotFound","message":"The specified path does not exist."}}"#,
                ))
                .unwrap(),
        ]);
        let op = test_operator(transport.clone());

        let err = op
            .delete_with("missing.txt")
            .if_match("\"etag-1\"")
            .await
            .expect_err("conditional delete on 404 must fail with ConditionNotMatch");
        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
    }
}
