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

use std::sync::{Arc, Mutex};

use http::{Method, Request, Response};
use opendal_core::raw::percent_decode_path;
use opendal_core::{
    Buffer, ErrorKind, HttpBody, HttpTransport, HttpTransporter, OperationContext, Operator, Result,
};
use opendal_service_gdrive::Gdrive;

struct Drive {
    last_page: &'static str,
    trashed: Arc<Mutex<Vec<String>>>,
}

impl HttpTransport for Drive {
    async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
        let query = percent_decode_path(req.uri().query().unwrap());
        let body = if req.method() == Method::PATCH {
            assert_eq!(req.body().to_bytes(), r#"{"trashed":true}"#);
            self.trashed
                .lock()
                .unwrap()
                .push(req.uri().path().to_owned());
            "{}"
        } else {
            assert_eq!(req.method(), Method::GET);
            if query.contains("name = 'target'") {
                assert!(query.contains("mimeType = 'application/vnd.google-apps.folder'"));
                r#"{"files":[{"id":"folder","name":"target","mimeType":"application/vnd.google-apps.folder"}]}"#
            } else {
                assert!(query.contains("'folder' in parents and trashed = false"));
                assert!(query.contains("incompleteSearch"));
                if query.contains("pageToken=next") {
                    self.last_page
                } else {
                    r#"{"files":[{"id":"one","name":"same","mimeType":"text/plain","parents":["folder"]}],"nextPageToken":"next"}"#
                }
            }
        };
        Ok(Response::new(HttpBody::new(
            futures::stream::iter([Ok(Buffer::from(body))]),
            Some(body.len() as u64),
        )))
    }
}

#[tokio::test]
async fn clear_only_direct_children_after_listing_completes() -> Result<()> {
    for (last_page, valid) in [
        (
            r#"{"files":[{"id":"two","name":"same","mimeType":"application/vnd.google-apps.folder","parents":["folder"]}]}"#,
            true,
        ),
        (r#"{"files":[],"incompleteSearch":true}"#, false),
        (
            r#"{"files":[{"id":"other","name":"same","mimeType":"text/plain","parents":["sibling"]}]}"#,
            false,
        ),
    ] {
        let trashed = Arc::new(Mutex::new(Vec::new()));
        let ctx = OperationContext::new().with_http_transport(HttpTransporter::new(Drive {
            last_page,
            trashed: trashed.clone(),
        }));
        let builder = || Gdrive::default().access_token("test");
        let drive = Operator::new(builder())?.with_context(ctx.clone());
        assert_eq!(
            drive
                .delete_with("/")
                .recursive(true)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::Unsupported
        );
        let op = Operator::new(builder().root("/target/"))?.with_context(ctx);
        assert_eq!(
            op.delete("/").await.unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        let result = op.delete_with("/").recursive(true).await;
        if valid {
            result?;
            let mut paths = trashed.lock().unwrap();
            paths.sort();
            assert_eq!(*paths, ["/drive/v3/files/one", "/drive/v3/files/two"]);
        } else {
            assert_eq!(result.unwrap_err().kind(), ErrorKind::Unexpected);
            assert!(trashed.lock().unwrap().is_empty());
        }
    }
    Ok(())
}
