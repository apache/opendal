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

use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use bytes::Buf;
use http::{header::AUTHORIZATION, HeaderValue, Request, Response, Uri};
use opendal::raw::{Layer, ServiceOperation, Servicer};
use opendal::{Buffer, HttpBody, HttpTransport, HttpTransporter, OperationContext, Result};

struct UploadReceipt(Option<Result<Buffer>>);

impl opendal::HttpBodyStream for UploadReceipt {
    fn poll_next(&mut self, _: &mut Context<'_>) -> Poll<Option<Result<Buffer>>> {
        Poll::Ready(self.0.take())
    }
}

pub(crate) fn enabled() -> bool {
    std::env::var_os("OPENDAL_TEST").is_some_and(|service| service == "b2")
}

#[derive(Debug)]
pub(crate) struct UploadObserver;

impl Layer for UploadObserver {
    fn apply_context(&self, _: Servicer, ctx: OperationContext) -> OperationContext {
        static NEXT_OPERATOR: AtomicUsize = AtomicUsize::new(1);
        ctx.with_http_transport(HttpTransporter::new(ObservedTransport {
            inner: ctx.http_transport().clone(),
            operator: NEXT_OPERATOR.fetch_add(1, Ordering::Relaxed),
            allocations: Mutex::default(),
            next_allocation: AtomicUsize::new(1),
        }))
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct AllocationResponse {
    upload_url: String,
    authorization_token: String,
}

struct Allocation {
    id: usize,
    operation: &'static str,
    url: Uri,
    token: HeaderValue,
}

tokio::task_local! {
    static PRESIGNED_UPLOAD: PresignCall;
}

#[derive(Clone, Default)]
pub(crate) struct PresignCall(Arc<Mutex<Option<(usize, Allocation)>>>);

impl PresignCall {
    pub(crate) async fn observe<F: Future>(&self, future: F) -> F::Output {
        PRESIGNED_UPLOAD.scope(self.clone(), future).await
    }

    pub(crate) fn report(self, method: &[u8], uri: &str, token: Option<&[u8]>) {
        let uri = uri.parse::<Uri>().ok();
        let hostname = public_host(uri.as_ref().and_then(Uri::host));
        let matched = self.0.lock().unwrap().take().filter(|(_, allocation)| {
            method == b"POST"
                && uri.as_ref() == Some(&allocation.url)
                && token == Some(allocation.token.as_bytes())
        });
        if let Some((operator, allocation)) = matched {
            eprintln!(
                "B2diag op={operator} presign hostname={hostname} grant={} fresh=yes",
                allocation.id
            );
        } else {
            eprintln!("B2diag op=0 presign hostname={hostname} grant=0 fresh=no");
        }
    }
}

fn public_host(host: Option<&str>) -> &str {
    let host = host.unwrap_or("");
    if host == "127.0.0.1" {
        return host;
    }
    if let Some(pod) = host
        .strip_prefix("pod-")
        .and_then(|suffix| suffix.strip_suffix(".backblaze.com"))
    {
        let mut labels = pod.split('-');
        if (0..3).all(|_| {
            labels.next().is_some_and(|label| {
                (1..=5).contains(&label.len()) && label.bytes().all(|byte| byte.is_ascii_digit())
            })
        }) && labels.next().is_none()
        {
            return host;
        }
    }
    "omitted"
}

struct ObservedTransport {
    inner: HttpTransporter,
    operator: usize,
    allocations: Mutex<Vec<Allocation>>,
    next_allocation: AtomicUsize,
}

impl ObservedTransport {
    async fn acquire(
        &self,
        req: Request<Buffer>,
        operation: &'static str,
    ) -> Result<Response<HttpBody>> {
        let op = self.operator;
        let mut response = self.inner.fetch(req).await.inspect_err(|err| {
            eprintln!(
                "B2diag op={op} acquire operation={operation} transport={:?} fresh=no",
                err.kind()
            );
        })?;
        let status = response.status().as_u16();
        if status != 200 {
            eprintln!("B2diag op={op} acquire operation={operation} http={status} fresh=no");
            return Ok(response);
        }
        let body = response.body_mut().to_buffer().await.inspect_err(|err| {
            eprintln!(
                "B2diag op={op} acquire operation={operation} http=200 transport={:?} fresh=no",
                err.kind()
            );
        })?;
        let allocation = serde_json::from_reader::<_, AllocationResponse>(body.clone().reader())
            .ok()
            .and_then(|parsed| {
                let url = parsed.upload_url.parse::<Uri>().ok()?;
                if !matches!(url.scheme_str(), Some("http" | "https"))
                    || url.host().is_none()
                    || parsed.authorization_token.is_empty()
                {
                    return None;
                }
                let token = HeaderValue::from_str(&parsed.authorization_token).ok()?;
                Some((url, token))
            });
        if let Some((url, token)) = allocation {
            let id = self.next_allocation.fetch_add(1, Ordering::Relaxed);
            let allocation = Allocation {
                id,
                operation,
                url,
                token,
            };
            if let Ok(call) = PRESIGNED_UPLOAD.try_with(Clone::clone) {
                *call.0.lock().unwrap() = Some((op, allocation));
            } else {
                self.allocations.lock().unwrap().push(allocation);
            }
            eprintln!("B2diag op={op} acquire operation={operation} http=200 grant={id}");
        } else {
            eprintln!("B2diag op={op} acquire operation={operation} http=200 invalid=yes fresh=no");
        }
        Ok(response.map(|_| HttpBody::from_buffer(body)))
    }

    async fn upload(
        &self,
        req: Request<Buffer>,
        operation: &'static str,
    ) -> Result<Response<HttpBody>> {
        let op = self.operator;
        let grant = {
            let mut allocations = self.allocations.lock().unwrap();
            let matched = allocations.iter().position(|allocation| {
                allocation.operation == operation
                    && allocation.url == *req.uri()
                    && Some(&allocation.token) == req.headers().get(AUTHORIZATION)
            });
            matched.map(|index| allocations.remove(index).id)
        };
        let fresh = if grant.is_some() { "yes" } else { "no" };
        let grant = grant.unwrap_or(0);
        let hostname = public_host(req.uri().host());
        let prefix = format!("B2diag op={op} post operation={operation} hostname={hostname} grant={grant} fresh={fresh}");
        let mut response = self.inner.fetch(req).await.inspect_err(|err| {
            eprintln!("{prefix} transport={:?}", err.kind());
        })?;
        let status = response.status().as_u16();
        // Return receipt errors through the body to preserve the writer's retry decision.
        let receipt = response.body_mut().to_buffer().await;
        match &receipt {
            Ok(_) => eprintln!("{prefix} http={status}"),
            Err(err) => eprintln!("{prefix} http={status} transport={:?}", err.kind()),
        }
        Ok(response.map(|_| HttpBody::new(UploadReceipt(Some(receipt)), None)))
    }
}

impl HttpTransport for ObservedTransport {
    async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
        match req.extensions().get::<ServiceOperation>().map(|tag| tag.0) {
            Some("GetUploadUrl") => self.acquire(req, "UploadFile").await,
            Some("GetUploadPartUrl") => self.acquire(req, "UploadPart").await,
            Some(operation @ ("UploadFile" | "UploadPart")) => self.upload(req, operation).await,
            _ => self.inner.fetch(req).await,
        }
    }
}
