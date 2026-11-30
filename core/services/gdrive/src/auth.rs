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

use http::Request;
use opendal_core::raw::{HttpTransportCache, new_request_sign_error, reqsign_context};
use opendal_core::{Buffer, OperationContext, Result};
use reqsign_core::{Context, ProvideCredentialDyn, Signer};
use reqsign_google::{Credential, RequestSigner};

pub(super) struct GdriveAuth {
    context: Context,
    credential_provider: Arc<dyn ProvideCredentialDyn<Credential = Credential>>,
    signers: HttpTransportCache<Signer<Credential>>,
}

impl GdriveAuth {
    pub(super) fn new(
        credential_provider: Arc<dyn ProvideCredentialDyn<Credential = Credential>>,
    ) -> Self {
        Self {
            context: reqsign_context(),
            credential_provider,
            signers: HttpTransportCache::new(),
        }
    }

    pub(super) async fn sign(
        &self,
        ctx: &OperationContext,
        req: Request<Buffer>,
    ) -> Result<Request<Buffer>> {
        let signer = self.signers.get_or_init(ctx.http_transport(), |transport| {
            // RequestSigner also caches exchanged tokens. Keep both caches transport-local.
            Signer::new(
                self.context.clone().with_http_send(transport),
                self.credential_provider.clone(),
                RequestSigner::new("drive"),
            )
        });

        let (mut parts, body) = req.into_parts();
        signer
            .sign(&mut parts, None)
            .await
            .map_err(|err| new_request_sign_error(err.into()))?;
        Ok(Request::from_parts(parts, body))
    }
}
