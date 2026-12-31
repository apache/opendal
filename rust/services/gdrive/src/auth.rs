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
use opendal_core::raw::HttpTransportCache;
use opendal_core::{Buffer, OperationContext, Result};
use opendal_reqsign::WeakHttpSendAdapter;
use opendal_reqsign::new_request_sign_error;
use reqsign_core::{Context, ProvideCredentialDyn, Signer};
use reqsign_google::{Credential, RequestSigner};

pub(super) const DEFAULT_SCOPE: &str = "https://www.googleapis.com/auth/drive";

pub(super) struct GdriveAuth {
    context: Context,
    credential_provider: Arc<dyn ProvideCredentialDyn<Credential = Credential>>,
    scope: String,
    signers: HttpTransportCache<Signer<Credential>>,
}

impl GdriveAuth {
    pub(super) fn new(
        credential_provider: Arc<dyn ProvideCredentialDyn<Credential = Credential>>,
        scope: String,
    ) -> Self {
        let context = opendal_reqsign::context();
        #[cfg(not(target_arch = "wasm32"))]
        let context = context
            .with_env(reqsign_core::OsEnv)
            .with_file_read(reqsign_file_read_tokio::TokioFileRead)
            .with_command_execute(reqsign_command_execute_tokio::TokioCommandExecute);

        Self {
            context,
            credential_provider,
            scope,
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
                self.context
                    .clone()
                    .with_http_send(WeakHttpSendAdapter(transport)),
                self.credential_provider.clone(),
                RequestSigner::new("drive").with_scope(&self.scope),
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
