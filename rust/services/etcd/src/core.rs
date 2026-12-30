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

use asyncband::pool::ManageObject;
use asyncband::pool::ObjectStatus;
use asyncband::pool::bounded;
use etcd_client::Client;
use etcd_client::Compare;
use etcd_client::CompareOp;
use etcd_client::ConnectOptions;
use etcd_client::Error as EtcdError;
use etcd_client::GetOptions;
use etcd_client::KeyValue;
use etcd_client::KvClient;
use etcd_client::PutOptions;
use etcd_client::Txn;
use etcd_client::TxnOp;
use etcd_client::TxnOpResponse;
use std::fmt::Debug;
use std::sync::Arc;
use tonic::Code;

use opendal_core::raw::*;
use opendal_core::{Buffer, Error, ErrorKind, Result};

pub mod constants {
    pub const DEFAULT_ETCD_ENDPOINTS: &str = "http://127.0.0.1:2379";
}

#[derive(Clone)]
pub struct Manager {
    endpoints: Vec<String>,
    options: ConnectOptions,
    probe_key: String,
}

impl ManageObject for Manager {
    type Object = Client;
    type Error = Error;

    async fn create(&self) -> Result<Self::Object, Self::Error> {
        Client::connect(self.endpoints.clone(), Some(self.options.clone()))
            .await
            .map_err(format_etcd_error)
    }

    async fn is_recyclable(
        &self,
        o: &mut Self::Object,
        _: &ObjectStatus,
    ) -> Result<(), Self::Error> {
        // Auth changes can invalidate a client's token while `Status` still accepts it.
        // Probe with a KV read, which rejects such tokens the same way as real operations.
        let options = etcd_client::GetOptions::new()
            .with_keys_only()
            .with_serializable();
        match o.get(self.probe_key.as_str(), Some(options)).await {
            Ok(_) => Ok(()),
            // The token is valid even if the user may not read the probed key.
            Err(EtcdError::GRpcStatus(status)) if status.code() == Code::PermissionDenied => Ok(()),
            Err(err) => Err(format_etcd_error(err)),
        }
    }
}

#[derive(Clone)]
pub struct EtcdCore {
    endpoints: Vec<String>,
    max_decoding_message_size: Option<usize>,
    client: Arc<bounded::Pool<Manager>>,
}

impl Debug for EtcdCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EtcdCore")
            .field("endpoints", &self.endpoints.join(","))
            .field("max_decoding_message_size", &self.max_decoding_message_size)
            .finish_non_exhaustive()
    }
}

impl EtcdCore {
    pub fn new(
        endpoints: Vec<String>,
        options: ConnectOptions,
        root: &str,
        max_decoding_message_size: Option<usize>,
    ) -> Self {
        let client = bounded::Pool::new(
            bounded::PoolConfig::new(64),
            Manager {
                endpoints: endpoints.clone(),
                options,
                probe_key: probe_key(root),
            },
        );

        Self {
            endpoints,
            max_decoding_message_size,
            client,
        }
    }

    pub async fn conn(&self) -> Result<bounded::Object<Manager>> {
        self.client.get().await
    }

    pub async fn has_prefix(&self, prefix: &str) -> Result<bool> {
        let client = self.conn().await?;
        let get_options = Some(
            etcd_client::GetOptions::new()
                .with_prefix()
                .with_keys_only()
                .with_limit(1),
        );
        let resp = self
            .kv_client(&client)
            .get(prefix, get_options)
            .await
            .map_err(format_etcd_error)?;
        Ok(!resp.kvs().is_empty())
    }

    /// Builds a KV client from `conn` with the configured response decoding limit applied.
    ///
    /// The limit lives on [`KvClient`] rather than on [`ConnectOptions`], so every KV
    /// request has to apply it to its own client.
    pub fn kv_client(&self, conn: &Client) -> KvClient {
        let kv = conn.kv_client();
        match self.max_decoding_message_size {
            Some(size) => kv.max_decoding_message_size(size),
            None => kv,
        }
    }
}

impl EtcdCore {
    pub async fn get(&self, key: &str) -> Result<Option<Buffer>> {
        let client = self.conn().await?;
        let resp = self
            .kv_client(&client)
            .get(key, None)
            .await
            .map_err(format_etcd_error)?;
        if let Some(kv) = resp.kvs().first() {
            Ok(Some(Buffer::from(kv.value().to_vec())))
        } else {
            Ok(None)
        }
    }

    pub async fn set(&self, key: &str, value: Buffer) -> Result<()> {
        let mut client = self.conn().await?;
        let _ = client
            .put(key, value.to_vec(), None)
            .await
            .map_err(format_etcd_error)?;
        Ok(())
    }

    pub async fn delete(&self, key: &str) -> Result<()> {
        let mut client = self.conn().await?;
        let _ = client.delete(key, None).await.map_err(format_etcd_error)?;
        Ok(())
    }

    pub async fn rename(&self, from: &str, to: &str, if_not_exists: bool) -> Result<()> {
        let client = self.conn().await?;
        let mut kv = self.kv_client(&client);
        let mut response = kv.get(from, None).await.map_err(format_etcd_error)?;
        let source = response.take_kvs().pop().ok_or_else(|| {
            Error::new(ErrorKind::NotFound, "rename source not found").set_persistent()
        })?;

        rename_from_snapshot(&mut kv, source, to, if_not_exists).await
    }
}

pub(super) async fn rename_from_snapshot(
    kv: &mut KvClient,
    source: KeyValue,
    to: &str,
    if_not_exists: bool,
) -> Result<()> {
    let revision = source.mod_revision();
    let lease = source.lease();
    let (from, value) = source.into_key_value();
    let mut checks = vec![Compare::mod_revision(
        from.as_slice(),
        CompareOp::Equal,
        revision,
    )];
    if if_not_exists {
        checks.push(Compare::create_revision(to, CompareOp::Equal, 0));
    }

    let options = (lease != 0).then(|| PutOptions::new().with_lease(lease));
    let mut or_else = vec![TxnOp::get(
        from.as_slice(),
        Some(GetOptions::new().with_count_only()),
    )];
    if if_not_exists {
        or_else.push(TxnOp::get(to, Some(GetOptions::new().with_count_only())));
    }
    let txn = Txn::new()
        .when(checks)
        .and_then([TxnOp::put(to, value, options), TxnOp::delete(from, None)])
        .or_else(or_else);
    let response = kv
        .txn(txn)
        .await
        .map_err(|e| format_rename_txn_error(e, lease))?;
    if response.succeeded() {
        return Ok(());
    }

    // Counts reflect the failed comparison at the same revision.
    let responses = response.op_responses();
    let (source, destination) = match (if_not_exists, responses.as_slice()) {
        (true, [TxnOpResponse::Get(source), TxnOpResponse::Get(destination)]) => {
            (source, Some(destination))
        }
        (false, [TxnOpResponse::Get(source)]) => (source, None),
        _ => {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "invalid etcd rename response",
            ));
        }
    };
    if let Some(destination) = destination
        && destination.count() != 0
    {
        return Err(Error::new(
            ErrorKind::ConditionNotMatch,
            "rename destination already exists",
        )
        .set_persistent());
    }
    if source.count() == 0 {
        return Err(Error::new(ErrorKind::NotFound, "rename source not found").set_persistent());
    }
    // The failed comparison guarantees that a retry cannot replay a committed move.
    Err(Error::new(ErrorKind::Conflict, "rename source changed").set_temporary())
}

pub(super) fn format_rename_txn_error(e: EtcdError, lease: i64) -> Error {
    if lease != 0
        && let EtcdError::GRpcStatus(status) = &e
        && status.code() == Code::NotFound
    {
        return Error::new(ErrorKind::NotFound, "rename source lease not found")
            .set_source(e)
            .set_persistent();
    }
    // A lost response can hide a committed rename. Replaying it could report a missing source.
    format_etcd_error(e).set_persistent()
}

/// Returns the key under `root` that is read to check an idle client.
fn probe_key(root: &str) -> String {
    let key = build_absolute_path(root, "/");
    if key.is_empty() {
        // etcd rejects an empty key before it checks the token.
        "/".to_string()
    } else {
        key
    }
}

pub fn format_etcd_error(e: EtcdError) -> Error {
    if let EtcdError::GRpcStatus(status) = &e
        && matches!(
            (status.code(), status.message()),
            (Code::PermissionDenied, _)
                | (
                    Code::InvalidArgument,
                    "etcdserver: authentication failed, invalid user ID or password"
                        | "etcdserver: user name is empty"
                )
        )
    {
        return Error::new(ErrorKind::PermissionDenied, e.to_string()).set_source(e);
    }

    Error::new(ErrorKind::Unexpected, e.to_string())
        .set_source(e)
        .set_temporary()
}

#[cfg(test)]
mod tests {
    use super::*;
    use etcd_client::Permission;
    use tonic::Status;

    #[test]
    fn probe_key_stays_under_root() {
        for (root, expected) in [("/", "/"), ("/app/", "app/"), ("/a/b/", "a/b/")] {
            assert_eq!(probe_key(root), expected);
        }
    }

    #[tokio::test]
    #[ignore = "requires an isolated etcd with JWT auth and root credentials in OPENDAL_ETCD_*"]
    async fn pooled_clients_survive_auth_changes() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        // Unique, so that the test only touches what it creates.
        let name = format!("opendal_{}_{nanos}", std::process::id());
        let name = name.as_str();
        let key = format!("{name}/file");

        let setting = |name| std::env::var(format!("OPENDAL_ETCD_{name}")).unwrap();
        let endpoints = vec![setting("ENDPOINTS")];
        let root = Manager {
            endpoints: endpoints.clone(),
            options: ConnectOptions::new().with_user(setting("USERNAME"), setting("PASSWORD")),
            probe_key: probe_key("/"),
        };

        // Every auth change invalidates the tokens issued before it, including root's.
        let admin = async || root.create().await.unwrap();
        admin().await.role_add(name).await.unwrap();
        admin()
            .await
            .role_grant_permission(name, Permission::read_write(key.as_str()))
            .await
            .unwrap();
        admin().await.user_add(name, name, None).await.unwrap();
        admin().await.user_grant_role(name, name).await.unwrap();

        let options = ConnectOptions::new().with_user(name, name);
        let core = EtcdCore::new(endpoints, options, &format!("/{name}/"), None);
        core.set(&key, Buffer::from("before")).await.unwrap();
        // The user cannot read the probed key, but its client must stay pooled.
        core.get(&key).await.unwrap();
        assert_eq!(core.client.status().idle_count, 1);
        core.client.retain(|_, status| {
            assert_eq!(status.recycle_count(), 1);
            true
        });

        admin().await.user_revoke_role(name, name).await.unwrap();
        admin().await.user_grant_role(name, name).await.unwrap();

        let value = core.get(&key).await;
        let written = core.set(&key, Buffer::from("after")).await;
        admin().await.delete(key.as_str(), None).await.unwrap();
        admin().await.user_delete(name).await.unwrap();
        admin().await.role_delete(name).await.unwrap();
        assert_eq!(value.unwrap().unwrap().to_vec(), b"before");
        written.unwrap();
    }

    #[test]
    fn authentication_and_authorization_errors_are_permanent() {
        for status in [
            Status::permission_denied("etcdserver: permission denied"),
            Status::invalid_argument(
                "etcdserver: authentication failed, invalid user ID or password",
            ),
            Status::invalid_argument("etcdserver: user name is empty"),
        ] {
            let err = format_etcd_error(EtcdError::GRpcStatus(status));
            assert_eq!(err.kind(), ErrorKind::PermissionDenied);
            assert!(!err.is_temporary());
        }
    }

    #[test]
    fn other_invalid_argument_errors_keep_the_retry_policy() {
        let err = format_etcd_error(EtcdError::GRpcStatus(Status::invalid_argument(
            "etcdserver: key is not provided",
        )));
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_temporary());
    }
}
