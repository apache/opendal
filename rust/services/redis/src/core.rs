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

use std::fmt::Debug;
use std::sync::Arc;

use asyncband::pool::{ManageObject, ObjectStatus, bounded};
use bytes::Bytes;
use redis::AsyncCommands;
use redis::Client;
use redis::Cmd;
use redis::Pipeline;
use redis::RedisError;
use redis::RedisFuture;
use redis::Value;
use redis::aio::ConnectionLike;
use redis::aio::ConnectionManager;
use redis::cluster::ClusterClient;
use redis::cluster_async::ClusterConnection;

use opendal_core::raw::*;
use opendal_core::*;

#[derive(Clone)]
pub enum RedisConnection {
    Normal(ConnectionManager),
    Cluster(ClusterConnection),
}

impl ConnectionLike for RedisConnection {
    fn req_packed_command<'a>(&'a mut self, cmd: &'a Cmd) -> RedisFuture<'a, Value> {
        match self {
            RedisConnection::Normal(conn) => conn.req_packed_command(cmd),
            RedisConnection::Cluster(conn) => conn.req_packed_command(cmd),
        }
    }

    fn req_packed_commands<'a>(
        &'a mut self,
        cmd: &'a Pipeline,
        offset: usize,
        count: usize,
    ) -> RedisFuture<'a, Vec<Value>> {
        match self {
            RedisConnection::Normal(conn) => conn.req_packed_commands(cmd, offset, count),
            RedisConnection::Cluster(conn) => conn.req_packed_commands(cmd, offset, count),
        }
    }

    fn get_db(&self) -> i64 {
        match self {
            RedisConnection::Normal(conn) => conn.get_db(),
            RedisConnection::Cluster(conn) => conn.get_db(),
        }
    }
}

#[derive(Clone)]
pub struct RedisConnectionManager {
    client: Option<Client>,
    cluster_client: Option<ClusterClient>,
}

impl ManageObject for RedisConnectionManager {
    type Object = RedisConnection;
    type Error = Error;

    async fn create(&self) -> Result<RedisConnection, Self::Error> {
        if let Some(client) = self.client.clone() {
            ConnectionManager::new(client.clone())
                .await
                .map_err(format_redis_error)
                .map(RedisConnection::Normal)
        } else {
            self.cluster_client
                .clone()
                .unwrap()
                .get_async_connection()
                .await
                .map_err(format_redis_error)
                .map(RedisConnection::Cluster)
        }
    }

    async fn is_recyclable(
        &self,
        o: &mut Self::Object,
        _: &ObjectStatus,
    ) -> Result<(), Self::Error> {
        match o.ping::<String>().await {
            Ok(ref pong) => match pong.as_bytes() {
                b"PONG" => Ok(()),
                _ => Err(Error::new(ErrorKind::Unexpected, "PING ERROR")),
            },
            Err(err) => Err(format_redis_error(err)),
        }
    }
}

/// RedisCore holds the Redis connection and configuration
#[derive(Clone)]
pub struct RedisCore {
    addr: String,
    conn: Arc<bounded::Pool<RedisConnectionManager>>,
    default_ttl: Option<Duration>,
}

impl Debug for RedisCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisCore")
            .field("addr", &self.addr)
            .finish_non_exhaustive()
    }
}

impl RedisCore {
    pub fn new(
        endpoint: String,
        client: Option<Client>,
        cluster_client: Option<ClusterClient>,
        default_ttl: Option<Duration>,
        connection_pool_max_size: Option<usize>,
    ) -> Self {
        let manager = RedisConnectionManager {
            client,
            cluster_client,
        };
        let pool = bounded::Pool::new(
            bounded::PoolConfig::new(connection_pool_max_size.unwrap_or(10)),
            manager,
        );

        Self {
            addr: endpoint,
            conn: pool,
            default_ttl,
        }
    }

    pub fn addr(&self) -> &str {
        &self.addr
    }

    pub async fn conn(&self) -> Result<bounded::Object<RedisConnectionManager>> {
        self.conn.get().await
    }

    pub async fn get(&self, key: &str) -> Result<Option<Buffer>> {
        let mut conn = self.conn().await?;
        let result: Option<Bytes> = conn.get(key).await.map_err(format_redis_error)?;
        Ok(result.map(Buffer::from))
    }

    pub async fn len(&self, key: &str) -> Result<Option<usize>> {
        let mut conn = self.conn().await?;
        let (len, exists): (usize, bool) = redis::pipe()
            .cmd("STRLEN")
            .arg(key)
            .cmd("EXISTS")
            .arg(key)
            .query_async(&mut *conn)
            .await
            .map_err(format_redis_error)?;
        if len > 0 {
            Ok(Some(len))
        } else if exists {
            Ok(Some(0))
        } else {
            Ok(None)
        }
    }

    pub async fn get_range(
        &self,
        key: &str,
        start: i64,
        end: i64,
    ) -> Result<Option<(usize, Buffer)>> {
        let mut conn = self.conn().await?;
        // Redis-compatible servers such as Kvrocks return RESP nil instead of
        // an empty bulk string for out-of-range or missing GETRANGE responses.
        let (bytes, len, exists): (Option<Bytes>, usize, bool) = redis::pipe()
            .cmd("GETRANGE")
            .arg(key)
            .arg(start)
            .arg(end)
            .cmd("STRLEN")
            .arg(key)
            .cmd("EXISTS")
            .arg(key)
            .query_async(&mut *conn)
            .await
            .map_err(format_redis_error)?;
        let bytes = bytes.unwrap_or_default();
        if len > 0 {
            Ok(Some((len, Buffer::from(bytes))))
        } else if exists {
            Ok(Some((0, Buffer::from(bytes))))
        } else {
            Ok(None)
        }
    }

    pub async fn set(&self, key: &str, value: Buffer, args: &OpWrite) -> Result<()> {
        let mut options = redis::SetOptions::default();
        if args.if_not_exists() {
            options = options.conditional_set(redis::ExistenceCheck::NX);
        }
        if let Some(milliseconds) = resolve_expiration(args.expires(), self.default_ttl)? {
            options = options.with_expiration(redis::SetExpiry::PX(milliseconds));
        }

        let mut conn = self.conn().await?;
        let reply: Option<String> = conn
            .set_options(key, value.to_vec(), options)
            .await
            .map_err(|err| {
                // Redis also checks whether adding the TTL to its clock overflows.
                if err.detail() == Some("invalid expire time in 'set' command") {
                    return Error::new(ErrorKind::ConfigInvalid, "expires is too large for Redis")
                        .set_source(err);
                }
                // If Redis committed SET NX but the reply was lost, a retry would
                // report a conflict with our own write.
                format_redis_error(err).with_permanent(args.if_not_exists())
            })?;
        if reply.is_none() {
            return Err(Error::new(
                ErrorKind::ConditionNotMatch,
                "write destination already exists",
            ));
        }
        Ok(())
    }

    pub async fn rename(&self, from: &str, to: &str, if_not_exists: bool) -> Result<()> {
        let mut conn = self.conn().await?;
        let map_error = |err: RedisError| {
            if err.detail() == Some("no such key") {
                return Error::new(ErrorKind::NotFound, "rename source not found").set_source(err);
            }
            format_redis_error(err)
        };

        if if_not_exists {
            let renamed: bool = conn.rename_nx(from, to).await.map_err(map_error)?;
            if !renamed {
                return Err(Error::new(
                    ErrorKind::ConditionNotMatch,
                    "rename destination already exists",
                ));
            }
        } else {
            let _: () = conn.rename(from, to).await.map_err(map_error)?;
        }
        Ok(())
    }

    pub async fn delete(&self, key: &str) -> Result<()> {
        let mut conn = self.conn().await?;
        let _: () = conn.del(key).await.map_err(format_redis_error)?;
        Ok(())
    }
}

fn encode_expiration(expires: Duration) -> Result<u64> {
    u64::try_from(expires.as_nanos().div_ceil(1_000_000))
        .ok()
        .filter(|ttl| (1..=i64::MAX as u64).contains(ttl))
        .ok_or_else(|| {
            Error::new(
                ErrorKind::ConfigInvalid,
                "expires must be positive and fit in Redis milliseconds",
            )
        })
}

fn resolve_expiration(
    expires: Option<Duration>,
    default_ttl: Option<Duration>,
) -> Result<Option<u64>> {
    expires.or(default_ttl).map(encode_expiration).transpose()
}

pub fn format_redis_error(e: RedisError) -> Error {
    Error::new(ErrorKind::Unexpected, e.category())
        .set_source(e)
        .set_temporary()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_redis_expiration() {
        assert_eq!(resolve_expiration(None, None).unwrap(), None);
        let err = resolve_expiration(None, Some(Duration::ZERO)).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

        for ttl in [
            Duration::from_nanos(1),
            Duration::from_micros(500),
            Duration::from_millis(1),
        ] {
            assert_eq!(resolve_expiration(None, Some(ttl)).unwrap(), Some(1));
        }

        assert_eq!(
            resolve_expiration(None, Some(Duration::from_millis(500))).unwrap(),
            Some(500)
        );
        assert_eq!(
            resolve_expiration(None, Some(Duration::from_millis(1500))).unwrap(),
            Some(1500)
        );
        assert_eq!(
            resolve_expiration(None, Some(Duration::from_nanos(1_500_000_001))).unwrap(),
            Some(1501)
        );
        assert_eq!(
            resolve_expiration(
                Some(Duration::from_secs(2)),
                Some(Duration::from_millis(500))
            )
            .unwrap(),
            Some(2000)
        );

        let err =
            resolve_expiration(Some(Duration::ZERO), Some(Duration::from_secs(60))).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    }

    #[test]
    fn encode_redis_expiration_bounds() {
        let max_ms = Duration::from_millis(i64::MAX as u64);
        assert_eq!(encode_expiration(max_ms).unwrap(), i64::MAX as u64);

        for ttl in [
            Duration::ZERO,
            max_ms + Duration::from_nanos(1),
            Duration::MAX,
        ] {
            let err = encode_expiration(ttl).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        }
    }
}
