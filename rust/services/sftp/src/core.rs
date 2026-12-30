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

use std::borrow::Cow;
use std::fmt::Debug;
use std::future::Future;
use std::io;
use std::ops::Deref;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use asyncband::pool::{ManageObject, ObjectStatus, unbounded};
use asyncband::semaphore::{OwnedSemaphorePermit, Semaphore};
use log::debug;
use opendal_core::raw::*;
use opendal_core::*;
use russh::client;
use russh::keys::PrivateKeyWithHashAlg;
use russh::keys::ssh_key::Algorithm;
use russh::keys::ssh_key::HashAlg;
use russh_sftp::client::RawSftpSession;
use russh_sftp::client::error::Error as SftpClientError;
use russh_sftp::client::rawsession::Limits;
use russh_sftp::extensions;
use russh_sftp::protocol::{FileAttributes, OpenFlags, SftpHandle, SftpString, StatusCode};
use tokio::net::TcpStream;
use url::Url;

use super::known_hosts::HostKeyVerifier;

const POOL_CAPACITY: usize = 64;

/// SSH handshakes that one pool runs at a time. OpenSSH starts to drop
/// unauthenticated connections at 10 (`MaxStartups 10:30:100`).
pub(crate) const MAX_CONCURRENT_HANDSHAKES: usize = 4;

/// Payload limit of one read or write when the server does not send
/// `limits@openssh.com`. SFTP v3 servers must accept packets of 32 KiB.
const DEFAULT_PAYLOAD_LEN: u64 = 32 * 1024;

/// Bytes of a packet that a read or write request header can use. OpenSSH
/// keeps the same distance between its packet and payload limits.
const REQUEST_HEADER_LEN: u64 = 1024;

const COPY_DATA: &str = "copy-data";

/// The only SFTP protocol version that the client implements.
const SFTP_VERSION: u32 = 3;

/// How long a request that no caller waits for can keep its connection, such
/// as the close of a dropped handle. After that the connection is retired.
pub(crate) const ABANDONED_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// SSH server address and login user parsed from the `endpoint` option.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SshEndpoint {
    pub user: Option<String>,
    pub host: String,
    pub port: u16,
}

impl SshEndpoint {
    /// Parses `[user@]host[:port]` or `ssh://[user@]host[:port]`.
    ///
    /// The port defaults to 22. An IPv6 address must be in brackets.
    pub fn parse(endpoint: &str) -> Result<Self> {
        // The endpoint can contain a password, so errors do not include it.
        let invalid = |reason: &str| {
            Error::new(
                ErrorKind::ConfigInvalid,
                format!("sftp endpoint is invalid: {reason}"),
            )
        };

        let url = if endpoint.contains("://") {
            Url::parse(endpoint)
        } else {
            Url::parse(&format!("ssh://{endpoint}"))
        }
        .map_err(|err| invalid("expected `[user@]host[:port]`").set_source(err))?;

        if url.scheme() != "ssh" {
            return Err(invalid("the scheme must be `ssh`"));
        }
        // Url normalizes an empty password away, including its separator.
        let authority = endpoint
            .split_once("://")
            .map_or(endpoint, |(_, rest)| rest);
        if url.password().is_some()
            || authority
                .rsplit_once('@')
                .is_some_and(|(user, _)| user.contains(':'))
        {
            return Err(invalid("passwords are not supported"));
        }
        if !matches!(url.path(), "" | "/") || url.query().is_some() || url.fragment().is_some() {
            return Err(invalid("set the remote directory with `root`"));
        }

        let host = match url.host() {
            Some(url::Host::Domain(host)) => host.to_string(),
            Some(url::Host::Ipv4(addr)) => addr.to_string(),
            Some(url::Host::Ipv6(addr)) => addr.to_string(),
            None => String::new(),
        };
        if host.is_empty() {
            return Err(invalid("the host is empty"));
        }

        let user = match url.username() {
            "" => None,
            user => Some(
                percent_encoding::percent_decode_str(user)
                    .decode_utf8()
                    .map_err(|err| invalid("the user is not valid UTF-8").set_source(err))?
                    .into_owned(),
            ),
        };

        Ok(Self {
            user,
            host,
            port: url.port().unwrap_or(22),
        })
    }

    /// Returns the name that `known_hosts` records for this server.
    pub fn known_hosts_name(&self) -> String {
        if self.port == 22 {
            self.host.clone()
        } else {
            format!("[{}]:{}", self.host, self.port)
        }
    }
}

pub struct SftpCore {
    pub info: ServiceInfo,
    pub capability: Capability,
    pub root: String,
    client: Arc<unbounded::Pool<SftpClient, Manager>>,
    capacity: Arc<Semaphore>,
    acquire_timeout: Option<Duration>,
}

impl Debug for SftpCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SftpCore")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl SftpCore {
    pub fn new(
        info: ServiceInfo,
        capability: Capability,
        manager: Manager,
        acquire_timeout: Option<Duration>,
    ) -> Self {
        Self {
            info,
            capability,
            root: manager.root.clone(),
            client: unbounded::Pool::new(unbounded::PoolConfig::default(), manager),
            capacity: Arc::new(Semaphore::new(POOL_CAPACITY)),
            acquire_timeout,
        }
    }

    pub async fn connect(&self) -> Result<SftpConnection> {
        let permit = connection_stage(self.acquire_timeout, "waiting for pool capacity", async {
            Ok(self.capacity.clone().acquire_owned(1).await)
        })
        .await?;
        let object = self.client.get().await?;
        Ok(SftpConnection {
            object,
            _permit: permit,
        })
    }

    /// Returns the server path for an OpenDAL path.
    pub fn remote_path(&self, path: &str) -> String {
        remote_path(&self.root, path)
    }
}

/// Returns the server path for `path` under `root`.
///
/// An empty root keeps the path relative to the login directory.
fn remote_path(root: &str, path: &str) -> String {
    let joined = if root.is_empty() {
        build_absolute_path("/", path)
    } else {
        build_rooted_absolute_path(root, path)
    };

    // OpenSSH for Windows rejects a path with a trailing separator.
    match joined.trim_end_matches('/') {
        "" if root.is_empty() => ".".to_string(),
        "" => "/".to_string(),
        trimmed => trimmed.to_string(),
    }
}

pub struct SftpConnection {
    // Return the connection to the pool before another checkout can take its slot.
    object: unbounded::Object<SftpClient, Manager>,
    _permit: OwnedSemaphorePermit,
}

impl Deref for SftpConnection {
    type Target = SftpClient;

    fn deref(&self) -> &Self::Target {
        &self.object
    }
}

/// An authenticated SSH connection with an open SFTP session.
pub struct SftpClient {
    pub sftp: RawSftpSession,
    /// Largest payload of one read request.
    pub read_len: u32,
    /// Largest payload of one write request.
    pub write_len: u32,
    pub posix_rename: bool,
    pub copy_data: bool,
    /// The runtime of the SSH connection tasks.
    pub runtime: tokio::runtime::Handle,
    /// Set when a request or handle on this connection is left in an unknown
    /// state. The pool then discards the connection instead of reusing it.
    retired: AtomicBool,
    _ssh: client::Handle<SshHandler>,
}

impl SftpClient {
    /// Closes the SFTP session, which releases its handles on the server, and
    /// keeps the pool from reusing the connection.
    pub fn retire(&self) {
        self.retired.store(true, Ordering::Relaxed);
        if let Err(err) = self.sftp.close_session() {
            debug!("failed to close retired SFTP session: {err}");
        }
    }

    pub fn is_retired(&self) -> bool {
        self.retired.load(Ordering::Relaxed)
    }
}

/// Retires the connection if a request is dropped before its reply arrives.
struct RetireOnCancel<'a> {
    client: &'a SftpClient,
    armed: bool,
}

impl<'a> RetireOnCancel<'a> {
    fn new(client: &'a SftpClient) -> Self {
        Self {
            client,
            armed: true,
        }
    }

    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for RetireOnCancel<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.client.retire();
        }
    }
}

/// An open file or directory handle on a pooled connection.
///
/// The connection stays checked out while a handle is open. Dropping the
/// handle without [`OpenHandle::close`] closes it in the background.
pub struct OpenHandle {
    conn: Arc<SftpConnection>,
    handle: Option<SftpHandle>,
}

impl OpenHandle {
    /// Opens a file with `flags`.
    pub async fn open(
        conn: Arc<SftpConnection>,
        path: SftpString,
        flags: OpenFlags,
    ) -> Result<Self, SftpClientError> {
        // A cancelled open can leave a handle on the server that nothing closes.
        let pending = RetireOnCancel::new(&conn);
        let result = conn.sftp.open(path, flags, FileAttributes::empty()).await;
        pending.disarm();
        Ok(Self::new(conn, result?.handle))
    }

    /// Opens a directory to list.
    pub async fn open_dir(
        conn: Arc<SftpConnection>,
        path: SftpString,
    ) -> Result<Self, SftpClientError> {
        let pending = RetireOnCancel::new(&conn);
        let result = conn.sftp.opendir(path).await;
        pending.disarm();
        Ok(Self::new(conn, result?.handle))
    }

    fn new(conn: Arc<SftpConnection>, handle: SftpHandle) -> Self {
        Self {
            conn,
            handle: Some(handle),
        }
    }

    pub fn client(&self) -> &SftpClient {
        &self.conn
    }

    pub fn handle(&self) -> &SftpHandle {
        self.handle
            .as_ref()
            .expect("handle must stay open until close")
    }

    pub async fn close(mut self) -> Result<()> {
        let handle = self.handle.take().expect("handle must not be closed twice");
        // The server can still hold the handle if the close fails or nobody
        // waits for its reply.
        let pending = RetireOnCancel::new(&self.conn);
        let result = self.conn.sftp.close(handle).await;
        if result.is_ok() {
            pending.disarm();
        }
        result.map(|_| ()).map_err(parse_sftp_error)
    }
}

impl Drop for OpenHandle {
    fn drop(&mut self) {
        let Some(handle) = self.handle.take() else {
            return;
        };
        let conn = self.conn.clone();
        self.conn.runtime.spawn(async move {
            match tokio::time::timeout(ABANDONED_REQUEST_TIMEOUT, conn.sftp.close(handle)).await {
                Ok(Ok(_)) => {}
                // The handle can still be open on the server.
                Ok(Err(err)) => {
                    debug!("failed to close dropped SFTP handle: {err}");
                    conn.retire();
                }
                Err(_) => {
                    debug!("timed out closing dropped SFTP handle");
                    conn.retire();
                }
            }
        });
    }
}

pub(super) enum Authentication {
    Password(String),
    PublicKey(Option<PathBuf>),
}

pub struct Manager {
    pub(super) endpoint: SshEndpoint,
    pub(super) root: String,
    pub(super) user: String,
    pub(super) authentication: Authentication,
    pub(super) host_keys: HostKeyVerifier,
    pub(super) connect_timeout: Option<Duration>,
    pub(super) handshakes: Semaphore,
}

impl Manager {
    async fn connect_ssh(&self) -> Result<client::Handle<SshHandler>> {
        let host = self.endpoint.known_hosts_name();
        let mut config = client::Config::default();
        config.preferred.key = Cow::Owned(prefer_recorded_algorithms(
            &config.preferred.key,
            &self.host_keys.recorded_algorithms(&host),
        ));

        let handler = SshHandler {
            host,
            host_keys: self.host_keys.clone(),
        };
        let stream = TcpStream::connect((self.endpoint.host.as_str(), self.endpoint.port))
            .await
            .map_err(|err| parse_ssh_error(russh::Error::IO(err)))?;
        let (stream, socket) = shutdown_on_drop(stream)?;
        let mut ssh = client::connect_stream(Arc::new(config), stream, handler)
            .await
            .map_err(SshClientError::into_error)?;

        self.authenticate(&mut ssh, &self.user).await?;
        socket.disarm();
        Ok(ssh)
    }

    async fn authenticate(&self, ssh: &mut client::Handle<SshHandler>, user: &str) -> Result<()> {
        let key = match &self.authentication {
            Authentication::Password(password) => {
                let result = ssh
                    .authenticate_password(user, password.as_str())
                    .await
                    .map_err(parse_ssh_error)?;
                if result.success() {
                    return Ok(());
                }
                return Err(Error::new(
                    ErrorKind::PermissionDenied,
                    "SSH password authentication failed",
                ));
            }
            Authentication::PublicKey(key) => key,
        };

        let mut rsa_hash = RsaHash::default();
        if let Some(path) = key {
            let key = russh::keys::load_secret_key(path, None).map_err(|err| {
                // `key` can hold the private key itself by mistake, so do not print it.
                Error::new(
                    ErrorKind::ConfigInvalid,
                    "failed to load the SSH private key file set in `key`",
                )
                .set_source(err)
            })?;
            if authenticate_with_key(ssh, user, key, &mut rsa_hash).await? {
                return Ok(());
            }
            return Err(authentication_failed(&[]));
        }

        // Keys that could not be tried. They explain a failed authentication.
        let mut skipped = Vec::new();
        let mut rejected = false;
        let result = async {
            if authenticate_with_agent(ssh, user, &mut rsa_hash, &mut rejected, &mut skipped)
                .await?
            {
                return Ok(true);
            }
            for path in default_identity_files() {
                if !path.exists() {
                    continue;
                }
                // Like OpenSSH, skip a default identity file that cannot be loaded.
                let key = match russh::keys::load_secret_key(&path, None) {
                    Ok(key) => key,
                    Err(err) => {
                        skipped.push(format!("{}: {err}", path.display()));
                        continue;
                    }
                };
                if authenticate_with_key(ssh, user, key, &mut rsa_hash).await? {
                    return Ok(true);
                }
                rejected = true;
            }
            Ok(false)
        }
        .await;
        match result {
            Ok(true) => Ok(()),
            Ok(false) => Err(authentication_failed(&skipped)),
            // A server closes the connection after `MaxAuthTries` rejected keys.
            Err(err) if rejected && ssh.is_closed() => {
                Err(authentication_failed(&skipped).set_source(err))
            }
            Err(err) => Err(err),
        }
    }

    async fn initialize_root(&self, sftp: &RawSftpSession) -> Result<()> {
        match self.root.strip_prefix('/') {
            Some(root) => create_dir_all(sftp, "/", root).await,
            None => Ok(()),
        }
    }
}

/// The error omits the user, which can come from the endpoint.
fn authentication_failed(skipped: &[String]) -> Error {
    let err = Error::new(
        ErrorKind::PermissionDenied,
        "SSH public key authentication failed",
    );
    if skipped.is_empty() {
        err
    } else {
        err.with_context("skipped", skipped.join("; "))
    }
}

/// The signature hash for RSA keys. The client asks the server once, and only
/// for an RSA key, because the server can take a second to answer.
#[derive(Default)]
struct RsaHash(Option<Option<HashAlg>>);

impl RsaHash {
    async fn for_key(
        &mut self,
        ssh: &client::Handle<SshHandler>,
        key: &Algorithm,
    ) -> Result<Option<HashAlg>> {
        if !matches!(key, Algorithm::Rsa { .. }) {
            return Ok(None);
        }
        if self.0.is_none() {
            let hash = ssh
                .best_supported_rsa_hash()
                .await
                .map_err(parse_ssh_error)?
                .flatten();
            self.0 = Some(hash);
        }
        Ok(self.0.flatten())
    }
}

async fn authenticate_with_key(
    ssh: &mut client::Handle<SshHandler>,
    user: &str,
    key: russh::keys::PrivateKey,
    rsa_hash: &mut RsaHash,
) -> Result<bool> {
    let hash = rsa_hash.for_key(ssh, &key.algorithm()).await?;
    let key = PrivateKeyWithHashAlg::new(Arc::new(key), hash);
    let result = ssh
        .authenticate_publickey(user, key)
        .await
        .map_err(parse_ssh_error)?;
    Ok(result.success())
}

#[cfg(unix)]
async fn authenticate_with_agent(
    ssh: &mut client::Handle<SshHandler>,
    user: &str,
    rsa_hash: &mut RsaHash,
    rejected: &mut bool,
    skipped: &mut Vec<String>,
) -> Result<bool> {
    use russh::AgentAuthError;
    use russh::keys::agent::AgentIdentity;
    use russh::keys::agent::client::AgentClient;

    if std::env::var_os("SSH_AUTH_SOCK").is_none() {
        return Ok(false);
    }
    let mut agent = match AgentClient::connect_env().await {
        Ok(agent) => agent,
        Err(err) => {
            skipped.push(format!("SSH agent: {err}"));
            return Ok(false);
        }
    };
    let identities = match agent.request_identities().await {
        Ok(identities) => identities,
        Err(err) => {
            skipped.push(format!("SSH agent: {err}"));
            return Ok(false);
        }
    };

    for identity in identities {
        let AgentIdentity::PublicKey { key, .. } = identity else {
            continue;
        };
        let fingerprint = key.fingerprint(HashAlg::Sha256);
        let hash = rsa_hash.for_key(ssh, &key.algorithm()).await?;
        match ssh
            .authenticate_publickey_with(user, key, hash, &mut agent)
            .await
        {
            Ok(result) if result.success() => return Ok(true),
            Ok(_) => *rejected = true,
            // The agent can refuse to sign with one key and still hold others.
            Err(AgentAuthError::Key(err)) => {
                skipped.push(format!("SSH agent key {fingerprint}: {err}"))
            }
            Err(AgentAuthError::Send(_)) => return Err(parse_ssh_error(russh::Error::SendError)),
        }
    }
    Ok(false)
}

#[cfg(not(unix))]
async fn authenticate_with_agent(
    _: &mut client::Handle<SshHandler>,
    _: &str,
    _: &mut RsaHash,
    _: &mut bool,
    _: &mut Vec<String>,
) -> Result<bool> {
    Ok(false)
}

/// Moves the recorded host key algorithms to the front, like OpenSSH, so that a
/// server with several host keys presents one that `known_hosts` records.
fn prefer_recorded_algorithms(supported: &[Algorithm], recorded: &[Algorithm]) -> Vec<Algorithm> {
    // An RSA key signs with several hash algorithms.
    let is_recorded = |algorithm: &&Algorithm| {
        recorded.iter().any(|r| {
            r == *algorithm
                || matches!(
                    (r, algorithm),
                    (Algorithm::Rsa { .. }, Algorithm::Rsa { .. })
                )
        })
    };
    let (mut preferred, others): (Vec<_>, Vec<_>) = supported.iter().partition(is_recorded);
    preferred.extend(others);
    preferred.into_iter().cloned().collect()
}

/// Shuts the socket down unless the SSH setup finishes. russh runs the session
/// in its own task, which keeps the socket after a timeout drops the setup.
struct ShutdownOnDrop(Option<std::net::TcpStream>);

impl ShutdownOnDrop {
    fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for ShutdownOnDrop {
    fn drop(&mut self) {
        if let Some(socket) = self.0.take() {
            let _ = socket.shutdown(std::net::Shutdown::Both);
        }
    }
}

fn shutdown_on_drop(stream: TcpStream) -> Result<(TcpStream, ShutdownOnDrop)> {
    let io = |err: io::Error| parse_ssh_error(russh::Error::IO(err));
    let stream = stream.into_std().map_err(io)?;
    let socket = stream.try_clone().map_err(io)?;
    let stream = TcpStream::from_std(stream).map_err(io)?;
    Ok((stream, ShutdownOnDrop(Some(socket))))
}

/// Expands a leading `~` to the home directory, as the OpenSSH client does.
pub(crate) fn expand_home(path: &str) -> PathBuf {
    let is_separator = |c: char| c == '/' || c == std::path::MAIN_SEPARATOR;
    let rest = match path.strip_prefix('~') {
        Some(rest) if rest.is_empty() || rest.starts_with(is_separator) => {
            rest.trim_start_matches(is_separator)
        }
        _ => return PathBuf::from(path),
    };
    match std::env::home_dir() {
        Some(home) if rest.is_empty() => home,
        Some(home) => home.join(rest),
        None => PathBuf::from(path),
    }
}

fn default_identity_files() -> Vec<PathBuf> {
    let Some(home) = std::env::home_dir() else {
        return Vec::new();
    };
    ["id_rsa", "id_ecdsa", "id_ed25519"]
        .into_iter()
        .map(|name| home.join(".ssh").join(name))
        .collect()
}

async fn open_sftp(ssh: client::Handle<SshHandler>) -> Result<SftpClient> {
    let channel = ssh.channel_open_session().await.map_err(parse_ssh_error)?;
    channel
        .request_subsystem(true, "sftp")
        .await
        .map_err(parse_ssh_error)?;

    let config = russh_sftp::client::Config {
        // OpenDAL's TimeoutLayer bounds operations. A per-request limit would
        // also abort a server-side copy of a large file.
        request_timeout_secs: u64::MAX,
        ..Default::default()
    };
    let max_packet_len = u64::from(config.max_packet_len);
    let mut sftp = RawSftpSession::new_with_config(channel.into_stream(), config);
    let version = sftp.init().await.map_err(parse_sftp_error)?;
    if version.version != SFTP_VERSION {
        return Err(Error::new(
            ErrorKind::Unsupported,
            "sftp server does not use protocol version 3",
        )
        .with_context("version", version.version));
    }
    let has_extension = |name: &str| version.extensions.get(name).is_some_and(|v| v == "1");

    let mut read_len = DEFAULT_PAYLOAD_LEN;
    let mut write_len = DEFAULT_PAYLOAD_LEN;
    if has_extension(extensions::LIMITS) {
        let limits = Limits::from(sftp.limits().await.map_err(parse_sftp_error)?);
        sftp.set_limits(limits);
        read_len = limits.read_len.unwrap_or(read_len);
        write_len = limits.write_len.unwrap_or(write_len);
        if let Some(packet_len) = limits.packet_len {
            let payload_len = packet_len.saturating_sub(REQUEST_HEADER_LEN);
            read_len = read_len.min(payload_len);
            write_len = write_len.min(payload_len);
        }
    }
    // The client drops a response packet that exceeds its own limit.
    read_len = read_len.min(max_packet_len - REQUEST_HEADER_LEN);

    Ok(SftpClient {
        read_len: payload_len_u32(read_len)?,
        write_len: payload_len_u32(write_len)?,
        posix_rename: has_extension(extensions::POSIX_RENAME),
        copy_data: has_extension(COPY_DATA),
        sftp,
        runtime: tokio::runtime::Handle::current(),
        retired: AtomicBool::new(false),
        _ssh: ssh,
    })
}

fn payload_len_u32(len: u64) -> Result<u32> {
    match u32::try_from(len) {
        Ok(len) if len > 0 => Ok(len),
        _ => Err(Error::new(
            ErrorKind::Unexpected,
            "sftp server advertises an unusable payload limit",
        )
        .with_context("limit", len)),
    }
}

pub(crate) async fn create_dir_all(sftp: &RawSftpSession, root: &str, path: &str) -> Result<()> {
    let mut current = root.to_string();
    for segment in path.split('/').filter(|v| !v.is_empty() && *v != ".") {
        current.push_str(segment);
        if let Err(error) = sftp.mkdir(current.as_str(), FileAttributes::empty()).await {
            // Servers may reject mkdir even when an existing directory can be used.
            if !matches!(
                &error,
                SftpClientError::Status(status)
                    if matches!(status.status_code, StatusCode::Failure | StatusCode::PermissionDenied)
            ) {
                return Err(parse_sftp_error(error));
            }
            match sftp.stat(current.as_str()).await {
                Ok(attrs) if attrs.attrs.file_type().is_dir() => {}
                Ok(_) => {
                    return Err(Error::new(
                        ErrorKind::NotADirectory,
                        "path exists and is not a directory",
                    )
                    .set_source(error));
                }
                Err(err) if classify_sftp_error(&err).1 => return Err(parse_sftp_error(err)),
                _ => return Err(parse_sftp_error(error)),
            }
        }
        current.push('/');
    }

    Ok(())
}

impl ManageObject for Manager {
    type Object = SftpClient;
    type Error = Error;

    async fn create(&self) -> Result<Self::Object, Self::Error> {
        let ssh = {
            let _handshake = connection_stage(
                self.connect_timeout,
                "waiting for an SSH handshake slot",
                async { Ok(self.handshakes.acquire(1).await) },
            )
            .await?;
            connection_stage(
                self.connect_timeout,
                "SSH connection and authentication",
                self.connect_ssh(),
            )
            .await?
        };

        let client = connection_stage(
            self.connect_timeout,
            "SFTP subsystem initialization",
            open_sftp(ssh),
        )
        .await?;

        connection_stage(
            self.connect_timeout,
            "SFTP root initialization",
            self.initialize_root(&client.sftp),
        )
        .await
        .map_err(|err| err.with_context("root", &self.root))?;

        debug!("sftp connection created at {}", self.root);
        Ok(client)
    }

    async fn is_recyclable(
        &self,
        o: &mut Self::Object,
        _: &ObjectStatus,
    ) -> Result<(), Self::Error> {
        if o.is_retired() {
            debug!("discarding retired SFTP connection");
            return Err(Error::new(
                ErrorKind::Unexpected,
                "sftp connection is retired",
            ));
        }
        let result = connection_stage(
            self.connect_timeout,
            "SFTP connection health check",
            async {
                o.sftp
                    .stat(remote_path(&self.root, "/"))
                    .await
                    .map_err(parse_sftp_error)?;
                Ok(())
            },
        )
        .await;
        if let Err(err) = &result {
            // The pool discards the failed connection and tries another checkout.
            debug!("discarding pooled SFTP connection: {err:?}");
        }
        result
    }
}

/// Checks the server host key against `known_hosts` during the SSH handshake.
pub struct SshHandler {
    host: String,
    host_keys: HostKeyVerifier,
}

impl client::Handler for SshHandler {
    type Error = SshClientError;

    async fn check_server_key(
        &mut self,
        server_key: &russh::keys::PublicKeyOrCertificate,
    ) -> Result<bool, Self::Error> {
        let key = match server_key {
            russh::keys::PublicKeyOrCertificate::PublicKey { key, .. } => key,
            // The client does not ask for host certificates.
            russh::keys::PublicKeyOrCertificate::Certificate(_) => {
                return Err(SshClientError::HostKey(Error::new(
                    ErrorKind::PermissionDenied,
                    "host key verification failed: host certificates are not supported",
                )));
            }
        };
        self.host_keys
            .verify(&self.host, key)
            .map_err(SshClientError::HostKey)?;
        Ok(true)
    }
}

#[derive(Debug)]
pub enum SshClientError {
    Ssh(russh::Error),
    HostKey(Error),
}

impl From<russh::Error> for SshClientError {
    fn from(err: russh::Error) -> Self {
        Self::Ssh(err)
    }
}

impl SshClientError {
    fn into_error(self) -> Error {
        match self {
            Self::Ssh(err) => parse_ssh_error(err),
            Self::HostKey(err) => err,
        }
    }
}

async fn connection_stage<T>(
    timeout: Option<Duration>,
    stage: &'static str,
    future: impl Future<Output = Result<T>>,
) -> Result<T> {
    let result = match timeout {
        Some(timeout) => tokio::time::timeout(timeout, future)
            .await
            .unwrap_or_else(|err| {
                Err(
                    Error::new(ErrorKind::Unexpected, "SFTP connection timed out")
                        .set_temporary()
                        .set_source(err),
                )
            }),
        None => future.await,
    };
    result.map_err(|err| err.with_context("stage", stage))
}

pub fn parse_sftp_error(e: SftpClientError) -> Error {
    let (kind, temporary) = classify_sftp_error(&e);
    let error = Error::new(kind, "sftp error").set_source(e);
    if temporary {
        error.set_temporary()
    } else {
        error
    }
}

fn classify_sftp_error(error: &SftpClientError) -> (ErrorKind, bool) {
    match error {
        SftpClientError::Status(status) => match status.status_code {
            StatusCode::NoSuchFile => (ErrorKind::NotFound, false),
            StatusCode::PermissionDenied => (ErrorKind::PermissionDenied, false),
            StatusCode::OpUnsupported => (ErrorKind::Unsupported, false),
            StatusCode::Failure | StatusCode::NoConnection | StatusCode::ConnectionLost => {
                (ErrorKind::Unexpected, true)
            }
            _ => (ErrorKind::Unexpected, false),
        },
        // These report a broken or closed SSH channel.
        SftpClientError::IO(_)
        | SftpClientError::Timeout
        | SftpClientError::UnexpectedBehavior(_) => (ErrorKind::Unexpected, true),
        _ => (ErrorKind::Unexpected, false),
    }
}

pub fn parse_ssh_error(e: russh::Error) -> Error {
    let (kind, temporary) = classify_ssh_error(&e);
    let error = Error::new(kind, "SSH error").set_source(e);
    if temporary {
        error.set_temporary()
    } else {
        error
    }
}

fn classify_ssh_error(error: &russh::Error) -> (ErrorKind, bool) {
    match error {
        russh::Error::IO(err) => classify_io_error(err),
        russh::Error::Disconnect
        | russh::Error::HUP
        | russh::Error::ConnectionTimeout
        | russh::Error::KeepaliveTimeout
        | russh::Error::InactivityTimeout
        | russh::Error::SendError
        | russh::Error::RecvError => (ErrorKind::Unexpected, true),
        _ => (ErrorKind::Unexpected, false),
    }
}

fn classify_io_error(error: &io::Error) -> (ErrorKind, bool) {
    match error.kind() {
        io::ErrorKind::PermissionDenied => (ErrorKind::PermissionDenied, false),
        io::ErrorKind::NotFound => (ErrorKind::NotFound, false),
        io::ErrorKind::TimedOut
        | io::ErrorKind::ConnectionRefused
        | io::ErrorKind::ConnectionReset
        | io::ErrorKind::ConnectionAborted
        | io::ErrorKind::NotConnected
        | io::ErrorKind::NetworkUnreachable
        | io::ErrorKind::HostUnreachable
        | io::ErrorKind::BrokenPipe
        | io::ErrorKind::UnexpectedEof => (ErrorKind::Unexpected, true),
        _ => (ErrorKind::Unexpected, false),
    }
}

pub(crate) fn is_not_found(e: &SftpClientError) -> bool {
    matches!(e, SftpClientError::Status(status) if status.status_code == StatusCode::NoSuchFile)
}

pub(crate) fn is_sftp_failure(e: &SftpClientError) -> bool {
    matches!(e, SftpClientError::Status(status) if status.status_code == StatusCode::Failure)
}

pub(crate) fn is_eof(e: &SftpClientError) -> bool {
    matches!(e, SftpClientError::Status(status) if status.status_code == StatusCode::Eof)
}

pub fn to_metadata(attrs: &FileAttributes) -> Result<Metadata> {
    let file_type = attrs.file_type();
    let mut metadata = if file_type.is_file() {
        MetadataBuilder::file(attrs.size.ok_or_else(|| {
            Error::new(
                ErrorKind::Unexpected,
                "sftp metadata does not contain file length",
            )
        })?)
    } else if file_type.is_dir() {
        MetadataBuilder::dir()
    } else {
        MetadataBuilder::unknown()
    };

    if let Ok(modified) = attrs.modified()
        && let Ok(m) = Timestamp::try_from(modified)
    {
        metadata.last_modified(m);
    }

    Ok(metadata.build())
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;

    use russh_sftp::protocol::Status;

    use super::*;
    use crate::Sftp;
    use crate::known_hosts::KnownHostsStrategy;
    use crate::test_server::{Faults, TEST_PASSWORD, TestServer};

    fn manager(endpoint: &str) -> Manager {
        Manager {
            endpoint: SshEndpoint::parse(endpoint).unwrap(),
            root: String::new(),
            user: "user".to_string(),
            authentication: Authentication::PublicKey(None),
            host_keys: HostKeyVerifier::new(KnownHostsStrategy::Strict),
            connect_timeout: None,
            handshakes: Semaphore::new(MAX_CONCURRENT_HANDSHAKES),
        }
    }

    #[tokio::test]
    async fn password_authentication_refusal_is_permanent() {
        let server = TestServer::start(Faults::default()).await;
        let endpoint = server.endpoint();
        let builder = || {
            Sftp::default()
                .endpoint(&endpoint)
                .user("test")
                .known_hosts_strategy("accept")
        };

        let op = Operator::new(builder().password(TEST_PASSWORD)).unwrap();
        assert!(op.stat("directory/").await.unwrap().is_dir());

        let wrong_password = "sftp-fixture-wrong-password";
        let op = Operator::new(builder().password(wrong_password)).unwrap();
        let error = op.stat("directory/").await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::PermissionDenied);
        assert!(error.is_permanent());
        let diagnostics = format!("{error}\n{error:?}");
        assert!(diagnostics.contains("SSH password authentication failed"));
        assert!(!diagnostics.contains(wrong_password));
    }

    #[tokio::test]
    async fn key_errors_omit_the_configured_value() {
        let server = TestServer::start(Faults::default()).await;
        for key in [
            "-----BEGIN OPENSSH PRIVATE KEY-----\nfixture-secret\n-----END OPENSSH PRIVATE KEY-----\n",
            "fixture-secret",
        ] {
            let op = Operator::new(
                Sftp::default()
                    .endpoint(&server.endpoint())
                    .user("test")
                    .key(key)
                    .known_hosts_strategy("accept"),
            )
            .unwrap();
            let error = op.stat("directory/").await.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::ConfigInvalid);
            assert!(error.source().is_some());
            let diagnostics = format!("{error}\n{error:?}");
            assert!(!diagnostics.contains("fixture-secret"), "{diagnostics}");
            assert!(diagnostics.contains("set in `key`"), "{diagnostics}");
        }
    }

    #[tokio::test]
    async fn empty_writer_reports_file_metadata() {
        let server = TestServer::start(Faults::default()).await;
        let op = Operator::new(
            Sftp::default()
                .endpoint(&server.endpoint())
                .user("test")
                .password(TEST_PASSWORD)
                .known_hosts_strategy("accept"),
        )
        .unwrap();

        let meta = op.writer("empty").await.unwrap().close().await.unwrap();
        assert!(meta.is_file());
        assert_eq!(meta.content_length(), 0);
        assert!(op.info().capability().write_can_empty());
    }

    #[tokio::test]
    async fn checkout_times_out_when_capacity_is_reserved_without_idle_connections() {
        let core = SftpCore::new(
            ServiceInfo::new("sftp", "", ""),
            Capability::default(),
            manager("127.0.0.1"),
            Some(Duration::from_millis(10)),
        );
        let _reserved = core.capacity.clone().acquire_owned(POOL_CAPACITY).await;

        let error = tokio::time::timeout(Duration::from_secs(3), core.connect())
            .await
            .expect("checkout should respect the pool wait limit")
            .err()
            .expect("all pool slots are reserved");
        assert!(error.is_temporary(), "{error:?}");
        assert!(error.to_string().contains("waiting for pool capacity"));
        assert!(error.source().unwrap().is::<tokio::time::error::Elapsed>());
    }

    #[tokio::test(start_paused = true)]
    async fn build_applies_the_pool_wait_timeout() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = listener.local_addr().unwrap().to_string();
        for (configured, override_timeout, expected) in [
            (None, None, Some(Duration::from_secs(10))),
            (Some("0s"), None, None),
            (
                Some("5s"),
                Some(Duration::from_millis(500)),
                Some(Duration::from_millis(500)),
            ),
        ] {
            let options = [("endpoint".to_string(), endpoint.clone())]
                .into_iter()
                .chain(configured.map(|value| ("acquire_timeout".to_string(), value.to_string())));
            let config = crate::SftpConfig::from_iter(options).unwrap();
            let mut builder = config.into_builder().connect_timeout(Duration::ZERO);
            if let Some(timeout) = override_timeout {
                builder = builder.acquire_timeout(timeout);
            }
            let op = Operator::new(builder).unwrap();

            // The listener never answers the SSH handshake. Poll the checkouts once to
            // reserve the pool slots, then hold them while the extra checkout waits.
            let mut checkouts: Vec<_> = (0..POOL_CAPACITY)
                .map(|_| Box::pin(op.stat("file")))
                .collect();
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            for checkout in &mut checkouts {
                assert!(checkout.as_mut().poll(&mut cx).is_pending());
            }

            assert_checkout_timeout(op.stat("file"), expected, "waiting for pool capacity").await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn build_applies_the_connection_setup_timeout() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = listener.local_addr().unwrap().to_string();
        for (configured, override_timeout, expected) in [
            (None, None, Some(Duration::from_secs(10))),
            (Some("5s"), Some(Duration::ZERO), None),
            (Some("500ms"), None, Some(Duration::from_millis(500))),
        ] {
            let options = [("endpoint".to_string(), endpoint.clone())]
                .into_iter()
                .chain(configured.map(|value| ("connect_timeout".to_string(), value.to_string())));
            let config = crate::SftpConfig::from_iter(options).unwrap();
            let mut builder = config.into_builder();
            if let Some(timeout) = override_timeout {
                builder = builder.connect_timeout(timeout);
            }
            let op = Operator::new(builder).unwrap();

            assert_checkout_timeout(
                op.stat("file"),
                expected,
                "SSH connection and authentication",
            )
            .await;
        }
    }

    async fn assert_checkout_timeout(
        checkout: impl Future<Output = Result<Metadata>>,
        expected: Option<Duration>,
        stage: &str,
    ) {
        let start = tokio::time::Instant::now();
        let result = tokio::time::timeout(Duration::from_secs(11), checkout).await;
        if let Some(expected) = expected {
            let error = result.expect("checkout deadline").expect_err("timeout");
            assert!(error.to_string().contains(stage), "{error:?}");
            let elapsed = start.elapsed();
            assert!(
                elapsed >= expected && elapsed < expected + Duration::from_millis(10),
                "expected {expected:?}, elapsed {elapsed:?}"
            );
        } else {
            assert!(
                result.is_err(),
                "checkout should have no deadline: {result:?}"
            );
        }
    }

    #[test]
    fn endpoint_accepts_openssh_and_url_forms() {
        for (endpoint, user, host, port) in [
            ("127.0.0.1", None, "127.0.0.1", 22),
            ("ssh://127.0.0.1", None, "127.0.0.1", 22),
            ("ssh://127.0.0.1:2222", None, "127.0.0.1", 2222),
            ("ssh://127.0.0.1:2222/", None, "127.0.0.1", 2222),
            ("ssh://foo@127.0.0.1:2222", Some("foo"), "127.0.0.1", 2222),
            ("foo@example.com", Some("foo"), "example.com", 22),
            ("example.com:2222", None, "example.com", 2222),
            (
                "CORP%5Calice@example.com",
                Some("CORP\\alice"),
                "example.com",
                22,
            ),
            ("[::1]:2222", None, "::1", 2222),
            ("ssh://[::1]", None, "::1", 22),
        ] {
            let parsed = SshEndpoint::parse(endpoint).unwrap();
            assert_eq!(
                parsed,
                SshEndpoint {
                    user: user.map(str::to_string),
                    host: host.to_string(),
                    port,
                },
                "{endpoint}"
            );
        }
    }

    #[tokio::test]
    async fn server_with_another_protocol_version_is_unsupported() {
        let server = TestServer::start(Faults {
            version: Some(4),
            ..Default::default()
        })
        .await;

        let err = server.core(None).connect().await.err().unwrap();
        assert_eq!(err.kind(), ErrorKind::Unsupported, "{err:?}");
        assert!(err.to_string().contains("SFTP subsystem initialization"));
    }

    #[tokio::test]
    async fn cancelled_open_retires_the_connection() {
        let server = TestServer::start(Faults {
            stall_open: true,
            ..Default::default()
        })
        .await;
        let conn = Arc::new(server.core(None).connect().await.unwrap());

        let open = OpenHandle::open(conn.clone(), "file".into(), OpenFlags::READ);
        let result = tokio::time::timeout(Duration::from_millis(100), open).await;
        assert!(result.is_err(), "the open must still be waiting");
        assert!(conn.is_retired());
    }

    #[tokio::test]
    async fn failed_close_retires_the_connection_for_the_next_checkout() {
        let server = TestServer::start(Faults {
            fail_close: true,
            ..Default::default()
        })
        .await;
        let core = server.core(None);
        let conn = Arc::new(core.connect().await.unwrap());
        let file = OpenHandle::open(conn.clone(), "file".into(), OpenFlags::READ)
            .await
            .unwrap();

        file.close().await.unwrap_err();
        assert!(conn.is_retired());
        drop(conn);
        let _next = core.connect().await.unwrap();
        assert_eq!(server.connections(), 2);
    }

    #[tokio::test]
    async fn cancelled_close_retires_the_connection() {
        let server = TestServer::start(Faults {
            stall_close: true,
            ..Default::default()
        })
        .await;
        let conn = Arc::new(server.core(None).connect().await.unwrap());
        let file = OpenHandle::open(conn.clone(), "file".into(), OpenFlags::READ)
            .await
            .unwrap();

        let result = tokio::time::timeout(Duration::from_millis(100), file.close()).await;
        assert!(result.is_err(), "the close must still be waiting");
        assert!(conn.is_retired());
    }

    #[tokio::test]
    async fn dropped_handle_retires_the_connection_when_close_does_not_finish() {
        let server = TestServer::start(Faults {
            stall_close: true,
            ..Default::default()
        })
        .await;
        let conn = Arc::new(server.core(None).connect().await.unwrap());
        let file = OpenHandle::open(conn.clone(), "file".into(), OpenFlags::READ)
            .await
            .unwrap();

        tokio::time::pause();
        drop(file);
        tokio::time::sleep(ABANDONED_REQUEST_TIMEOUT / 2).await;
        assert!(!conn.is_retired());
        tokio::time::sleep(ABANDONED_REQUEST_TIMEOUT).await;
        assert!(conn.is_retired());
    }

    #[test]
    fn home_relative_key_paths_are_expanded() {
        let home = std::env::home_dir().unwrap();
        assert_eq!(expand_home("~/.ssh/id"), home.join(".ssh/id"));
        assert_eq!(expand_home("~"), home);
        assert_eq!(expand_home("~//.ssh/id"), home.join(".ssh/id"));
        #[cfg(windows)]
        assert_eq!(expand_home("~\\\\.ssh\\id"), home.join(".ssh\\id"));
        assert_eq!(expand_home("/keys/id"), PathBuf::from("/keys/id"));
        assert_eq!(expand_home("~alice/id"), PathBuf::from("~alice/id"));
    }

    #[test]
    fn endpoint_errors_omit_credentials() {
        let err = SshEndpoint::parse("ssh://alice:secret-marker@host").unwrap_err();
        assert!(!err.to_string().contains("secret-marker"), "{err}");
        assert!(!format!("{err:?}").contains("secret-marker"), "{err:?}");
    }

    #[test]
    fn endpoint_rejects_ambiguous_or_unsupported_input() {
        for endpoint in [
            "",
            "::1",
            "fe80::1:22",
            "host:port",
            "[::1",
            "ssh://user:secret@host",
            "user:@host",
            "ssh://host?token=secret",
            "host#secret",
            "ssh://host/upload",
            "sftp://host",
        ] {
            let error = SshEndpoint::parse(endpoint).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::ConfigInvalid, "{endpoint}");
        }
    }

    #[test]
    fn known_hosts_name_brackets_non_default_ports() {
        assert_eq!(
            SshEndpoint::parse("example.com")
                .unwrap()
                .known_hosts_name(),
            "example.com"
        );
        assert_eq!(
            SshEndpoint::parse("example.com:2222")
                .unwrap()
                .known_hosts_name(),
            "[example.com]:2222"
        );
        assert_eq!(
            SshEndpoint::parse("[::1]:2222").unwrap().known_hosts_name(),
            "[::1]:2222"
        );
    }

    #[test]
    fn recorded_host_key_algorithms_come_first() {
        let supported = client::Config::default().preferred.key.to_vec();
        let ecdsa = Algorithm::Ecdsa {
            curve: russh::keys::ssh_key::EcdsaCurve::NistP256,
        };

        let preferred = prefer_recorded_algorithms(&supported, std::slice::from_ref(&ecdsa));
        assert_eq!(preferred[0], ecdsa);
        assert_eq!(preferred.len(), supported.len());

        let preferred = prefer_recorded_algorithms(&supported, &[Algorithm::Rsa { hash: None }]);
        assert!(
            preferred[..3]
                .iter()
                .all(|a| matches!(a, Algorithm::Rsa { .. })),
            "{preferred:?}"
        );

        assert_eq!(prefer_recorded_algorithms(&supported, &[]), supported);
    }

    #[test]
    fn remote_path_joins_root_without_trailing_separator() {
        assert_eq!(remote_path("/upload/", "a/b.txt"), "/upload/a/b.txt");
        assert_eq!(remote_path("/upload/", "a/b/"), "/upload/a/b");
        assert_eq!(remote_path("/upload/", "/"), "/upload");
        assert_eq!(remote_path("/", "a"), "/a");
        assert_eq!(remote_path("/", "/"), "/");
        assert_eq!(remote_path("", "a/b/"), "a/b");
        assert_eq!(remote_path("", "/"), ".");
    }

    #[test]
    fn ssh_error_classification_preserves_original_error() {
        for (source, kind, temporary) in [
            (russh::Error::Disconnect, ErrorKind::Unexpected, true),
            (russh::Error::HUP, ErrorKind::Unexpected, true),
            (
                russh::Error::IO(io::ErrorKind::ConnectionReset.into()),
                ErrorKind::Unexpected,
                true,
            ),
            (
                russh::Error::IO(io::ErrorKind::UnexpectedEof.into()),
                ErrorKind::Unexpected,
                true,
            ),
            (russh::Error::Version, ErrorKind::Unexpected, false),
        ] {
            let error = parse_ssh_error(source);
            assert_eq!(error.kind(), kind, "{error:?}");
            assert_eq!(error.is_temporary(), temporary, "{error:?}");
            assert!(error.source().unwrap().is::<russh::Error>());
        }
    }

    #[test]
    fn sftp_status_classification_preserves_original_error() {
        for (status_code, kind, temporary) in [
            (StatusCode::Failure, ErrorKind::Unexpected, true),
            (
                StatusCode::PermissionDenied,
                ErrorKind::PermissionDenied,
                false,
            ),
            (StatusCode::NoSuchFile, ErrorKind::NotFound, false),
            (StatusCode::OpUnsupported, ErrorKind::Unsupported, false),
            (StatusCode::BadMessage, ErrorKind::Unexpected, false),
        ] {
            let status = Status {
                id: 1,
                status_code,
                error_message: "server status".to_string(),
                language_tag: String::new(),
            };
            let error = parse_sftp_error(SftpClientError::Status(status));
            assert_eq!(error.kind(), kind, "{error:?}");
            assert_eq!(error.is_temporary(), temporary, "{error:?}");
            assert!(error.source().unwrap().is::<SftpClientError>());
        }

        for (source, temporary) in [
            (SftpClientError::IO("broken pipe".to_string()), true),
            (SftpClientError::Timeout, true),
            (SftpClientError::UnexpectedPacket, false),
        ] {
            let error = parse_sftp_error(source);
            assert_eq!(error.kind(), ErrorKind::Unexpected, "{error:?}");
            assert_eq!(error.is_temporary(), temporary, "{error:?}");
        }
    }

    #[test]
    fn metadata_maps_file_type_size_and_mtime() {
        let file = FileAttributes {
            size: Some(42),
            permissions: Some(0o100_644),
            mtime: Some(1_700_000_000),
            ..FileAttributes::empty()
        };
        let metadata = to_metadata(&file).unwrap();
        assert_eq!(metadata.mode(), EntryMode::FILE);
        assert_eq!(metadata.content_length(), 42);
        assert_eq!(
            metadata.last_modified().unwrap(),
            Timestamp::from_second(1_700_000_000).unwrap()
        );

        let dir = FileAttributes {
            permissions: Some(0o040_755),
            ..FileAttributes::empty()
        };
        assert_eq!(to_metadata(&dir).unwrap().mode(), EntryMode::DIR);

        let unknown = FileAttributes::empty();
        assert_eq!(to_metadata(&unknown).unwrap().mode(), EntryMode::Unknown);

        let file_without_size = FileAttributes {
            permissions: Some(0o100_644),
            ..FileAttributes::empty()
        };
        assert_eq!(
            to_metadata(&file_without_size).unwrap_err().kind(),
            ErrorKind::Unexpected
        );
    }
}
