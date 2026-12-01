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

use asyncband::semaphore::Semaphore;
use log::debug;
use russh_sftp::client::error::Error as SftpClientError;
use russh_sftp::protocol::{OpenFlags, Packet, SftpHandle, StatusCode};
use serde::Serialize;

use super::SFTP_SCHEME;
use super::config::SftpConfig;
use super::core::Authentication;
use super::core::MAX_CONCURRENT_HANDSHAKES;
use super::core::Manager;
use super::core::OpenHandle;
use super::core::SftpCore;
use super::core::SshEndpoint;
use super::core::create_dir_all;
use super::core::expand_home;
use super::core::parse_sftp_error;
use super::core::to_metadata;
use super::deleter::SftpDeleter;
use super::known_hosts::HostKeyVerifier;
use super::known_hosts::KnownHostsStrategy;
use super::reader::*;
use opendal_core::raw::*;
use opendal_core::*;

/// SFTP services support.
///
/// Warning: Maximum number of file holdings is depending on the remote system configuration.
///
/// For example, the default value is 255 in macOS, and 1024 in linux. If you want to open
/// lots of files, you should pay attention to close the file after using it.
#[doc = include_str!("docs.md")]
#[derive(Debug, Default)]
pub struct SftpBuilder {
    pub(super) config: SftpConfig,
    pub(super) acquire_timeout: Option<Duration>,
    pub(super) connect_timeout: Option<Duration>,
}

impl SftpBuilder {
    /// Sets the time limit for waiting for a connection pool slot.
    ///
    /// Once a slot is available, [`Self::connect_timeout`] applies to connection setup
    /// and pooled connection health checks. Defaults to 10 seconds. A zero duration
    /// disables the pool wait limit.
    pub fn acquire_timeout(mut self, timeout: Duration) -> Self {
        self.acquire_timeout = Some(timeout);
        self
    }

    /// Sets the time limit for each connection setup stage and each pooled connection health check.
    ///
    /// The limit applies separately to waiting for an SSH handshake slot, SSH connection and
    /// authentication, SFTP subsystem initialization, and root directory initialization.
    /// Defaults to 10 seconds. A zero duration disables these limits.
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = Some(timeout);
        self
    }

    /// set endpoint for sftp backend.
    ///
    /// The format is either `[user@]hostname[:port]` or
    /// `ssh://[user@]hostname[:port]`, and the port defaults to 22. A username
    /// in the endpoint overrides the one set in the builder, but does not
    /// change the builder.
    pub fn endpoint(mut self, endpoint: &str) -> Self {
        self.config.endpoint = if endpoint.is_empty() {
            None
        } else {
            Some(endpoint.to_string())
        };

        self
    }

    /// set root path for sftp backend.
    /// It uses the default directory set by the remote `sftp-server` as default.
    pub fn root(mut self, root: &str) -> Self {
        self.config.root = if root.is_empty() {
            None
        } else {
            Some(root.to_string())
        };

        self
    }

    /// set user for sftp backend.
    /// Defaults to the `USER` or `USERNAME` environment variable.
    pub fn user(mut self, user: &str) -> Self {
        self.config.user = if user.is_empty() {
            None
        } else {
            Some(user.to_string())
        };

        self
    }

    /// set key path for sftp backend.
    ///
    /// A leading `~/` refers to the home directory.
    pub fn key(mut self, key: &str) -> Self {
        self.config.key = if key.is_empty() {
            None
        } else {
            Some(key.to_string())
        };

        self
    }

    /// Sets the password for SSH password authentication.
    ///
    /// The service uses the supplied string verbatim, including an empty string.
    /// Setting both a password and a private key returns [`ErrorKind::ConfigInvalid`]
    /// when building the service.
    pub fn password(mut self, password: &str) -> Self {
        self.config.password = Some(password.to_owned());
        self
    }

    /// set known_hosts strategy for sftp backend.
    /// available values:
    /// - Strict (default)
    /// - Accept
    /// - Add
    pub fn known_hosts_strategy(mut self, strategy: &str) -> Self {
        self.config.known_hosts_strategy = if strategy.is_empty() {
            None
        } else {
            Some(strategy.to_string())
        };

        self
    }

    /// Deprecated: the SSH client no longer uses a control socket.
    #[deprecated(
        since = "0.60.0",
        note = "The SSH client no longer uses a control socket, so this option has no effect."
    )]
    pub fn control_directory(self, _dir: &str) -> Self {
        self
    }

    /// Deprecated: SFTP copy capability is enabled by default.
    #[deprecated(
        since = "0.57.0",
        note = "SFTP copy capability is enabled by default and this option is no longer needed."
    )]
    pub fn enable_copy(self, _enable_copy: bool) -> Self {
        self
    }
}

impl Builder for SftpBuilder {
    type Config = SftpConfig;

    fn build(mut self) -> Result<impl Service> {
        debug!("sftp backend build started: {:?}", self);
        let endpoint = match self.config.endpoint.as_deref() {
            Some(v) => SshEndpoint::parse(v)?,
            None => return Err(Error::new(ErrorKind::ConfigInvalid, "endpoint is empty")),
        };
        let authentication = match (self.config.key.as_deref(), self.config.password.take()) {
            (Some(_), Some(_)) => {
                return Err(Error::new(
                    ErrorKind::ConfigInvalid,
                    "key and password are mutually exclusive",
                ));
            }
            (None, Some(password)) => Authentication::Password(password),
            (key, None) => Authentication::PublicKey(key.map(expand_home)),
        };

        // A user in the endpoint takes precedence over the configured user.
        let user = endpoint
            .user
            .clone()
            .or_else(|| self.config.user.clone())
            .or_else(|| {
                ["USER", "USERNAME"]
                    .into_iter()
                    .find_map(|name| std::env::var(name).ok().filter(|v| !v.is_empty()))
            })
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::ConfigInvalid,
                    "user is not set, and USER or USERNAME is not in the environment",
                )
            })?;

        let root = self
            .config
            .root
            .clone()
            .map(|r| normalize_root(r.as_str()))
            .unwrap_or_default();

        let known_hosts_strategy = match &self.config.known_hosts_strategy {
            Some(v) => v.parse()?,
            None => KnownHostsStrategy::Strict,
        };

        const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);
        let resolve_timeout = |override_value, configured: Option<SignedDuration>, key| {
            let timeout = match override_value {
                Some(timeout) => timeout,
                None => configured
                    .map(signed_duration_to_duration)
                    .transpose()
                    .map_err(|err| err.with_context("config", key))?
                    .unwrap_or(DEFAULT_TIMEOUT),
            };
            Ok::<_, Error>((!timeout.is_zero()).then_some(timeout))
        };
        let acquire_timeout = resolve_timeout(
            self.acquire_timeout,
            self.config.acquire_timeout,
            "acquire_timeout",
        )?;
        let connect_timeout = resolve_timeout(
            self.connect_timeout,
            self.config.connect_timeout,
            "connect_timeout",
        )?;

        let info = ServiceInfo::new(SFTP_SCHEME, root.as_str(), "");
        let capability = Capability {
            stat: true,

            read: true,

            write: true,
            write_can_multi: true,
            write_with_if_not_exists: true,

            create_dir: true,
            delete: true,

            list: true,

            copy: true,
            rename: true,

            shared: true,

            ..Default::default()
        };

        let core = Arc::new(SftpCore::new(
            info,
            capability,
            Manager {
                endpoint,
                root,
                user,
                authentication,
                host_keys: HostKeyVerifier::new(known_hosts_strategy),
                connect_timeout,
                handshakes: Semaphore::new(MAX_CONCURRENT_HANDSHAKES),
            },
            acquire_timeout,
        ));

        debug!("sftp backend finished: {:?}", self);
        Ok(SftpBackend { core })
    }
}

#[derive(Clone, Debug)]
pub struct SftpBackend {
    pub core: Arc<SftpCore>,
}

impl Service for SftpBackend {
    type Reader = oio::StreamReader<SftpReader>;
    type Writer = SftpLazyWriter;
    type Lister = SftpLazyLister;
    type Deleter = oio::OneShotDeleter<SftpDeleter>;
    type Copier = oio::OneShotCopier;
    type Composer = ();

    fn info(&self) -> ServiceInfo {
        self.core.info.clone()
    }

    fn capability(&self) -> Capability {
        self.core.capability
    }

    async fn create_dir(
        &self,
        _ctx: &OperationContext,
        path: &str,
        _: OpCreateDir,
    ) -> Result<RpCreateDir> {
        let client = self.core.connect().await?;
        create_dir_all(&client.sftp, &self.core.root, path).await?;

        Ok(RpCreateDir::default())
    }

    async fn stat(&self, _ctx: &OperationContext, path: &str, _: OpStat) -> Result<RpStat> {
        let client = self.core.connect().await?;
        let attrs = client
            .sftp
            .stat(self.core.remote_path(path))
            .await
            .map_err(parse_sftp_error)?;

        Ok(RpStat::new(to_metadata(&attrs.attrs)?))
    }

    fn read(&self, _ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        Ok(oio::StreamReader::new(SftpReader::new(
            self.clone(),
            path,
            args,
        )))
    }

    fn write(&self, _ctx: &OperationContext, path: &str, op: OpWrite) -> Result<Self::Writer> {
        Ok(SftpLazyWriter::new(self.clone(), path, op))
    }

    fn delete(&self, _ctx: &OperationContext) -> Result<Self::Deleter> {
        Ok(oio::OneShotDeleter::new(SftpDeleter::new(
            self.core.clone(),
        )))
    }

    fn list(&self, _ctx: &OperationContext, path: &str, _: OpList) -> Result<Self::Lister> {
        Ok(SftpLazyLister::new(self.clone(), path))
    }

    fn copy(
        &self,
        _ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        let core = self.core.clone();
        let from = from.to_string();
        let to = to.to_string();
        let source_content_length_hint = args.source_content_length_hint();

        Ok(oio::OneShotCopier::new_with(move || {
            copy_file(
                core.clone(),
                from.clone(),
                to.clone(),
                source_content_length_hint,
            )
        }))
    }

    async fn rename(
        &self,
        _ctx: &OperationContext,
        from: &str,
        to: &str,
        _: OpRename,
    ) -> Result<RpRename> {
        let client = self.core.connect().await?;
        let from = self.core.remote_path(from);

        if let Some((dir, _)) = to.rsplit_once('/') {
            // Verify source exists before creating destination parent directories.
            client
                .sftp
                .stat(from.as_str())
                .await
                .map_err(parse_sftp_error)?;
            create_dir_all(&client.sftp, &self.core.root, dir).await?;
        }

        let to = self.core.remote_path(to);
        // SFTP v3 rename fails when the destination exists, but the OpenSSH
        // extension replaces it atomically.
        if client.posix_rename {
            client.sftp.posix_rename(from, to).await
        } else {
            client.sftp.rename(from, to).await
        }
        .map_err(parse_sftp_error)?;

        Ok(RpRename::default())
    }

    async fn presign(
        &self,
        _ctx: &OperationContext,
        _path: &str,
        _args: OpPresign,
    ) -> Result<RpPresign> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }
}

/// Request data of the `copy-data` extension in
/// draft-ietf-secsh-filexfer-extensions-00.
#[derive(Serialize)]
struct CopyData<'a> {
    read_from: &'a SftpHandle,
    read_from_offset: u64,
    /// Zero copies until the end of the source.
    read_data_length: u64,
    write_to: &'a SftpHandle,
    write_to_offset: u64,
}

async fn copy_file(
    core: Arc<SftpCore>,
    from: String,
    to: String,
    source_content_length_hint: Option<u64>,
) -> Result<Metadata> {
    let client = Arc::new(core.connect().await?);
    if !client.copy_data {
        return Err(Error::new(
            ErrorKind::Unsupported,
            "sftp server does not support copy-data extension",
        ));
    }

    let canonicalize = |path: String| {
        let client = client.clone();
        async move {
            let mut name = client.sftp.realpath(path).await.map_err(parse_sftp_error)?;
            name.files
                .pop()
                .map(|file| file.filename)
                .ok_or_else(|| Error::new(ErrorKind::Unexpected, "sftp realpath returned no path"))
        }
    };

    let src_path = canonicalize(core.remote_path(&from)).await?;
    let src = OpenHandle::open(client.clone(), src_path.clone(), OpenFlags::READ)
        .await
        .map_err(parse_sftp_error)?;

    let source_size = match source_content_length_hint {
        Some(size) => size,
        None => client
            .sftp
            .fstat(src.handle().clone())
            .await
            .map_err(parse_sftp_error)?
            .attrs
            .size
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::Unexpected,
                    "sftp source metadata does not contain file length",
                )
            })?,
    };

    if let Some((dir, _)) = to.rsplit_once('/') {
        create_dir_all(&client.sftp, &core.root, dir).await?;
    }

    let dst_path = canonicalize(core.remote_path(&to)).await?;
    if src_path == dst_path {
        return Err(Error::new(
            ErrorKind::IsSameFile,
            "copy source and destination resolve to the same file",
        ));
    }

    let dst = OpenHandle::open(
        client.clone(),
        dst_path,
        OpenFlags::WRITE | OpenFlags::CREATE | OpenFlags::TRUNCATE,
    )
    .await
    .map_err(parse_sftp_error)?;

    let request = russh_sftp::ser::to_bytes(&CopyData {
        read_from: src.handle(),
        read_from_offset: 0,
        read_data_length: 0,
        write_to: dst.handle(),
        write_to_offset: 0,
    })
    .map_err(|err| {
        Error::new(ErrorKind::Unexpected, "failed to encode copy-data request").set_source(err)
    })?;
    let copy_res = match client.sftp.extended("copy-data", request.to_vec()).await {
        Ok(Packet::Status(status)) if status.status_code == StatusCode::Ok => Ok(()),
        Ok(Packet::Status(status)) => Err(parse_sftp_error(SftpClientError::Status(status))),
        Ok(_) => Err(parse_sftp_error(SftpClientError::UnexpectedPacket)),
        Err(err) => Err(parse_sftp_error(err)),
    };
    let dst_close_res = dst.close().await;
    let src_close_res = src.close().await;

    copy_res?;
    dst_close_res?;
    src_close_res?;

    Ok(MetadataBuilder::file(source_size).build())
}
