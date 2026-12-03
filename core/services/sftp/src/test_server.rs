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

//! An in-process SSH server with an in-memory SFTP subsystem. Unit tests use
//! it to inject replies that a real server does not produce on demand.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;

use asyncband::semaphore::Semaphore;
use opendal_core::raw::*;
use opendal_core::*;
use russh::Channel;
use russh::ChannelId;
use russh::keys::PrivateKey;
use russh::server::{Auth, ChannelOpenHandle, Msg, Session, VerifiedPublicKey};
use russh_sftp::protocol::{
    Attrs, File, FileAttributes, FileMode, Handle, Name, OpenFlags, SftpHandle, SftpString, Status,
    StatusCode, Version,
};
use tokio::net::TcpListener;
use tokio::sync::Notify;

use crate::core::{Authentication, MAX_CONCURRENT_HANDSHAKES, Manager, SftpCore, SshEndpoint};
use crate::known_hosts::{HostKeyVerifier, KnownHostsStrategy};

// Test-only keys from `ssh-keygen -t ed25519 -N ''`.
const HOST_KEY: &str = include_str!("testdata/host_key");
const CLIENT_KEY: &str = include_str!("testdata/client_key");
pub const TEST_PASSWORD: &str = "sftp-fixture-password";

#[derive(Default)]
pub struct ControlledReaddir {
    pub started: Notify,
    pub release: Notify,
    pub reply_ready: Notify,
}

/// Replies that the SFTP subsystem gives instead of the normal ones.
#[derive(Default)]
pub struct Faults {
    /// The protocol version in the reply to `init`.
    pub version: Option<u32>,
    /// The number of the write request that fails once, counted from 1.
    pub fail_write: Option<usize>,
    pub fail_close: bool,
    pub stall_open: bool,
    /// The delay before the reply to `readdir`, which carries one entry.
    pub readdir_delay: Option<Duration>,
    pub controlled_readdir: Option<Arc<ControlledReaddir>>,
    pub stall_readdir: bool,
    pub stall_close: bool,
}

#[derive(Default)]
pub struct ServerState {
    /// The content of the one file that the subsystem stores.
    pub file: Vec<u8>,
    writes: usize,
    readdirs: usize,
    connections: usize,
    faults: Faults,
}

pub struct TestServer {
    port: u16,
    pub state: Arc<Mutex<ServerState>>,
    key_path: PathBuf,
    _key_dir: tempfile::TempDir,
}

impl TestServer {
    pub async fn start(faults: Faults) -> Self {
        let state = Arc::new(Mutex::new(ServerState {
            faults,
            ..Default::default()
        }));
        let config = Arc::new(russh::server::Config {
            keys: vec![PrivateKey::from_openssh(HOST_KEY).unwrap()],
            auth_rejection_time: Duration::ZERO,
            auth_rejection_time_initial: Some(Duration::ZERO),
            ..Default::default()
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server_state = state.clone();
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                server_state.lock().unwrap().connections += 1;
                let handler = SshSession {
                    channels: HashMap::new(),
                    state: server_state.clone(),
                };
                let config = config.clone();
                tokio::spawn(async move {
                    if let Ok(session) = russh::server::run_stream(config, socket, handler).await {
                        let _ = session.await;
                    }
                });
            }
        });

        let key_dir = tempfile::tempdir().unwrap();
        let key_path = key_dir.path().join("client_key");
        std::fs::write(&key_path, CLIENT_KEY).unwrap();
        Self {
            port,
            state,
            key_path,
            _key_dir: key_dir,
        }
    }

    /// Returns how many SSH connections the server has accepted.
    pub fn connections(&self) -> usize {
        self.state.lock().unwrap().connections
    }

    pub fn endpoint(&self) -> String {
        format!("127.0.0.1:{}", self.port)
    }

    pub fn core(&self, connect_timeout: Option<Duration>) -> SftpCore {
        SftpCore::new(
            ServiceInfo::new("sftp", "", ""),
            Capability::default(),
            Manager {
                endpoint: SshEndpoint::parse(&self.endpoint()).unwrap(),
                root: String::new(),
                user: "test".to_string(),
                authentication: Authentication::PublicKey(Some(self.key_path.clone())),
                host_keys: HostKeyVerifier::new(KnownHostsStrategy::Accept),
                connect_timeout,
                handshakes: Semaphore::new(MAX_CONCURRENT_HANDSHAKES),
            },
            None,
        )
    }
}

struct SshSession {
    channels: HashMap<ChannelId, Channel<Msg>>,
    state: Arc<Mutex<ServerState>>,
}

impl russh::server::Handler for SshSession {
    type Error = russh::Error;

    async fn auth_password(
        &mut self,
        _: &str,
        password: &str,
    ) -> std::result::Result<Auth, Self::Error> {
        Ok(if password == TEST_PASSWORD {
            Auth::Accept
        } else {
            Auth::reject()
        })
    }

    async fn auth_publickey(
        &mut self,
        _: &str,
        _: VerifiedPublicKey<'_>,
    ) -> std::result::Result<Auth, Self::Error> {
        Ok(Auth::Accept)
    }

    async fn channel_open_session(
        &mut self,
        channel: Channel<Msg>,
        reply: ChannelOpenHandle,
        _: &mut Session,
    ) -> std::result::Result<(), Self::Error> {
        self.channels.insert(channel.id(), channel);
        reply.accept().await;
        Ok(())
    }

    async fn subsystem_request(
        &mut self,
        channel: ChannelId,
        name: &str,
        session: &mut Session,
    ) -> std::result::Result<(), Self::Error> {
        match self.channels.remove(&channel) {
            Some(stream) if name == "sftp" => {
                session.channel_success(channel)?;
                let sftp = MemorySftp {
                    state: self.state.clone(),
                };
                russh_sftp::server::run(stream.into_stream(), sftp).await;
            }
            _ => session.channel_failure(channel)?,
        }
        Ok(())
    }
}

struct MemorySftp {
    state: Arc<Mutex<ServerState>>,
}

fn ok(id: u32) -> Status {
    Status {
        id,
        status_code: StatusCode::Ok,
        error_message: String::new(),
        language_tag: String::new(),
    }
}

impl russh_sftp::server::Handler for MemorySftp {
    type Error = StatusCode;

    fn unimplemented(&self) -> Self::Error {
        StatusCode::OpUnsupported
    }

    async fn init(
        &mut self,
        _: u32,
        _: HashMap<String, String>,
    ) -> std::result::Result<Version, Self::Error> {
        let version = self.state.lock().unwrap().faults.version.unwrap_or(3);
        Ok(Version {
            version,
            extensions: HashMap::new(),
        })
    }

    async fn stat(&mut self, id: u32, _: SftpString) -> std::result::Result<Attrs, Self::Error> {
        let mut attrs = FileAttributes::empty();
        attrs.set_type(FileMode::DIR);
        Ok(Attrs { id, attrs })
    }

    async fn open(
        &mut self,
        id: u32,
        _: SftpString,
        _: OpenFlags,
        _: FileAttributes,
    ) -> std::result::Result<Handle, Self::Error> {
        if self.state.lock().unwrap().faults.stall_open {
            std::future::pending::<()>().await;
        }
        Ok(Handle {
            id,
            handle: SftpHandle::from("file"),
        })
    }

    async fn opendir(
        &mut self,
        id: u32,
        _: SftpString,
    ) -> std::result::Result<Handle, Self::Error> {
        Ok(Handle {
            id,
            handle: SftpHandle::from("dir"),
        })
    }

    async fn readdir(&mut self, id: u32, _: SftpHandle) -> std::result::Result<Name, Self::Error> {
        let (stall, delay, controlled, first) = {
            let mut state = self.state.lock().unwrap();
            state.readdirs += 1;
            (
                state.faults.stall_readdir,
                state.faults.readdir_delay,
                state.faults.controlled_readdir.clone(),
                state.readdirs == 1,
            )
        };
        if stall {
            std::future::pending::<()>().await;
        }
        if !first {
            return Err(StatusCode::Eof);
        }
        if let Some(controlled) = &controlled {
            controlled.started.notify_one();
            controlled.release.notified().await;
        } else if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        } else {
            return Err(StatusCode::Eof);
        }
        let mut attrs = FileAttributes::empty();
        attrs.set_type(FileMode::REG);
        attrs.size = Some(1);
        let reply = Name {
            id,
            files: vec![File::new("a", attrs)],
        };
        if let Some(controlled) = controlled {
            controlled.reply_ready.notify_one();
        }
        Ok(reply)
    }

    async fn write(
        &mut self,
        id: u32,
        _: SftpHandle,
        offset: u64,
        data: Vec<u8>,
    ) -> std::result::Result<Status, Self::Error> {
        let mut state = self.state.lock().unwrap();
        state.writes += 1;
        if state.faults.fail_write == Some(state.writes) {
            return Err(StatusCode::Failure);
        }
        let end = offset as usize + data.len();
        if state.file.len() < end {
            state.file.resize(end, 0);
        }
        state.file[offset as usize..end].copy_from_slice(&data);
        Ok(ok(id))
    }

    async fn close(&mut self, id: u32, _: SftpHandle) -> std::result::Result<Status, Self::Error> {
        let (stall, fail) = {
            let state = self.state.lock().unwrap();
            (state.faults.stall_close, state.faults.fail_close)
        };
        if stall {
            std::future::pending::<()>().await;
        }
        if fail {
            return Err(StatusCode::Failure);
        }
        Ok(ok(id))
    }
}
