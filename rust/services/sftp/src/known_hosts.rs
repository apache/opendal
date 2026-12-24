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

use std::fs;
use std::io;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Mutex;
use std::sync::PoisonError;

use hmac::{Hmac, KeyInit, Mac};
use log::debug;
use opendal_core::Error;
use opendal_core::ErrorKind;
use opendal_core::Result;
use russh::keys::ssh_key::Algorithm;
use russh::keys::ssh_key::PublicKey;
use russh::keys::ssh_key::known_hosts::{Entry, HostPatterns, Marker};
use sha1::Sha1;

/// How [`HostKeyVerifier`] treats the host key of a server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KnownHostsStrategy {
    /// Accept only a key that `known_hosts` records for the host.
    Strict,
    /// Accept a recorded key. Record and accept the key of a host that
    /// `known_hosts` does not list.
    Add,
    /// Accept any key. Do not read or write `known_hosts`.
    Accept,
}

impl FromStr for KnownHostsStrategy {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.to_lowercase().as_str() {
            "strict" => Ok(Self::Strict),
            "add" => Ok(Self::Add),
            "accept" => Ok(Self::Accept),
            v => Err(Error::new(
                ErrorKind::ConfigInvalid,
                format!("unknown known_hosts strategy: {v}"),
            )),
        }
    }
}

/// What `known_hosts` records for a host and a key, from the weakest to the
/// strongest finding across several files.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum HostKeyStatus {
    Unknown,
    /// The host has entries, but none of them is this key.
    Changed,
    Known,
    Revoked,
}

/// Keeps concurrent connections from recording the key of a new host twice.
static KNOWN_HOSTS_LOCK: Mutex<()> = Mutex::new(());

/// Verifies host keys against the `known_hosts` files that OpenSSH reads.
#[derive(Debug, Clone)]
pub struct HostKeyVerifier {
    strategy: KnownHostsStrategy,
    /// `~/.ssh/known_hosts`, where `add` records new keys.
    user_file: Option<PathBuf>,
    /// The other files that OpenSSH reads by default. They are never written.
    read_only_files: Vec<PathBuf>,
}

impl HostKeyVerifier {
    pub fn new(strategy: KnownHostsStrategy) -> Self {
        let ssh_dir = std::env::home_dir().map(|home| home.join(".ssh"));
        let mut read_only_files: Vec<PathBuf> =
            ssh_dir.iter().map(|dir| dir.join("known_hosts2")).collect();
        #[cfg(windows)]
        let system_dir = std::env::var_os("PROGRAMDATA").map(|dir| PathBuf::from(dir).join("ssh"));
        #[cfg(not(windows))]
        let system_dir = Some(PathBuf::from("/etc/ssh"));
        if let Some(dir) = system_dir {
            read_only_files.push(dir.join("ssh_known_hosts"));
            read_only_files.push(dir.join("ssh_known_hosts2"));
        }

        Self {
            strategy,
            user_file: ssh_dir.map(|dir| dir.join("known_hosts")),
            read_only_files,
        }
    }

    /// Returns the key algorithms recorded for `host`. The SSH client asks the
    /// server for these first, like OpenSSH, so that a server with several host
    /// keys presents the recorded one.
    pub fn recorded_algorithms(&self, host: &str) -> Vec<Algorithm> {
        if self.strategy == KnownHostsStrategy::Accept {
            return Vec::new();
        }
        let host = host.to_lowercase();
        // `verify` reports files that cannot be read.
        let contents = self.files().filter_map(|path| read_known_hosts(path).ok());
        contents
            .flat_map(|contents| {
                contents
                    .lines()
                    .filter_map(parse_entry)
                    .filter(|entry| entry.marker().is_none())
                    .filter(|entry| host_matches(entry.host_patterns(), &host))
                    .map(|entry| entry.public_key().algorithm())
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// Returns an error unless the strategy accepts `key` for `host`.
    ///
    /// `host` is the name in `known_hosts`: `host` for port 22, and
    /// `[host]:port` for other ports.
    pub fn verify(&self, host: &str, key: &PublicKey) -> Result<()> {
        if self.strategy == KnownHostsStrategy::Accept {
            return Ok(());
        }

        let host = host.to_lowercase();
        let _guard = KNOWN_HOSTS_LOCK
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut user_contents = String::new();
        let mut status = HostKeyStatus::Unknown;
        for path in self.files() {
            let contents = read_known_hosts(path)?;
            status = status.max(host_key_status(&contents, &host, key));
            if Some(path) == self.user_file.as_deref() {
                user_contents = contents;
            }
        }

        match status {
            HostKeyStatus::Known => Ok(()),
            HostKeyStatus::Unknown if self.strategy == KnownHostsStrategy::Add => {
                match self.user_file.as_deref() {
                    Some(path) => record_host_key(path, &user_contents, &host, key),
                    None => Err(rejected("no home directory to record the host key")),
                }
            }
            HostKeyStatus::Unknown => Err(rejected("the host is not in known_hosts")),
            HostKeyStatus::Changed => Err(rejected("the host key does not match known_hosts")),
            HostKeyStatus::Revoked => Err(rejected("the host key is revoked")),
        }
        .map_err(|err| err.with_context("host", host))
    }

    fn files(&self) -> impl Iterator<Item = &Path> {
        self.user_file
            .iter()
            .chain(&self.read_only_files)
            .map(PathBuf::as_path)
    }
}

fn rejected(reason: &str) -> Error {
    Error::new(
        ErrorKind::PermissionDenied,
        format!("host key verification failed: {reason}"),
    )
}

fn read_known_hosts(path: &Path) -> Result<String> {
    match fs::read(path) {
        Ok(bytes) => Ok(String::from_utf8_lossy(&bytes).into_owned()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(String::new()),
        Err(err) => Err(
            Error::new(ErrorKind::Unexpected, "failed to read known_hosts")
                .with_context("known_hosts", path.display())
                .set_source(err),
        ),
    }
}

fn host_key_status(contents: &str, host: &str, key: &PublicKey) -> HostKeyStatus {
    let mut known = false;
    let mut changed = false;
    for entry in contents.lines().filter_map(parse_entry) {
        if !host_matches(entry.host_patterns(), host) {
            continue;
        }
        let same_key = entry.public_key().key_data() == key.key_data();
        match entry.marker() {
            Some(Marker::Revoked) if same_key => return HostKeyStatus::Revoked,
            // Host certificates are not supported, so CA entries do not apply.
            Some(_) => {}
            None if same_key => known = true,
            None => changed = true,
        }
    }

    if known {
        HostKeyStatus::Known
    } else if changed {
        HostKeyStatus::Changed
    } else {
        HostKeyStatus::Unknown
    }
}

/// Parses one line. Like OpenSSH, skips comments and lines that do not parse.
fn parse_entry(line: &str) -> Option<Entry> {
    let line = line.trim();
    if line.is_empty() || line.starts_with('#') {
        return None;
    }
    // The parser expects single spaces, but OpenSSH also accepts tabs and runs.
    let line = line.split_whitespace().collect::<Vec<_>>().join(" ");
    match line.parse() {
        Ok(entry) => Some(entry),
        Err(err) => {
            debug!("skipping known_hosts line that does not parse: {err}");
            None
        }
    }
}

fn host_matches(patterns: &HostPatterns, host: &str) -> bool {
    match patterns {
        HostPatterns::HashedName { salt, hash } => {
            let Ok(mut mac) = Hmac::<Sha1>::new_from_slice(salt) else {
                return false;
            };
            mac.update(host.as_bytes());
            mac.verify_slice(hash).is_ok()
        }
        HostPatterns::Patterns(patterns) => {
            let mut matched = false;
            for pattern in patterns {
                let pattern = pattern.to_lowercase();
                match pattern.strip_prefix('!') {
                    // A negated match excludes the host even if another pattern matches.
                    Some(negated) if glob_match(negated.as_bytes(), host.as_bytes()) => {
                        return false;
                    }
                    Some(_) => {}
                    None => matched |= glob_match(pattern.as_bytes(), host.as_bytes()),
                }
            }
            matched
        }
    }
}

/// Matches an OpenSSH pattern, where `*` matches any run of characters and
/// `?` matches one character.
fn glob_match(pattern: &[u8], text: &[u8]) -> bool {
    let (mut p, mut t) = (0, 0);
    let mut backtrack = None;
    while t < text.len() {
        match pattern.get(p) {
            Some(b'*') => {
                backtrack = Some((p, t));
                p += 1;
            }
            Some(&c) if c == b'?' || c == text[t] => {
                p += 1;
                t += 1;
            }
            _ => match backtrack {
                Some((star, start)) => {
                    backtrack = Some((star, start + 1));
                    p = star + 1;
                    t = start + 1;
                }
                None => return false,
            },
        }
    }
    pattern[p..].iter().all(|&c| c == b'*')
}

/// Appends `host key` to `path`. The host name is not hashed.
fn record_host_key(path: &Path, contents: &str, host: &str, key: &PublicKey) -> Result<()> {
    let key = key.to_openssh().map_err(|err| {
        Error::new(ErrorKind::Unexpected, "failed to encode host key").set_source(err)
    })?;
    let separator = if contents.is_empty() || contents.ends_with('\n') {
        ""
    } else {
        "\n"
    };
    let line = format!("{separator}{host} {key}\n");

    let append = || -> io::Result<()> {
        if let Some(dir) = path.parent() {
            let mut builder = fs::DirBuilder::new();
            builder.recursive(true);
            #[cfg(unix)]
            std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
            builder.create(dir)?;
        }
        fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)?
            .write_all(line.as_bytes())
    };
    append().map_err(|err| {
        Error::new(
            ErrorKind::PermissionDenied,
            "host key verification failed: cannot record the host key",
        )
        .with_context("known_hosts", path.display())
        .set_source(err)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    // `ssh-keygen -t ed25519` and `ssh-keygen -t ecdsa` public keys.
    const ED25519_A: &str =
        "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIJdD7y3aLq454yWBdwLWbieU1ebz9/cu7/QEXn9OIeZJ";
    const ED25519_B: &str =
        "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAILIG2T/B0l0gaqj3puu510tu9N1OkQ4znY3LYuEm5zCF";
    const ECDSA: &str = "ecdsa-sha2-nistp256 AAAAE2VjZHNhLXNoYTItbmlzdHAyNTYAAAAIbmlzdHAyNTYAAABBBPnmhb8RcgVlpVWjD7H1N+/quA1t/i6b5884pzqmbBxv7eCiAnVNqXqQrr7oBDc+8NcUrk2pNdhcAfc2U26bSOI=";
    // `ssh-keygen -H` output for host `[example.com]:2222`.
    const HASHED_EXAMPLE_2222: &str =
        "|1|IktxOzcK8CTuiq/VimxuRo9spT0=|vTGnfpS5S+pLYcIYY67IQjLtApo=";

    fn key(line: &str) -> PublicKey {
        line.parse().unwrap()
    }

    fn verifier(strategy: KnownHostsStrategy, path: &Path) -> HostKeyVerifier {
        HostKeyVerifier {
            strategy,
            user_file: Some(path.to_path_buf()),
            read_only_files: Vec::new(),
        }
    }

    fn known_hosts(contents: &str) -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(".ssh").join("known_hosts");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, contents).unwrap();
        (dir, path)
    }

    #[test]
    fn strategy_parses_case_insensitively() {
        assert_eq!(
            "Strict".parse::<KnownHostsStrategy>().unwrap(),
            KnownHostsStrategy::Strict
        );
        assert_eq!(
            "ADD".parse::<KnownHostsStrategy>().unwrap(),
            KnownHostsStrategy::Add
        );
        assert_eq!(
            "accept".parse::<KnownHostsStrategy>().unwrap(),
            KnownHostsStrategy::Accept
        );
        let err = "ask".parse::<KnownHostsStrategy>().unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    }

    #[test]
    fn first_connection_is_rejected_by_strict_and_recorded_by_add() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(".ssh").join("known_hosts");

        let err = verifier(KnownHostsStrategy::Strict, &path)
            .verify("[127.0.0.1]:2222", &key(ED25519_A))
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        assert!(!path.exists(), "strict must not create known_hosts");

        verifier(KnownHostsStrategy::Add, &path)
            .verify("[127.0.0.1]:2222", &key(ED25519_A))
            .unwrap();
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            format!("[127.0.0.1]:2222 {ED25519_A}\n")
        );

        verifier(KnownHostsStrategy::Strict, &path)
            .verify("[127.0.0.1]:2222", &key(ED25519_A))
            .unwrap();
    }

    #[test]
    fn add_appends_after_a_line_without_newline() {
        let (_dir, path) = known_hosts(&format!("other.example {ED25519_B}"));

        verifier(KnownHostsStrategy::Add, &path)
            .verify("example.com", &key(ED25519_A))
            .unwrap();
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            format!("other.example {ED25519_B}\nexample.com {ED25519_A}\n")
        );
    }

    #[test]
    fn changed_key_or_algorithm_is_rejected() {
        let (_dir, path) = known_hosts(&format!("example.com {ED25519_A}\n"));
        let before = fs::read_to_string(&path).unwrap();

        for strategy in [KnownHostsStrategy::Strict, KnownHostsStrategy::Add] {
            for presented in [ED25519_B, ECDSA] {
                let err = verifier(strategy, &path)
                    .verify("example.com", &key(presented))
                    .unwrap_err();
                assert_eq!(err.kind(), ErrorKind::PermissionDenied, "{strategy:?}");
                assert!(err.to_string().contains("does not match"), "{err}");
            }
        }
        assert_eq!(fs::read_to_string(&path).unwrap(), before);
    }

    #[test]
    fn any_recorded_key_of_the_host_is_accepted() {
        let (_dir, path) = known_hosts(&format!("example.com {ED25519_B}\nexample.com {ECDSA}\n"));

        verifier(KnownHostsStrategy::Strict, &path)
            .verify("example.com", &key(ECDSA))
            .unwrap();
    }

    #[test]
    fn revoked_key_is_rejected_even_when_recorded() {
        let (_dir, path) = known_hosts(&format!(
            "example.com {ED25519_A}\n@revoked * {ED25519_A}\n"
        ));

        for strategy in [KnownHostsStrategy::Strict, KnownHostsStrategy::Add] {
            let err = verifier(strategy, &path)
                .verify("example.com", &key(ED25519_A))
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::PermissionDenied);
            assert!(err.to_string().contains("revoked"), "{err}");
        }
    }

    #[test]
    fn unreadable_known_hosts_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        // A directory cannot be read as a file on any platform.
        let path = dir.path().join("known_hosts");
        fs::create_dir(&path).unwrap();

        for strategy in [KnownHostsStrategy::Strict, KnownHostsStrategy::Add] {
            let err = verifier(strategy, &path)
                .verify("example.com", &key(ED25519_A))
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unexpected, "{strategy:?}");
            assert!(err.to_string().contains("failed to read known_hosts"));
        }
    }

    #[cfg(unix)]
    #[test]
    fn add_rejects_a_new_host_when_the_key_cannot_be_recorded() {
        let dir = tempfile::tempdir().unwrap();
        // A link to a file in a missing directory reads as an empty known_hosts,
        // but the append fails, also for root.
        let path = dir.path().join("known_hosts");
        std::os::unix::fs::symlink(dir.path().join("missing").join("known_hosts"), &path).unwrap();

        let err = verifier(KnownHostsStrategy::Add, &path)
            .verify("example.com", &key(ED25519_A))
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        assert!(err.to_string().contains("cannot record"), "{err}");
    }

    #[test]
    fn accept_never_reads_or_records_known_hosts() {
        let (_dir, path) = known_hosts(&format!("example.com {ED25519_A}\n"));

        verifier(KnownHostsStrategy::Accept, &path)
            .verify("example.com", &key(ED25519_B))
            .unwrap();
        verifier(KnownHostsStrategy::Accept, &path)
            .verify("new.example", &key(ED25519_B))
            .unwrap();
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            format!("example.com {ED25519_A}\n")
        );
    }

    #[test]
    fn read_only_files_pin_hosts_and_are_never_written() {
        let (_user_dir, user_file) = known_hosts("");
        let (_system_dir, system_file) = known_hosts(&format!("Example.com {ED25519_A}\n"));
        let verifier = |strategy| HostKeyVerifier {
            strategy,
            user_file: Some(user_file.clone()),
            read_only_files: vec![system_file.clone()],
        };

        verifier(KnownHostsStrategy::Strict)
            .verify("EXAMPLE.com", &key(ED25519_A))
            .unwrap();
        let err = verifier(KnownHostsStrategy::Add)
            .verify("example.com", &key(ED25519_B))
            .unwrap_err();
        assert!(err.to_string().contains("does not match"), "{err}");

        verifier(KnownHostsStrategy::Add)
            .verify("new.example", &key(ED25519_B))
            .unwrap();
        assert_eq!(
            fs::read_to_string(&system_file).unwrap(),
            format!("Example.com {ED25519_A}\n")
        );
        assert_eq!(
            fs::read_to_string(&user_file).unwrap(),
            format!("new.example {ED25519_B}\n")
        );
    }

    #[test]
    fn missing_home_rejects_strict_and_add() {
        for strategy in [KnownHostsStrategy::Strict, KnownHostsStrategy::Add] {
            let verifier = HostKeyVerifier {
                strategy,
                user_file: None,
                read_only_files: Vec::new(),
            };
            let err = verifier.verify("example.com", &key(ED25519_A)).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        }
    }

    #[test]
    fn recorded_algorithms_lists_plain_entries_of_the_host() {
        let (_dir, path) = known_hosts(&format!(
            "example.com {ECDSA}\n\
             @revoked example.com {ED25519_A}\n\
             other.example {ED25519_B}\n"
        ));

        assert_eq!(
            verifier(KnownHostsStrategy::Strict, &path).recorded_algorithms("Example.COM"),
            vec![key(ECDSA).algorithm()]
        );
        assert!(
            verifier(KnownHostsStrategy::Accept, &path)
                .recorded_algorithms("example.com")
                .is_empty()
        );
    }

    #[test]
    fn host_patterns_follow_openssh_matching() {
        let contents = format!(
            "# comment\n\
             \n\
             not a valid line\n\
             {HASHED_EXAMPLE_2222} {ED25519_A}\n\
             *.example.org,!bad.example.org\t{ED25519_A}\n\
             host-?.example.net  {ED25519_A} comment\n\
             Mixed.Example {ED25519_A}\n\
             [example.com]:2222 {ED25519_B}\n"
        );

        for (host, status) in [
            ("[example.com]:2222", HostKeyStatus::Known),
            ("example.com", HostKeyStatus::Unknown),
            ("[example.com]:2200", HostKeyStatus::Unknown),
            ("a.example.org", HostKeyStatus::Known),
            ("bad.example.org", HostKeyStatus::Unknown),
            ("example.org", HostKeyStatus::Unknown),
            ("host-1.example.net", HostKeyStatus::Known),
            ("host-10.example.net", HostKeyStatus::Unknown),
            ("mixed.example", HostKeyStatus::Known),
        ] {
            assert_eq!(
                host_key_status(&contents, host, &key(ED25519_A)),
                status,
                "{host}"
            );
        }
    }

    #[test]
    fn glob_matches_openssh_wildcards() {
        for (pattern, text, matched) in [
            ("*", "", true),
            ("*", "host", true),
            ("h?st", "host", true),
            ("h?st", "hst", false),
            ("*.example.com", "a.b.example.com", true),
            ("*.example.com", "example.com", false),
            ("a*b*c", "aXbYbZc", true),
            ("a*b*c", "aXbYc d", false),
            ("[*]:2222", "[host]:2222", true),
        ] {
            assert_eq!(
                glob_match(pattern.as_bytes(), text.as_bytes()),
                matched,
                "{pattern} ~ {text}"
            );
        }
    }
}
