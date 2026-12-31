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

use log::debug;

use super::GIT_SCHEME;
use super::config::GitConfig;
use super::core::GitCore;
use super::core::join_error;
use super::lister::GitLister;
use super::reader::GitReader;
use opendal_core::raw::*;
use opendal_core::*;

/// Git service support with optional transparent Git LFS resolution.
#[doc = include_str!("docs.md")]
#[derive(Debug, Default)]
pub struct GitBuilder {
    pub(super) config: GitConfig,
}

impl GitBuilder {
    /// Set the repository URL or local path.
    ///
    /// This is required.
    pub fn repository(mut self, repository: &str) -> Self {
        if !repository.is_empty() {
            self.config.repository = repository.to_string();
        }
        self
    }

    /// Set the Git reference to resolve.
    ///
    /// The value may be a branch, tag, commit hash, or `HEAD`. It is resolved
    /// once when the operator first accesses the repository and remains fixed for
    /// the lifetime of that operator. The default is `HEAD`.
    pub fn reference(mut self, reference: &str) -> Self {
        if !reference.is_empty() {
            self.config.reference = Some(reference.to_string());
        }
        self
    }

    /// Set the root path within the repository.
    ///
    /// All operations are relative to this path. The default is `/`.
    pub fn root(mut self, root: &str) -> Self {
        self.config.root = if root.is_empty() {
            None
        } else {
            Some(root.to_string())
        };
        self
    }

    /// Set the username for the Git fetch and same-origin LFS requests.
    pub fn username(mut self, username: &str) -> Self {
        if !username.is_empty() {
            self.config.username = Some(username.to_string());
        }
        self
    }

    /// Set the password or personal access token for the Git fetch and
    /// same-origin LFS requests.
    pub fn password(mut self, password: &str) -> Self {
        if !password.is_empty() {
            self.config.password = Some(password.to_string());
        }
        self
    }

    /// Set whether Git LFS pointer files are resolved.
    ///
    /// When enabled, the service streams the referenced LFS object. When
    /// disabled, `read` returns the pointer file itself. The default is `true`.
    pub fn resolve_lfs(mut self, resolve_lfs: bool) -> Self {
        self.config.resolve_lfs = Some(resolve_lfs);
        self
    }
}

impl Builder for GitBuilder {
    type Config = GitConfig;

    fn build(self) -> Result<impl Service> {
        debug!("git backend build started");

        let repository = self.config.repository.clone();
        if repository.is_empty() {
            return Err(
                Error::new(ErrorKind::ConfigInvalid, "repository is required")
                    .with_context("service", GIT_SCHEME),
            );
        }
        let reference = self
            .config
            .reference
            .clone()
            .unwrap_or_else(|| "HEAD".to_string());
        let root = normalize_root(&self.config.root.clone().unwrap_or_default());
        let resolve_lfs = self.config.resolve_lfs.unwrap_or(true);

        let core = Arc::new(GitCore::new(
            repository,
            reference,
            root.clone(),
            self.config.username.clone(),
            self.config.password.clone(),
            resolve_lfs,
        ));

        let info = ServiceInfo::new(GIT_SCHEME, &root, "");
        let capability = Capability::new()
            .with_stat(true)
            .with_read(true)
            .with_read_with_suffix(true)
            .with_list(true)
            .with_list_with_glob(true);

        debug!("git backend build finished");
        Ok(GitBackend {
            core,
            info,
            capability,
        })
    }
}

/// Git service backend.
#[derive(Debug, Clone)]
pub struct GitBackend {
    core: Arc<GitCore>,
    info: ServiceInfo,
    capability: Capability,
}

impl Service for GitBackend {
    type Reader = oio::StreamReader<GitReader>;
    type Writer = ();
    type Lister = GitLister;
    type Deleter = ();
    type Copier = ();
    type Composer = ();

    fn info(&self) -> ServiceInfo {
        self.info.clone()
    }

    fn capability(&self) -> Capability {
        self.capability
    }

    fn hints(&self) -> Hints {
        Hints::new().with_shared(true).with_dir_stat(true)
    }

    async fn create_dir(
        &self,
        _ctx: &OperationContext,
        _path: &str,
        _args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        Err(unsupported("create_dir"))
    }

    async fn stat(&self, _ctx: &OperationContext, path: &str, _args: OpStat) -> Result<RpStat> {
        let core = self.core.clone();
        let path = path.to_string();
        let entry = tokio::task::spawn_blocking(move || core.stat_file_blocking(&path))
            .await
            .map_err(join_error)??;

        let mut builder = if entry.is_dir {
            MetadataBuilder::dir()
        } else {
            MetadataBuilder::file(entry.size)
        };
        if let Ok(timestamp) = Timestamp::from_second(entry.last_modified) {
            builder.last_modified(timestamp);
        }
        if let Some(etag) = entry.etag {
            builder.etag(etag);
        }
        Ok(RpStat::new(builder.build()))
    }

    fn read(&self, ctx: &OperationContext, path: &str, _args: OpRead) -> Result<Self::Reader> {
        Ok(oio::StreamReader::new(GitReader::new(
            self.core.clone(),
            ctx.clone(),
            path.to_string(),
        )))
    }

    fn write(&self, _ctx: &OperationContext, _path: &str, _args: OpWrite) -> Result<()> {
        Err(unsupported("write"))
    }

    fn delete(&self, _ctx: &OperationContext) -> Result<()> {
        Err(unsupported("delete"))
    }

    fn list(&self, _ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        GitLister::new(self.core.clone(), path, args)
    }

    fn copy(&self, _ctx: &OperationContext, _from: &str, _to: &str, _args: OpCopy) -> Result<()> {
        Err(unsupported("copy"))
    }

    async fn rename(
        &self,
        _ctx: &OperationContext,
        _from: &str,
        _to: &str,
        _args: OpRename,
    ) -> Result<RpRename> {
        Err(unsupported("rename"))
    }

    async fn presign(
        &self,
        _ctx: &OperationContext,
        _path: &str,
        _args: OpPresign,
    ) -> Result<RpPresign> {
        Err(unsupported("presign"))
    }
}

fn unsupported(operation: &'static str) -> Error {
    Error::new(
        ErrorKind::Unsupported,
        format!("{operation} is not supported by the git service"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::GLOB_BATCH_SIZE;
    use crate::core::GlobWalk;
    use bytes::Bytes;
    use opendal_core::Fallbacks;
    use opendal_core::raw::oio::List as _;
    use opendal_core::raw::oio::Read as _;
    use opendal_core::raw::oio::ReadStream as _;
    use std::path::Path;
    use std::path::PathBuf;
    use std::process::Command;

    fn git(dir: &Path, args: &[&str]) -> String {
        let output = Command::new("git")
            .current_dir(dir)
            .args(args)
            .stdin(std::process::Stdio::null())
            .output()
            .expect("git must be installed for the git service tests");
        assert!(
            output.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    }

    fn init_repo() -> (tempfile::TempDir, PathBuf) {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().to_path_buf();
        git(&dir, &["init", "-q"]);
        git(&dir, &["config", "user.email", "opendal@example.com"]);
        git(&dir, &["config", "user.name", "OpenDAL"]);
        git(&dir, &["config", "commit.gpgsign", "false"]);
        (temp, dir)
    }

    fn commit_all(dir: &Path, message: &str) {
        git(dir, &["add", "."]);
        git(dir, &["commit", "-q", "-m", message]);
    }

    fn file_url(dir: &Path) -> String {
        url::Url::from_file_path(dir).unwrap().to_string()
    }

    #[tokio::test]
    async fn named_branch_and_tag_resolve_snapshot() {
        let (_temp, dir) = init_repo();
        std::fs::write(dir.join("state.txt"), b"start").unwrap();
        commit_all(&dir, "initial");
        let initial_branch = git(&dir, &["symbolic-ref", "--short", "HEAD"]);
        git(&dir, &["checkout", "-q", "-b", "topic"]);
        std::fs::write(dir.join("state.txt"), b"topic").unwrap();
        commit_all(&dir, "topic snapshot");
        let commit = git(&dir, &["rev-parse", "HEAD"]);
        git(
            &dir,
            &[
                "-c",
                "tag.gpgsign=false",
                "tag",
                "-a",
                "snapshot",
                "-m",
                "snapshot",
            ],
        );
        git(&dir, &["checkout", "-q", &initial_branch]);
        std::fs::write(dir.join("state.txt"), b"later").unwrap();
        commit_all(&dir, "default branch update");

        let ctx = OperationContext::new();
        for reference in [
            "topic",
            "refs/heads/topic",
            "snapshot",
            "refs/tags/snapshot",
            commit.as_str(),
        ] {
            let service = GitBuilder::default()
                .repository(&file_url(&dir))
                .reference(reference)
                .resolve_lfs(false)
                .build()
                .unwrap();
            let reader = service.read(&ctx, "state.txt", OpRead::default()).unwrap();
            let (_, data) = reader
                .read(BytesRange::new(0, Some(5)))
                .await
                .unwrap_or_else(|error| panic!("reference {reference}: {error}"));
            assert_eq!(data.to_bytes(), Bytes::from_static(b"topic"), "{reference}");
        }
    }

    #[tokio::test]
    async fn local_snapshot_root_and_plain_blob() {
        let (_temp, dir) = init_repo();
        std::fs::create_dir_all(dir.join("root")).unwrap();
        std::fs::write(dir.join("root/plain.txt"), b"hello").unwrap();
        std::fs::write(dir.join("state.txt"), b"one").unwrap();
        commit_all(&dir, "initial");
        let first = git(&dir, &["rev-parse", "HEAD"]);

        std::fs::write(dir.join("state.txt"), b"two").unwrap();
        commit_all(&dir, "second");
        let second = git(&dir, &["rev-parse", "HEAD"]);

        let ctx = OperationContext::new();
        let first_service = GitBuilder::default()
            .repository(&file_url(&dir))
            .reference(&first)
            .resolve_lfs(false)
            .build()
            .unwrap();
        let reader = first_service
            .read(&ctx, "state.txt", OpRead::default())
            .unwrap();
        let (_, data) = reader.read(BytesRange::new(0, Some(3))).await.unwrap();
        assert_eq!(data.to_bytes(), Bytes::from_static(b"one"));

        let head_service = GitBuilder::default()
            .repository(&file_url(&dir))
            .reference(&second)
            .root("/root/")
            .resolve_lfs(false)
            .build()
            .unwrap();
        let stat = head_service
            .stat(&ctx, "/", OpStat::default())
            .await
            .unwrap();
        assert!(stat.into_metadata().mode().is_dir());

        let mut lister = head_service.list(&ctx, "/", OpList::default()).unwrap();
        let entry = lister.next().await.unwrap().unwrap();
        assert_eq!(entry.path(), "plain.txt");
        assert!(lister.next().await.unwrap().is_none());

        let reader = head_service
            .read(&ctx, "plain.txt", OpRead::default())
            .unwrap();
        let (_, data) = reader.read(BytesRange::new(0, Some(2))).await.unwrap();
        assert_eq!(data.to_bytes(), Bytes::from_static(b"he"));
    }

    #[tokio::test]
    async fn head_snapshot_remains_fixed_after_first_read() {
        let (_temp, dir) = init_repo();
        std::fs::write(dir.join("state.txt"), b"one").unwrap();
        commit_all(&dir, "initial");
        let repository = file_url(&dir);
        let ctx = OperationContext::new();
        let service = GitBuilder::default()
            .repository(&repository)
            .build()
            .unwrap();
        let reader = service.read(&ctx, "state.txt", OpRead::default()).unwrap();
        let (_, initial) = reader.read(BytesRange::new(0, Some(3))).await.unwrap();
        assert_eq!(initial.to_bytes(), Bytes::from_static(b"one"));

        std::fs::write(dir.join("state.txt"), b"two").unwrap();
        commit_all(&dir, "advance head");
        let (_, retained) = reader.read(BytesRange::new(0, Some(3))).await.unwrap();
        assert_eq!(retained.to_bytes(), Bytes::from_static(b"one"));

        let fresh = GitBuilder::default()
            .repository(&repository)
            .build()
            .unwrap();
        let reader = fresh.read(&ctx, "state.txt", OpRead::default()).unwrap();
        let (_, current) = reader.read(BytesRange::new(0, Some(3))).await.unwrap();
        assert_eq!(current.to_bytes(), Bytes::from_static(b"two"));
    }

    #[tokio::test]
    async fn resolve_lfs_false_returns_pointer() {
        let (_temp, dir) = init_repo();
        let pointer = format!(
            "version https://git-lfs.github.com/spec/v1\noid sha256:{}\nsize 4\n",
            "0".repeat(64)
        );
        std::fs::write(dir.join("model.bin"), &pointer).unwrap();
        commit_all(&dir, "pointer");
        let head = git(&dir, &["rev-parse", "HEAD"]);

        let service = GitBuilder::default()
            .repository(&file_url(&dir))
            .reference(&head)
            .resolve_lfs(false)
            .build()
            .unwrap();
        let ctx = OperationContext::new();
        let stat = service
            .stat(&ctx, "model.bin", OpStat::default())
            .await
            .unwrap();
        assert_eq!(stat.into_metadata().content_length(), pointer.len() as u64);

        let reader = service.read(&ctx, "model.bin", OpRead::default()).unwrap();
        let (_, data) = reader
            .read(BytesRange::new(0, Some(pointer.len() as u64)))
            .await
            .unwrap();
        assert_eq!(data.to_bytes(), Bytes::from(pointer.into_bytes()));
    }

    #[tokio::test]
    async fn submodule_entry_is_unsupported() {
        let (_temp, dir) = init_repo();
        std::fs::write(dir.join("plain.txt"), b"hello").unwrap();
        commit_all(&dir, "initial");
        let head = git(&dir, &["rev-parse", "HEAD"]);
        let cacheinfo = format!("160000,{head},submodule");
        git(&dir, &["update-index", "--add", "--cacheinfo", &cacheinfo]);
        git(&dir, &["commit", "-q", "-m", "submodule"]);
        let head = git(&dir, &["rev-parse", "HEAD"]);

        let service = GitBuilder::default()
            .repository(&file_url(&dir))
            .reference(&head)
            .resolve_lfs(false)
            .build()
            .unwrap();
        let ctx = OperationContext::new();
        let err = service
            .stat(&ctx, "submodule", OpStat::default())
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported);
    }

    async fn stat_etag(service: &impl Service, path: &str) -> Option<String> {
        let ctx = OperationContext::new();
        let stat = service.stat(&ctx, path, OpStat::default()).await.unwrap();
        stat.into_metadata().etag().map(str::to_string)
    }

    #[tokio::test]
    async fn etag_is_blob_oid_or_lfs_oid() {
        let (_temp, dir) = init_repo();
        let lfs_oid = "a".repeat(64);
        let pointer =
            format!("version https://git-lfs.github.com/spec/v1\noid sha256:{lfs_oid}\nsize 4\n");
        std::fs::create_dir(dir.join("sub")).unwrap();
        std::fs::write(dir.join("plain.txt"), b"hello").unwrap();
        std::fs::write(dir.join("model.bin"), &pointer).unwrap();
        std::fs::write(dir.join("sub/nested.txt"), b"x").unwrap();
        commit_all(&dir, "initial");
        let plain_oid = git(&dir, &["rev-parse", "HEAD:plain.txt"]);
        let pointer_oid = git(&dir, &["rev-parse", "HEAD:model.bin"]);

        let ctx = OperationContext::new();
        let lfs = GitBuilder::default()
            .repository(&file_url(&dir))
            .build()
            .unwrap();
        assert_eq!(stat_etag(&lfs, "plain.txt").await, Some(plain_oid.clone()));
        assert_eq!(stat_etag(&lfs, "model.bin").await, Some(lfs_oid.clone()));
        assert_eq!(stat_etag(&lfs, "sub/").await, None);
        assert_eq!(stat_etag(&lfs, "/").await, None);

        let mut lister = lfs.list(&ctx, "/", OpList::default()).unwrap();
        let mut listed = Vec::new();
        while let Some(entry) = lister.next().await.unwrap() {
            listed.push((
                entry.path().to_string(),
                entry.metadata().etag().map(str::to_string),
            ));
        }
        listed.sort();
        assert_eq!(
            listed,
            vec![
                ("model.bin".to_string(), Some(lfs_oid.clone())),
                ("plain.txt".to_string(), Some(plain_oid)),
                ("sub/".to_string(), None),
            ]
        );

        let raw = GitBuilder::default()
            .repository(&file_url(&dir))
            .resolve_lfs(false)
            .build()
            .unwrap();
        assert_eq!(stat_etag(&raw, "model.bin").await, Some(pointer_oid));
    }

    #[tokio::test]
    async fn file_path_as_directory_list_stat_and_exists() {
        let (_temp, dir) = init_repo();
        std::fs::create_dir(dir.join("sub")).unwrap();
        std::fs::write(dir.join("plain.txt"), b"hello").unwrap();
        std::fs::write(dir.join("sub/nested.txt"), b"world").unwrap();
        commit_all(&dir, "initial");

        let repository = file_url(&dir);
        let op = Operator::new(
            GitBuilder::default()
                .repository(&repository)
                .resolve_lfs(false),
        )
        .unwrap();

        // Listing a file as a directory returns an empty list, matching fs/compfs/memory.
        for path in ["plain.txt/", "plain.txt/child/"] {
            let entries = op
                .list(path)
                .await
                .unwrap_or_else(|err| panic!("list {path:?} failed: {err:?}"));
            assert!(entries.is_empty(), "list {path:?} returned {entries:?}");

            let entries = op
                .list_with(path)
                .recursive(true)
                .await
                .unwrap_or_else(|err| panic!("recursive list {path:?} failed: {err:?}"));
            assert!(
                entries.is_empty(),
                "recursive list {path:?} returned {entries:?}"
            );
        }

        // Statting and checking existence of a file with a trailing slash returns NotFound / false.
        for path in ["plain.txt/", "plain.txt/child", "plain.txt/child/"] {
            let err = op
                .stat(path)
                .await
                .expect_err(&format!("stat {path:?} must fail"));
            assert_eq!(err.kind(), ErrorKind::NotFound, "stat {path:?}: {err:?}");
            assert!(
                !op.exists(path)
                    .await
                    .unwrap_or_else(|err| panic!("exists {path:?} failed: {err:?}")),
                "exists {path:?} must be false"
            );
        }

        // Direct Service::stat (without CompleteLayer) must also reject a file addressed as a dir.
        let service = GitBuilder::default()
            .repository(&repository)
            .resolve_lfs(false)
            .build()
            .unwrap();
        let ctx = OperationContext::new();
        let err = service
            .stat(&ctx, "plain.txt/", OpStat::default())
            .await
            .expect_err("service stat plain.txt/ must fail");
        assert_eq!(err.kind(), ErrorKind::NotFound, "{err:?}");

        // Valid files and directories keep working as expected.
        assert_eq!(op.stat("plain.txt").await.unwrap().mode(), EntryMode::FILE);
        assert_eq!(op.stat("sub/").await.unwrap().mode(), EntryMode::DIR);
        assert!(op.exists("plain.txt").await.unwrap());
        assert!(op.exists("sub/").await.unwrap());
    }

    type Listed = (String, EntryMode, u64, Option<String>, Option<Timestamp>);

    /// Return the native operator and an operator whose glob runs through OpenDAL's fallback.
    fn glob_operators(dir: &Path, root: &str, resolve_lfs: bool) -> (Operator, Operator) {
        #[derive(Debug, Default)]
        struct PrebuiltGit(Option<GitBackend>);

        impl Builder for PrebuiltGit {
            type Config = ();

            fn build(self) -> Result<impl Service> {
                Ok(self.0.expect("prebuilt git backend"))
            }
        }

        let repository = file_url(dir);
        let capability = GitBuilder::default()
            .repository(&repository)
            .root(root)
            .resolve_lfs(resolve_lfs)
            .build()
            .unwrap()
            .capability()
            .with_list_with_glob(false);
        let native = Operator::new(
            GitBuilder::default()
                .repository(&repository)
                .root(root)
                .resolve_lfs(resolve_lfs),
        )
        .unwrap()
        .with_fallbacks(Fallbacks::default().with_glob_list(false));

        let root = normalize_root(root);
        let simulated = GitBackend {
            core: Arc::new(GitCore::new(
                repository,
                "HEAD".to_string(),
                root.clone(),
                None,
                None,
                resolve_lfs,
            )),
            info: ServiceInfo::new(GIT_SCHEME, &root, ""),
            capability,
        };
        let simulated = Operator::new(PrebuiltGit(Some(simulated))).unwrap();
        (native, simulated)
    }

    /// Return the entries listed before the end or the first error, and that error's kind.
    async fn glob_list(
        op: &Operator,
        path: &str,
        glob: &str,
        recursive: bool,
    ) -> (Vec<Listed>, Option<ErrorKind>) {
        let mut lister = match op.lister_with(path).glob(glob).recursive(recursive).await {
            Ok(lister) => lister,
            Err(err) => return (Vec::new(), Some(err.kind())),
        };
        let mut listed = Vec::new();
        loop {
            match lister.next().await {
                Ok(Some(entry)) => {
                    let meta = entry.metadata();
                    listed.push((
                        entry.path().to_string(),
                        meta.mode(),
                        meta.content_length(),
                        meta.etag().map(str::to_string),
                        meta.last_modified(),
                    ));
                }
                Ok(None) => return (listed, None),
                Err(err) => return (listed, Some(err.kind())),
            }
        }
    }

    fn paths(listed: &[Listed]) -> Vec<&str> {
        listed.iter().map(|entry| entry.0.as_str()).collect()
    }

    #[tokio::test]
    async fn native_glob_matches_simulated_glob() {
        let (_temp, dir) = init_repo();
        for file in [
            "a.jpg",
            "a-1.jpg",
            "a0.jpg",
            "b.png",
            "é.jpg",
            "猫.jpg",
            "[b].txt",
            "a/x.jpg",
            "a/b/c.jpg",
            "a/b/b/c.jpg",
            "a/b/x/c.jpg",
            "a/x/b/c.jpg",
            "ab/x.jpg",
            "a-1/x.jpg",
            "dir/[b]/file.json",
            "dir/[b]/sub/deep.json",
            "dir/c/file.json",
            "pre/one.txt",
            "prefix/two.txt",
            "prefixed.txt",
            "lfs/raw.bin",
        ] {
            let path = dir.join(file);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, file.as_bytes()).unwrap();
        }
        let lfs_oid = "b".repeat(64);
        let pointer =
            format!("version https://git-lfs.github.com/spec/v1\noid sha256:{lfs_oid}\nsize 4\n");
        std::fs::write(dir.join("lfs/model.bin"), &pointer).unwrap();
        commit_all(&dir, "initial");
        let link_target = git(&dir, &["rev-parse", "HEAD:a.jpg"]);
        let cacheinfo = format!("120000,{link_target},link.jpg");
        git(&dir, &["update-index", "--add", "--cacheinfo", &cacheinfo]);
        git(&dir, &["commit", "-q", "-m", "symlink"]);
        let pointer_oid = git(&dir, &["rev-parse", "HEAD:lfs/model.bin"]);

        let root_cases: &[(&str, &str, bool)] = &[
            ("/", "*", false),
            ("/", "*.jpg", false),
            ("/", "*.jpg", true),
            ("/", "?.jpg", false),
            ("/", "[a-b].{jpg,png}", false),
            ("/", "[!a-z].jpg", false),
            ("/", "*.{jpg,{png,txt}}", false),
            ("/", "{,a}.jpg", false),
            ("/", r"\[b\].txt", false),
            ("/", r"dir/\[b\]/**/*.json", false),
            ("/", "**/*.jpg", false),
            ("/", "**/?.jpg", true),
            ("/", "a/**/**/b/**/c.jpg", false),
            ("/", "**/b/**", false),
            ("/", "a/b/**", false),
            ("/", "**", false),
            ("/", "*/", false),
            ("/", "**/", false),
            ("/", "a/*/", false),
            ("/", "a/b/", false),
            ("/", "a/x.jpg/", false),
            ("/", "a/b/*.jpg", false),
            ("/", "{a,b}*/**/*.jpg", false),
            ("/", "lfs/*", false),
            ("/", "**/*.bin", false),
            ("/", "missing/sub/*.jpg", false),
            ("/", "a.jpg/*.txt", false),
            ("a/", "?.jpg", true),
            ("a/", "**/c.jpg", false),
            ("a/", "b/", false),
            ("a/b", "b/*.jpg", false),
            ("a/b", "b/**", false),
            ("a/b", "b", false),
            ("a/x", "b/*.jpg", false),
            ("a", "**/*.jpg", false),
            ("a", "*.jpg", false),
            ("pre", "**", false),
            ("pre", "*/*.txt", false),
            ("prefix", "*", false),
            ("a.jpg", "*", false),
            ("missing/", "*", false),
            ("a.jpg/", "*", false),
            ("link.jpg/", "*", false),
        ];
        let nested_root_cases: &[(&str, &str, bool)] = &[
            ("/", "**", false),
            ("/", "*.jpg", false),
            ("b/", "*", false),
            ("b", "**/c.jpg", false),
        ];

        for resolve_lfs in [true, false] {
            for (root, cases) in [("/", root_cases), ("/a/", nested_root_cases)] {
                let (native, simulated) = glob_operators(&dir, root, resolve_lfs);
                assert!(native.info().capability().list_with_glob());
                for &(path, glob, recursive) in cases {
                    let actual = glob_list(&native, path, glob, recursive).await;
                    let expected = glob_list(&simulated, path, glob, recursive).await;
                    assert_eq!(
                        actual, expected,
                        "root {root:?}, resolve_lfs {resolve_lfs}, list {path:?} glob {glob:?}"
                    );
                }
            }

            let (native, _) = glob_operators(&dir, "/", resolve_lfs);
            let (listed, error) = glob_list(&native, "/", "**/c.jpg", false).await;
            assert_eq!(error, None);
            assert_eq!(
                paths(&listed),
                ["a/b/b/c.jpg", "a/b/c.jpg", "a/b/x/c.jpg", "a/x/b/c.jpg"]
            );
            let (listed, error) = glob_list(&native, "/", "**/*.bin", false).await;
            assert_eq!(error, None);
            let model = listed
                .iter()
                .find(|entry| entry.0 == "lfs/model.bin")
                .unwrap();
            if resolve_lfs {
                assert_eq!((model.2, model.3.as_deref()), (4, Some(lfs_oid.as_str())));
            } else {
                assert_eq!(
                    (model.2, model.3.as_deref()),
                    (pointer.len() as u64, Some(pointer_oid.as_str()))
                );
            }
        }
    }

    #[tokio::test]
    async fn native_glob_reports_missing_reference() {
        let (_temp, dir) = init_repo();
        std::fs::write(dir.join("plain.txt"), b"hello").unwrap();
        commit_all(&dir, "initial");
        let service = GitBuilder::default()
            .repository(&file_url(&dir))
            .reference(&"0".repeat(40))
            .build()
            .unwrap();
        let op = Operator::from_parts(OperationContext::default(), Arc::new(service));

        assert_eq!(op.list("/").await.unwrap_err().kind(), ErrorKind::NotFound);
        for glob in ["*", "sub/*"] {
            let (listed, error) = glob_list(&op, "/", glob, false).await;
            assert_eq!(
                (listed, error),
                (vec![], Some(ErrorKind::NotFound)),
                "{glob:?}"
            );
        }
    }

    #[tokio::test]
    async fn native_glob_rejects_invalid_patterns_in_list() {
        let service = GitBuilder::default()
            .repository("file:///missing-opendal-git-repository")
            .build()
            .unwrap();
        let ctx = OperationContext::new();
        for glob in ["", "/", "a**b", "../*.jpg", "[z-a]", "{a,b", "file\\"] {
            let err = service
                .list(&ctx, "/", OpList::default().with_glob(glob))
                .err()
                .unwrap_or_else(|| panic!("glob {glob:?} must be rejected"));
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid, "glob {glob:?}");
        }
    }

    #[tokio::test]
    async fn native_glob_skips_submodules_in_pruned_trees() {
        let (_temp, dir) = init_repo();
        std::fs::create_dir_all(dir.join("x/keep")).unwrap();
        std::fs::create_dir_all(dir.join("x/mods")).unwrap();
        std::fs::write(dir.join("x/keep/a.txt"), b"a").unwrap();
        std::fs::write(dir.join("x/mods/file.txt"), b"m").unwrap();
        commit_all(&dir, "initial");
        let head = git(&dir, &["rev-parse", "HEAD"]);
        for path in ["top", "x/mods/sm"] {
            let cacheinfo = format!("160000,{head},{path}");
            git(&dir, &["update-index", "--add", "--cacheinfo", &cacheinfo]);
        }
        git(&dir, &["commit", "-q", "-m", "submodules"]);

        let (native, simulated) = glob_operators(&dir, "/", false);
        for (path, glob, expected_paths, expected_error) in [
            ("/", "x/k*/*", vec!["x/keep/a.txt"], None),
            ("/", "x/keep/*", vec!["x/keep/a.txt"], None),
            ("x/", "k*/*", vec!["x/keep/a.txt"], None),
            ("/", "x/mods/*.txt", vec![], Some(ErrorKind::Unsupported)),
            (
                "/",
                "x/*/**",
                vec!["x/keep/", "x/keep/a.txt", "x/mods/"],
                Some(ErrorKind::Unsupported),
            ),
            ("/", "x/**", vec![], Some(ErrorKind::Unsupported)),
            ("/", "*/k*/*", vec![], Some(ErrorKind::Unsupported)),
            ("/", "top/*", vec![], Some(ErrorKind::Unsupported)),
            ("x/mods/sm/", "*", vec![], Some(ErrorKind::Unsupported)),
        ] {
            let actual = glob_list(&native, path, glob, false).await;
            assert_eq!(
                (paths(&actual.0), actual.1),
                (expected_paths, expected_error),
                "list {path:?} glob {glob:?}"
            );
            assert_eq!(
                actual,
                glob_list(&simulated, path, glob, false).await,
                "list {path:?} glob {glob:?}"
            );
        }
    }

    #[tokio::test]
    async fn native_glob_continues_after_batches_and_cancellation() {
        const FILES: usize = 2500;
        let (_temp, dir) = init_repo();
        std::fs::create_dir_all(dir.join("many/sub")).unwrap();
        for index in 0..FILES {
            let parent = if index % 2 == 0 { "many" } else { "many/sub" };
            std::fs::write(dir.join(format!("{parent}/{index:04}.txt")), b"x").unwrap();
        }
        commit_all(&dir, "many");

        let (native, simulated) = glob_operators(&dir, "/", false);
        let actual = glob_list(&native, "/", "many/**", false).await;
        assert_eq!((actual.0.len(), actual.1), (FILES + 2, None));
        assert_eq!(actual, glob_list(&simulated, "/", "many/**", false).await);

        let service = GitBuilder::default()
            .repository(&file_url(&dir))
            .resolve_lfs(false)
            .build()
            .unwrap();
        let ctx = OperationContext::new();
        let mut lister = service
            .list(&ctx, "/", OpList::default().with_glob("many/**/*.txt"))
            .unwrap();
        let mut listed = Vec::new();
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        if let std::task::Poll::Ready(entry) = std::pin::pin!(lister.next()).poll(&mut cx) {
            listed.extend(entry.unwrap().map(|entry| entry.path().to_string()));
        }
        while let Some(entry) = lister.next().await.unwrap() {
            listed.push(entry.path().to_string());
        }
        assert_eq!(listed.len(), FILES);
        assert_eq!(
            listed,
            paths(&actual.0)
                .into_iter()
                .filter(|path| path.ends_with(".txt"))
                .collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn listed_metadata_matches_stat_for_non_utf8_names() {
        let (_temp, dir) = init_repo();
        std::fs::write(dir.join("small"), b"four").unwrap();
        std::fs::write(dir.join("large"), b"thirty-one bytes of other data!").unwrap();
        let small = git(&dir, &["hash-object", "-w", "small"]);
        let large = git(&dir, &["hash-object", "-w", "large"]);
        let mut index_info = format!("100644 {small}\t\u{FFFD}\n").into_bytes();
        index_info.extend_from_slice(format!("100644 {large}\t").as_bytes());
        index_info.extend_from_slice(b"\xff\n");
        let mut update_index = Command::new("git")
            .current_dir(&dir)
            .args(["update-index", "--index-info"])
            .stdin(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        std::io::Write::write_all(&mut update_index.stdin.take().unwrap(), &index_info).unwrap();
        assert!(update_index.wait().unwrap().success());
        git(&dir, &["commit", "-q", "-m", "names"]);

        let (native, _) = glob_operators(&dir, "/", false);
        let stat = native.stat("\u{FFFD}").await.unwrap();
        let expected = (stat.content_length(), stat.etag().map(str::to_string));
        assert_eq!(expected.0, 4);
        let listed = native.list("/").await.unwrap();
        let (globbed, error) = glob_list(&native, "/", "*", false).await;
        assert_eq!(error, None);
        for (path, size, etag) in listed
            .iter()
            .map(|entry| {
                let meta = entry.metadata();
                let etag = meta.etag().map(str::to_string);
                (entry.path().to_string(), meta.content_length(), etag)
            })
            .chain(globbed.into_iter().map(|entry| (entry.0, entry.2, entry.3)))
        {
            assert_eq!(
                (path.as_str(), size, etag),
                ("\u{FFFD}", expected.0, expected.1.clone())
            );
        }
    }

    #[test]
    fn native_glob_returns_first_match_without_filling_a_batch() {
        let (_temp, dir) = init_repo();
        for index in 0..GLOB_BATCH_SIZE + 1 {
            std::fs::write(dir.join(format!("a{index:04}.txt")), b"skip").unwrap();
        }
        for index in 0..3 {
            std::fs::write(dir.join(format!("z{index}.md")), b"match").unwrap();
        }
        commit_all(&dir, "files");

        let core = GitCore::new(
            file_url(&dir),
            "HEAD".to_string(),
            "/".to_string(),
            None,
            None,
            false,
        );
        let mut walk = GlobWalk::new("/", GlobPattern::new("*.md").unwrap());
        let mut entries = Vec::new();
        while entries.is_empty() && !walk.is_done() {
            core.glob_batch_blocking(&mut walk, &mut entries).unwrap();
        }
        let paths: Vec<_> = entries.iter().map(|(path, _)| path.as_str()).collect();
        assert_eq!(paths, ["z0.md"]);
    }

    #[tokio::test]
    async fn native_glob_reads_only_matching_blobs() {
        let (_temp, dir) = init_repo();
        std::fs::create_dir_all(dir.join("keep")).unwrap();
        std::fs::write(dir.join("keep/a.txt"), b"a").unwrap();
        git(&dir, &["add", "."]);
        // A blob entry that points to a tree cannot be read as a blob.
        let unreadable = git(&dir, &["mktree"]);
        let cacheinfo = format!("100644,{unreadable},keep/skip.bin");
        git(&dir, &["update-index", "--add", "--cacheinfo", &cacheinfo]);
        git(&dir, &["commit", "-q", "-m", "initial"]);

        let (native, simulated) = glob_operators(&dir, "/", false);
        let (listed, error) = glob_list(&native, "/", "keep/*.txt", false).await;
        assert_eq!((paths(&listed), error), (vec!["keep/a.txt"], None));
        let (_, error) = glob_list(&native, "/", "keep/*", false).await;
        assert_eq!(error, Some(ErrorKind::Unsupported));
        let (_, error) = glob_list(&simulated, "/", "keep/*.txt", false).await;
        assert_eq!(error, Some(ErrorKind::Unsupported));
    }

    #[tokio::test]
    async fn read_range_semantics_on_git_blobs() {
        let (_temp, dir) = init_repo();
        std::fs::write(dir.join("plain.txt"), b"0123456789").unwrap();
        std::fs::write(dir.join("empty.txt"), b"").unwrap();
        commit_all(&dir, "initial");

        let repository = file_url(&dir);
        let op = Operator::new(
            GitBuilder::default()
                .repository(&repository)
                .resolve_lfs(false),
        )
        .unwrap();
        assert!(op.info().capability().read_with_suffix());

        let native_no_sim = Operator::new(
            GitBuilder::default()
                .repository(&repository)
                .resolve_lfs(false),
        )
        .unwrap()
        .with_fallbacks(Fallbacks::default().with_suffix_read(false));
        assert!(native_no_sim.info().capability().read_with_suffix());
        assert_eq!(
            native_no_sim
                .read_with("plain.txt")
                .range(BytesRange::suffix(4))
                .await
                .unwrap()
                .to_bytes(),
            Bytes::from_static(b"6789")
        );

        assert_eq!(
            op.read_with("plain.txt")
                .range(BytesRange::suffix(4))
                .await
                .unwrap()
                .to_bytes(),
            Bytes::from_static(b"6789")
        );
        assert_eq!(
            op.read_with("plain.txt")
                .range(BytesRange::suffix(20))
                .await
                .unwrap()
                .to_bytes(),
            Bytes::from_static(b"0123456789")
        );
        assert!(
            op.read_with("plain.txt")
                .range(BytesRange::suffix(0))
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            op.read_with("plain.txt")
                .limit(2)
                .range(BytesRange::suffix(4))
                .await
                .unwrap()
                .to_bytes(),
            Bytes::from_static(b"67")
        );
        assert!(
            op.read_with("plain.txt")
                .range(10..)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            op.read_with("plain.txt")
                .range(15..)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            op.read_with("plain.txt")
                .range(6..)
                .limit(100)
                .await
                .unwrap()
                .to_bytes(),
            Bytes::from_static(b"6789")
        );
        assert_eq!(
            op.read_with("plain.txt")
                .range(6..106)
                .limit(100)
                .await
                .unwrap()
                .to_bytes(),
            Bytes::from_static(b"6789")
        );
        assert_eq!(
            op.read_with("plain.txt")
                .range(6..)
                .limit(u64::MAX)
                .await
                .unwrap()
                .to_bytes(),
            Bytes::from_static(b"6789")
        );
        assert_eq!(
            op.read_with("plain.txt")
                .range(10..)
                .limit(4)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::RangeNotSatisfied
        );
        assert_eq!(
            op.read_with("empty.txt").limit(1).await.unwrap_err().kind(),
            ErrorKind::RangeNotSatisfied
        );
        assert!(
            op.read_with("empty.txt")
                .range(BytesRange::suffix(4))
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            op.read_with("plain.txt")
                .range(6..106)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::Unexpected
        );

        let reader_api = op.reader("plain.txt").await.unwrap();
        assert_eq!(
            reader_api.read(2..6).await.unwrap().to_bytes(),
            Bytes::from_static(b"2345")
        );
        assert_eq!(
            reader_api.read(6..).await.unwrap().to_bytes(),
            Bytes::from_static(b"6789")
        );
        assert!(reader_api.read(15..).await.unwrap().is_empty());
        assert_eq!(
            reader_api
                .read(BytesRange::suffix(4))
                .await
                .unwrap()
                .to_bytes(),
            Bytes::from_static(b"6789")
        );
        assert_eq!(
            reader_api
                .read(BytesRange::suffix(20))
                .await
                .unwrap()
                .to_bytes(),
            Bytes::from_static(b"0123456789")
        );
        assert_eq!(
            reader_api.read(6..106).await.unwrap_err().kind(),
            ErrorKind::Unexpected
        );
        assert_eq!(
            reader_api.read(10..14).await.unwrap_err().kind(),
            ErrorKind::RangeNotSatisfied
        );

        let chunked_reader = op.reader_with("plain.txt").chunk(3).await.unwrap();
        assert_eq!(
            chunked_reader
                .read(BytesRange::suffix(7))
                .await
                .unwrap()
                .to_bytes(),
            Bytes::from_static(b"3456789")
        );

        let service = GitBuilder::default()
            .repository(&repository)
            .resolve_lfs(false)
            .build()
            .unwrap();
        let ctx = OperationContext::new();
        let reader = service.read(&ctx, "plain.txt", OpRead::default()).unwrap();
        let (rp, suffix) = oio::Read::read(&reader, BytesRange::suffix(4))
            .await
            .unwrap();
        assert_eq!(rp.metadata().unwrap().content_length(), 10);
        assert_eq!(suffix.to_bytes(), Bytes::from_static(b"6789"));

        let (rp, mut clamped_stream) = oio::Read::open(&reader, BytesRange::new(6, Some(100)))
            .await
            .unwrap();
        assert_eq!(rp.metadata().unwrap().content_length(), 10);
        assert_eq!(
            clamped_stream.read_all().await.unwrap().to_bytes(),
            Bytes::from_static(b"6789")
        );
        assert_eq!(
            oio::Read::read(&reader, BytesRange::new(6, Some(100)))
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::Unexpected
        );

        let (_, full_suffix) = oio::Read::read(&reader, BytesRange::suffix(20))
            .await
            .unwrap();
        assert_eq!(full_suffix.to_bytes(), Bytes::from_static(b"0123456789"));

        let (_, empty) = oio::Read::read(&reader, BytesRange::new(100, Some(0)))
            .await
            .unwrap();
        assert!(empty.is_empty());

        let err = oio::Read::read(&reader, BytesRange::new(10, Some(4)))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied);

        let empty_reader = service.read(&ctx, "empty.txt", OpRead::default()).unwrap();
        let err = oio::Read::read(&empty_reader, BytesRange::new(0, Some(1)))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied);
    }
}
