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

use std::path::Path;
use std::sync::Arc;

use super::core::*;
use opendal_core::raw::*;
use opendal_core::*;

// Win32 `FILE_ATTRIBUTE_DIRECTORY`: set on directories, directory symlinks,
// and NTFS junctions/mount points, all of which must be removed via
// `remove_dir` (`RemoveDirectoryW`) rather than `remove_file`.
#[cfg(windows)]
const FILE_ATTRIBUTE_DIRECTORY: u32 = 0x10;

pub struct CompfsDeleter {
    core: Arc<CompfsCore>,
}

impl CompfsDeleter {
    pub fn new(core: Arc<CompfsCore>) -> Self {
        Self { core }
    }

    async fn clear_root(&self) -> Result<()> {
        let root = self.core.root.clone();
        self.core
            .exec_blocking(move || clear_dir_children(&root))
            .await?
    }
}

fn remove_entry_recursive(path: &Path, is_dir: bool, is_dir_entry: bool) -> Result<()> {
    let result = if is_dir {
        std::fs::remove_dir_all(path)
    } else if is_dir_entry {
        std::fs::remove_dir(path)
    } else {
        std::fs::remove_file(path)
    };
    match result {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        result => result.map_err(new_std_io_error),
    }
}

fn clear_dir_children(root: &Path) -> Result<()> {
    let entries = match std::fs::read_dir(root) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(new_std_io_error(err)),
    };

    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => return Err(new_std_io_error(err)),
        };
        let child_path = entry.path();

        #[cfg(windows)]
        let (is_dir, is_dir_entry) = {
            use std::os::windows::fs::{FileTypeExt, MetadataExt};

            let meta = match std::fs::symlink_metadata(&child_path) {
                Ok(meta) => meta,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => return Err(new_std_io_error(err)),
            };
            let file_type = meta.file_type();
            let is_dir = file_type.is_dir();
            let is_dir_entry = is_dir
                || file_type.is_symlink_dir()
                || (meta.file_attributes() & FILE_ATTRIBUTE_DIRECTORY) != 0;
            (is_dir, is_dir_entry)
        };

        #[cfg(not(windows))]
        let (is_dir, is_dir_entry) = {
            let file_type = match entry.file_type() {
                Ok(file_type) => file_type,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => return Err(new_std_io_error(err)),
            };
            let is_dir = file_type.is_dir();
            (is_dir, is_dir)
        };

        remove_entry_recursive(&child_path, is_dir, is_dir_entry)?;
    }

    Ok(())
}

impl oio::OneShotDelete for CompfsDeleter {
    async fn delete_once(&self, path: String, args: OpDelete) -> Result<()> {
        if path == "/" {
            if !args.recursive() {
                return Ok(());
            }

            return self.clear_root().await;
        }

        let is_dir_path = path.ends_with('/');
        let resolved = self.core.prepare_path(&path)?;
        if resolved == self.core.root {
            return Err(Error::new(
                ErrorKind::NotFound,
                "non-root path resolves to the configured root",
            )
            .with_context("path", path));
        }
        let path = resolved;

        let (is_dir, is_dir_entry) = {
            #[cfg(windows)]
            let (is_dir, is_symlink, is_dir_entry) = {
                use std::os::windows::fs::{FileTypeExt, MetadataExt};

                // We query `std::fs::symlink_metadata` directly because
                // `compio::fs::FileType::from(std::fs::FileType)` drops
                // Windows' `is_symlink_dir()` bit.
                let meta = match self
                    .core
                    .exec_blocking({
                        let path = path.clone();
                        move || match std::fs::symlink_metadata(&path) {
                            Ok(meta) => Ok(Some(meta)),
                            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                                for ancestor in path.ancestors().skip(1) {
                                    if let Ok(meta) = std::fs::metadata(ancestor) {
                                        if !meta.is_dir() {
                                            return Err(Error::new(
                                                ErrorKind::NotADirectory,
                                                "parent is not a directory",
                                            )
                                            .set_source(err));
                                        }
                                        break;
                                    }
                                }
                                Ok(None)
                            }
                            Err(err) => Err(new_std_io_error(err)),
                        }
                    })
                    .await??
                {
                    Some(meta) => meta,
                    None => return Ok(()),
                };
                let file_type = meta.file_type();
                let is_dir = file_type.is_dir();
                let is_dir_entry = is_dir
                    || file_type.is_symlink_dir()
                    || (meta.file_attributes() & FILE_ATTRIBUTE_DIRECTORY) != 0;
                (is_dir, file_type.is_symlink(), is_dir_entry)
            };

            #[cfg(not(windows))]
            let (is_dir, is_symlink, is_dir_entry) = {
                let meta = match self
                    .core
                    .exec({
                        let path = path.clone();
                        move || async move { compio::fs::symlink_metadata(path).await }
                    })
                    .await
                {
                    Ok(meta) => meta,
                    Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
                    Err(err) => return Err(err),
                };
                let is_dir = meta.is_dir();
                (is_dir, meta.is_symlink(), is_dir)
            };

            // prepare_path calls confined_join, which strips the trailing slash.
            // Check the directory path against the target, then remove the entry
            // identified by symlink_metadata.
            if is_dir_path && !is_dir {
                let target_is_dir = if is_symlink || is_dir_entry {
                    match self
                        .core
                        .exec({
                            let path = path.clone();
                            move || async move { compio::fs::metadata(path).await }
                        })
                        .await
                    {
                        Ok(target) => target.is_dir(),
                        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
                        Err(err) => return Err(err),
                    }
                } else {
                    false
                };

                if !target_is_dir {
                    return Err(Error::new(
                        ErrorKind::NotADirectory,
                        "delete path is a directory path, but the target is a file",
                    ));
                }
            }

            (is_dir, is_dir_entry)
        };

        if is_dir && args.recursive() {
            return self
                .core
                .exec_blocking(move || match std::fs::remove_dir_all(&path) {
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
                    result => result.map_err(new_std_io_error),
                })
                .await?;
        }

        let result = if is_dir_entry {
            self.core
                .exec(move || async move { compio::fs::remove_dir(path).await })
                .await
        } else {
            self.core
                .exec(move || async move { compio::fs::remove_file(path).await })
                .await
        };
        match result {
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
            result => result,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_delete_missing_entry_is_a_no_op() {
        let temp_dir = tempfile::tempdir().unwrap();
        let op = Operator::new(crate::Compfs::default().root(temp_dir.path().to_str().unwrap()))
            .unwrap();

        op.delete("missing").await.unwrap();
        op.delete("missing/").await.unwrap();
        op.delete("missing/child").await.unwrap();
        op.delete("missing/child/").await.unwrap();
    }

    #[tokio::test]
    async fn test_delete_file_and_dir_paths() {
        let temp_dir = tempfile::tempdir().unwrap();
        let op = Operator::new(crate::Compfs::default().root(temp_dir.path().to_str().unwrap()))
            .unwrap();

        op.write("file.txt", "hello").await.unwrap();
        let err = op.delete("file.txt/").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotADirectory, "{err:?}");
        assert!(!err.is_temporary(), "{err:?}");
        for path in ["file.txt/child", "file.txt/child/", "file.txt/a/b"] {
            let err = op.delete(path).await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::NotADirectory, "{path}: {err:?}");
            assert!(!err.is_temporary(), "{path}: {err:?}");
            #[cfg(windows)]
            {
                use std::error::Error as _;
                let source = err
                    .source()
                    .and_then(|s| s.downcast_ref::<std::io::Error>())
                    .expect("original OS error should be preserved as direct source");
                assert!(source.raw_os_error().is_some(), "{path}: {source:?}");
            }
        }
        // The file must survive: a directory path must never remove a file.
        assert!(op.stat("file.txt").await.is_ok());

        op.delete("file.txt").await.unwrap();
        assert!(op.stat("file.txt").await.is_err());

        op.create_dir("empty_dir/").await.unwrap();
        op.delete("empty_dir/").await.unwrap();
        assert!(op.stat("empty_dir/").await.is_err());

        op.create_dir("dir_no_slash/").await.unwrap();
        op.delete("dir_no_slash").await.unwrap();
        assert!(op.stat("dir_no_slash/").await.is_err());

        op.write("nonempty_dir/child.txt", "data").await.unwrap();
        let err = op.delete("nonempty_dir/").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected, "{err:?}");
        assert!(!err.is_temporary(), "{err:?}");
        let err = op.delete("nonempty_dir").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected, "{err:?}");
        assert!(!err.is_temporary(), "{err:?}");
        assert!(op.stat("nonempty_dir/child.txt").await.is_ok());
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn test_delete_junction_unlinks_link_and_preserves_target() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        let op = Operator::new(crate::Compfs::default().root(root.to_str().unwrap())).unwrap();

        std::fs::create_dir(root.join("realdir")).unwrap();
        std::fs::write(root.join("realdir/keep"), b"data").unwrap();

        for path in ["linkdir", "linkdir/"] {
            let link = root.join("linkdir");
            let status = std::process::Command::new("cmd")
                .args([
                    "/C",
                    "mklink",
                    "/J",
                    link.to_str().unwrap(),
                    root.join("realdir").to_str().unwrap(),
                ])
                .output()
                .unwrap();
            assert!(
                status.status.success(),
                "mklink /J failed: {}",
                String::from_utf8_lossy(&status.stderr)
            );

            op.delete(path).await.unwrap();
            assert_eq!(
                std::fs::symlink_metadata(&link).unwrap_err().kind(),
                std::io::ErrorKind::NotFound,
                "{path} should unlink junction"
            );
            assert_eq!(std::fs::read(root.join("realdir/keep")).unwrap(), b"data");
        }

        // Dangling junction: directory path is a no-op leaving the junction,
        // non-directory path unlinks the junction itself.
        let dangling_target = root.join("gone_dir");
        std::fs::create_dir(&dangling_target).unwrap();
        let dangling_link = root.join("dangling_junc");
        let status = std::process::Command::new("cmd")
            .args([
                "/C",
                "mklink",
                "/J",
                dangling_link.to_str().unwrap(),
                dangling_target.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert!(
            status.status.success(),
            "mklink /J failed: {}",
            String::from_utf8_lossy(&status.stderr)
        );
        std::fs::remove_dir(&dangling_target).unwrap();

        op.delete("dangling_junc/").await.unwrap();
        assert!(std::fs::symlink_metadata(&dangling_link).is_ok());

        op.delete("dangling_junc").await.unwrap();
        assert_eq!(
            std::fs::symlink_metadata(&dangling_link)
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::NotFound,
            "dangling_junc should unlink dangling junction"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_delete_symlinks() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        let op = Operator::new(crate::Compfs::default().root(root.to_str().unwrap())).unwrap();

        // Symlink to file: directory path is rejected, file path unlinks the symlink only.
        std::fs::write(root.join("real.txt"), b"data").unwrap();
        std::os::unix::fs::symlink("real.txt", root.join("link.txt")).unwrap();
        let err = op.delete("link.txt/").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotADirectory);
        assert!(
            std::fs::symlink_metadata(root.join("link.txt"))
                .unwrap()
                .is_symlink()
        );
        assert_eq!(std::fs::read(root.join("real.txt")).unwrap(), b"data");

        op.delete("link.txt").await.unwrap();
        assert_eq!(
            std::fs::symlink_metadata(root.join("link.txt"))
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::NotFound
        );
        assert_eq!(std::fs::read(root.join("real.txt")).unwrap(), b"data");

        // Symlink to dir: both file and directory paths unlink the symlink and keep the target.
        std::fs::create_dir(root.join("realdir")).unwrap();
        std::fs::write(root.join("realdir/keep"), b"data").unwrap();
        for path in ["linkdir", "linkdir/"] {
            std::os::unix::fs::symlink("realdir", root.join("linkdir")).unwrap();
            op.delete(path).await.unwrap();
            assert_eq!(
                std::fs::symlink_metadata(root.join("linkdir"))
                    .unwrap_err()
                    .kind(),
                std::io::ErrorKind::NotFound
            );
            assert_eq!(std::fs::read(root.join("realdir/keep")).unwrap(), b"data");
        }

        // Dangling symlink: directory path is a no-op leaving the link, file path removes it.
        std::os::unix::fs::symlink("nope.txt", root.join("dangle.txt")).unwrap();
        op.delete("dangle.txt/").await.unwrap();
        assert!(
            std::fs::symlink_metadata(root.join("dangle.txt"))
                .unwrap()
                .is_symlink()
        );

        op.delete("dangle.txt").await.unwrap();
        assert_eq!(
            std::fs::symlink_metadata(root.join("dangle.txt"))
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::NotFound
        );
    }

    #[tokio::test]
    async fn test_delete_root_nonrecursive_preserves_empty_and_populated_root() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path().join("root");
        let sibling = temp_dir.path().join("sibling.txt");
        std::fs::write(&sibling, "keep").unwrap();

        let op = Operator::new(crate::Compfs::default().root(root.to_str().unwrap())).unwrap();

        // Non-recursive delete on an empty root must be a no-op and preserve the root directory.
        op.delete("/").await.unwrap();
        assert!(root.is_dir(), "empty root directory must be preserved");

        // Non-recursive delete on a populated root must preserve both root and its contents.
        op.write("file.txt", "hello").await.unwrap();
        op.write("nested/child.txt", "world").await.unwrap();
        op.delete("/").await.unwrap();
        assert!(root.is_dir(), "populated root directory must be preserved");
        assert!(op.exists("file.txt").await.unwrap());
        assert!(op.exists("nested/child.txt").await.unwrap());
        assert!(sibling.exists());
    }

    #[tokio::test]
    async fn test_delete_root_recursive_clears_children_and_preserves_root() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path().join("root");
        let sibling = temp_dir.path().join("sibling.txt");
        std::fs::write(&sibling, "keep").unwrap();

        let service = crate::Compfs::default()
            .root(root.to_str().unwrap())
            .build()
            .unwrap();
        let op = Operator::from_parts(OperationContext::default(), Arc::new(service));
        assert!(op.info().capability().delete_with_recursive());

        op.write("file.txt", "hello").await.unwrap();
        op.create_dir("empty_dir/").await.unwrap();
        op.write("nested/dir/deep.txt", "deep").await.unwrap();

        op.delete_with("/").recursive(true).await.unwrap();

        assert!(root.is_dir(), "configured root directory must be preserved");
        assert_eq!(
            std::fs::read_dir(&root).unwrap().count(),
            0,
            "all children inside root must be removed"
        );
        assert!(sibling.exists(), "sibling outside root must be preserved");

        // Recursive delete on an already-empty root must also preserve the root directory.
        op.delete_with("/").recursive(true).await.unwrap();
        assert!(root.is_dir());

        // Subsequent operations continue working cleanly.
        op.write("after.txt", "ok").await.unwrap();
        assert_eq!(op.read("after.txt").await.unwrap().to_bytes(), "ok");
    }

    #[tokio::test]
    async fn test_delete_recursive_nested_dir_boundaries_and_errors() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        let service = crate::Compfs::default()
            .root(root.to_str().unwrap())
            .build()
            .unwrap();
        let op = Operator::from_parts(OperationContext::default(), Arc::new(service));

        // Missing paths are idempotent no-ops.
        for missing in ["missing", "missing/", "missing/child", "missing/child/"] {
            op.delete_with(missing).recursive(true).await.unwrap();
        }

        // Recursive delete on both "d/" and "d" removes descendants and preserves sibling prefixes.
        for target in ["d/", "d"] {
            op.write("d/a.txt", "a").await.unwrap();
            op.write("d/sub/b.txt", "b").await.unwrap();
            op.write("d0/keep.txt", "k0").await.unwrap();
            op.write("dd/keep.txt", "kd").await.unwrap();
            op.write("d-foo", "kf").await.unwrap();

            op.delete_with(target).recursive(true).await.unwrap();

            assert!(!op.exists("d/a.txt").await.unwrap(), "{target}");
            assert!(!op.exists("d/sub/b.txt").await.unwrap(), "{target}");
            assert!(!op.exists("d/").await.unwrap(), "{target}");
            assert!(op.exists("d0/keep.txt").await.unwrap(), "{target}");
            assert!(op.exists("dd/keep.txt").await.unwrap(), "{target}");
            assert!(op.exists("d-foo").await.unwrap(), "{target}");
        }

        // Directory path on a regular file is rejected even with recursive(true).
        op.write("file.txt", "hello").await.unwrap();
        let err = op
            .delete_with("file.txt/")
            .recursive(true)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotADirectory, "{err:?}");
        assert!(!err.is_temporary(), "{err:?}");

        // File-ancestor paths return NotADirectory and preserve the ancestor file.
        for child in ["file.txt/child", "file.txt/child/", "file.txt/a/b"] {
            let err = op.delete_with(child).recursive(true).await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::NotADirectory, "{child}: {err:?}");
            assert!(!err.is_temporary(), "{child}: {err:?}");
            #[cfg(windows)]
            {
                use std::error::Error as _;
                let source = err
                    .source()
                    .and_then(|s| s.downcast_ref::<std::io::Error>())
                    .expect("original OS error should be preserved as direct source");
                assert!(source.raw_os_error().is_some(), "{child}: {source:?}");
            }
        }
        assert!(op.exists("file.txt").await.unwrap());

        // Non-trailing-slash recursive delete removes a regular file cleanly.
        op.delete_with("file.txt").recursive(true).await.unwrap();
        assert!(!op.exists("file.txt").await.unwrap());
    }

    #[tokio::test]
    async fn test_delete_root_recursive_missing_root_is_no_op() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path().join("root");
        let op = Operator::new(crate::Compfs::default().root(root.to_str().unwrap())).unwrap();

        std::fs::remove_dir(&root).unwrap();
        op.delete_with("/").recursive(true).await.unwrap();
        assert!(!root.exists());
    }

    #[tokio::test]
    async fn test_delete_raw_curdir_does_not_clear_root() {
        use opendal_core::raw::oio::Delete as _;

        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path().join("root");
        let service = crate::Compfs::default()
            .root(root.to_str().unwrap())
            .build()
            .unwrap();
        let op = Operator::from_parts(OperationContext::default(), Arc::new(service));

        op.write("keep.txt", "keep").await.unwrap();
        op.write("nested/child.txt", "child").await.unwrap();

        let mut opts = options::DeleteOptions::default();
        opts.recursive = true;
        let args = OpDelete::from_options(&op.info().capability(), opts).unwrap();

        let mut deleter = op.base_service().delete(op.base_context()).unwrap();
        let err = deleter.delete(".", args).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotFound, "{err:?}");
        assert!(!err.is_temporary(), "{err:?}");
        assert!(root.is_dir());
        assert!(op.exists("keep.txt").await.unwrap());
        assert!(op.exists("nested/child.txt").await.unwrap());
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn test_delete_recursive_non_root_curdir_alias_preserves_root() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path().join("root");
        let service = crate::Compfs::default()
            .root(root.to_str().unwrap())
            .build()
            .unwrap();
        let op = Operator::from_parts(OperationContext::default(), Arc::new(service));

        op.write("keep.txt", "keep").await.unwrap();
        op.write("nested/child.txt", "child").await.unwrap();

        for alias in [".\\", ".\\.\\", ".\\.", ".\\/"] {
            let err = op.delete_with(alias).recursive(true).await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::NotFound, "{alias}: {err:?}");
            assert!(!err.is_temporary(), "{alias}: {err:?}");

            let err = op.delete(alias).await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::NotFound, "{alias}: {err:?}");
            assert!(!err.is_temporary(), "{alias}: {err:?}");
        }

        assert!(root.is_dir(), "root directory must be preserved");
        assert_eq!(op.read("keep.txt").await.unwrap().to_bytes(), "keep");
        assert_eq!(
            op.read("nested/child.txt").await.unwrap().to_bytes(),
            "child"
        );
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn test_delete_recursive_junction_unlinks_link_and_preserves_target() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path().join("root");
        let external = temp_dir.path().join("external");
        std::fs::create_dir_all(&external).unwrap();
        std::fs::write(external.join("keep.txt"), b"keep").unwrap();

        let op = Operator::new(crate::Compfs::default().root(root.to_str().unwrap())).unwrap();

        let mk_junction = |link: &std::path::Path, target: &std::path::Path| {
            let status = std::process::Command::new("cmd")
                .args([
                    "/C",
                    "mklink",
                    "/J",
                    link.to_str().unwrap(),
                    target.to_str().unwrap(),
                ])
                .output()
                .unwrap();
            assert!(
                status.status.success(),
                "mklink /J failed: {}",
                String::from_utf8_lossy(&status.stderr)
            );
        };

        for path in ["linkdir", "linkdir/"] {
            let link = root.join("linkdir");
            mk_junction(&link, &external);

            op.delete_with(path).recursive(true).await.unwrap();
            assert_eq!(
                std::fs::symlink_metadata(&link).unwrap_err().kind(),
                std::io::ErrorKind::NotFound,
                "{path} should unlink junction"
            );
            assert_eq!(std::fs::read(external.join("keep.txt")).unwrap(), b"keep");
        }

        // Root recursive delete must also unlink junctions without touching targets.
        mk_junction(&root.join("ext_link"), &external);
        std::fs::create_dir(root.join("dir")).unwrap();
        for i in 0..4 {
            mk_junction(&root.join(format!("link{i}")), &root.join("dir"));
        }
        op.write("file.txt", "hello").await.unwrap();

        op.delete_with("/").recursive(true).await.unwrap();
        assert!(root.is_dir(), "configured root directory must be preserved");
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), 0);
        assert_eq!(std::fs::read(external.join("keep.txt")).unwrap(), b"keep");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_delete_root_recursive_unlinks_dir_symlink_without_touching_target() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path().join("root");
        let external = temp_dir.path().join("external");
        std::fs::create_dir_all(&external).unwrap();
        std::fs::write(external.join("keep.txt"), "keep").unwrap();

        let op = Operator::new(crate::Compfs::default().root(root.to_str().unwrap())).unwrap();
        for path in ["linkdir", "linkdir/"] {
            std::os::unix::fs::symlink(&external, root.join("linkdir")).unwrap();
            op.delete_with(path).recursive(true).await.unwrap();
            assert_eq!(
                std::fs::symlink_metadata(root.join("linkdir"))
                    .unwrap_err()
                    .kind(),
                std::io::ErrorKind::NotFound
            );
            assert!(external.join("keep.txt").exists());
        }

        std::os::unix::fs::symlink(&external, root.join("link")).unwrap();
        std::fs::create_dir(root.join("dir")).unwrap();
        for i in 0..8 {
            std::os::unix::fs::symlink("dir", root.join(format!("link{i}"))).unwrap();
        }
        op.write("file.txt", "hello").await.unwrap();

        op.delete_with("/").recursive(true).await.unwrap();

        assert!(root.is_dir(), "configured root directory must be preserved");
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), 0);
        assert!(
            external.join("keep.txt").exists(),
            "symlink target must remain intact"
        );
    }
}
