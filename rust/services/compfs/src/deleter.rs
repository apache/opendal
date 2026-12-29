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

use super::core::*;
use opendal_core::raw::*;
use opendal_core::*;

pub struct CompfsDeleter {
    core: Arc<CompfsCore>,
}

impl CompfsDeleter {
    pub fn new(core: Arc<CompfsCore>) -> Self {
        Self { core }
    }
}

impl oio::OneShotDelete for CompfsDeleter {
    async fn delete_once(&self, path: String, _: OpDelete) -> Result<()> {
        let is_dir_path = path.ends_with('/');
        let path = self.core.prepare_path(&path)?;
        if path == self.core.root {
            return Ok(());
        }

        let remove_as_dir = {
            #[cfg(windows)]
            let (is_dir, is_symlink, is_dir_entry) = {
                use std::os::windows::fs::{FileTypeExt, MetadataExt};

                // Win32 `FILE_ATTRIBUTE_DIRECTORY`: set on directories, directory
                // symlinks, and NTFS junctions/mount points, all of which must be
                // removed via `remove_dir` (`RemoveDirectoryW`) rather than
                // `remove_file`. We query `std::fs::symlink_metadata` directly
                // because `compio::fs::FileType::from(std::fs::FileType)` drops
                // Windows' `is_symlink_dir()` bit.
                const FILE_ATTRIBUTE_DIRECTORY: u32 = 0x10;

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

            is_dir_entry
        };

        let result = if remove_as_dir {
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

        let op = Operator::new(crate::Compfs::default().root(root.to_str().unwrap()))
            .unwrap()
            .layer(opendal_core::layers::SimulateLayer::default());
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
}
