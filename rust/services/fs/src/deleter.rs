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

#[cfg(windows)]
use std::os::windows::fs::FileTypeExt;
use std::path::Path;
use std::sync::Arc;

use super::core::*;
use opendal_core::raw::*;
use opendal_core::*;

pub struct FsDeleter {
    core: Arc<FsCore>,
}

impl FsDeleter {
    pub fn new(core: Arc<FsCore>) -> Self {
        Self { core }
    }

    async fn remove_entry(
        path: &Path,
        file_type: std::fs::FileType,
        recursive: bool,
    ) -> Result<()> {
        let is_dir = file_type.is_dir();

        #[cfg(windows)]
        let remove_as_dir = is_dir || file_type.is_symlink_dir();
        #[cfg(not(windows))]
        let remove_as_dir = is_dir;

        let result = if is_dir && recursive {
            tokio::fs::remove_dir_all(path).await
        } else if remove_as_dir {
            tokio::fs::remove_dir(path).await
        } else {
            tokio::fs::remove_file(path).await
        };
        match result {
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            result => result.map_err(new_std_io_error),
        }
    }

    async fn clear_root(&self) -> Result<()> {
        let mut entries = match tokio::fs::read_dir(&self.core.root).await {
            Ok(entries) => entries,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(new_std_io_error(err)),
        };

        while let Some(entry) = entries.next_entry().await.map_err(new_std_io_error)? {
            let file_type = match entry.file_type().await {
                Ok(file_type) => file_type,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => return Err(new_std_io_error(err)),
            };
            Self::remove_entry(&entry.path(), file_type, true).await?;
        }

        Ok(())
    }
}

impl oio::OneShotDelete for FsDeleter {
    async fn delete_once(&self, path: String, args: OpDelete) -> Result<()> {
        let p = self.core.root_join(&path)?;

        if p == self.core.root {
            if !args.recursive() {
                return Ok(());
            }

            return self.clear_root().await;
        }

        let file_type = match tokio::fs::symlink_metadata(&p).await {
            Ok(meta) => meta.file_type(),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                #[cfg(windows)]
                if has_file_ancestor(&p).await {
                    return Err(
                        Error::new(ErrorKind::NotADirectory, "parent is not a directory")
                            .set_source(err),
                    );
                }
                return Ok(());
            }
            Err(err) => return Err(new_std_io_error(err)),
        };
        let is_dir = file_type.is_dir();

        // confined_join strips the trailing slash. Check the directory path
        // against the target, then remove the entry identified by symlink_metadata.
        if path.ends_with('/') && !is_dir {
            let target_is_dir = if file_type.is_symlink() {
                match tokio::fs::metadata(&p).await {
                    Ok(target) => target.is_dir(),
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
                    Err(err) => return Err(new_std_io_error(err)),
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

        Self::remove_entry(&p, file_type, args.recursive()).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_delete_missing_entry_is_a_no_op() {
        let temp_dir = tempfile::tempdir().unwrap();
        let op =
            Operator::new(crate::Fs::default().root(temp_dir.path().to_str().unwrap())).unwrap();

        op.delete("missing").await.unwrap();
        op.delete("missing/").await.unwrap();
    }

    #[tokio::test]
    async fn test_delete_file_through_directory_path_is_rejected() {
        use opendal_core::Operator;

        let temp_dir = tempfile::TempDir::new().unwrap();
        let root = temp_dir.path();

        let op = Operator::new(crate::Fs::default().root(root.to_str().unwrap())).unwrap();

        op.write("f.txt", "x").await.unwrap();
        let err = op.delete("f.txt/").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotADirectory);
        // The file must survive: a directory path must never remove a file.
        assert!(op.stat("f.txt").await.is_ok());

        for child in ["f.txt/child", "f.txt/a/b"] {
            let err = op.delete(child).await.unwrap_err();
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
        op.delete("missing/child").await.unwrap();
        assert!(op.stat("f.txt").await.is_ok());

        // Directory deletes keep working.
        op.create_dir("d/").await.unwrap();
        op.delete("d/").await.unwrap();
        assert!(op.stat("d/").await.is_err());
    }

    #[tokio::test]
    async fn test_delete_root_nonrecursive_preserves_empty_and_populated_root() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path().join("root");
        let sibling = temp_dir.path().join("sibling.txt");
        std::fs::write(&sibling, "keep").unwrap();

        let op = Operator::new(crate::Fs::default().root(root.to_str().unwrap())).unwrap();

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

        let op = Operator::new(crate::Fs::default().root(root.to_str().unwrap())).unwrap();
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

    #[cfg(unix)]
    #[tokio::test]
    async fn test_delete_root_recursive_unlinks_dir_symlink_without_touching_target() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path().join("root");
        let external = temp_dir.path().join("external");
        std::fs::create_dir_all(&external).unwrap();
        std::fs::write(external.join("keep.txt"), "keep").unwrap();

        let op = Operator::new(crate::Fs::default().root(root.to_str().unwrap())).unwrap();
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
