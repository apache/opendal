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

use crate::{find_command, workspace_dir};
use anyhow::{Context, bail};
use semver::Version;

pub(super) fn final_release_tag(baseline: Option<&str>) -> anyhow::Result<String> {
    let tag = match baseline {
        Some(tag) => tag.to_owned(),
        None => latest_final_release_tag()?,
    };
    let version = Version::parse(tag.strip_prefix('v').unwrap_or(&tag))
        .with_context(|| format!("release tag {tag} is not a semantic version"))?;
    anyhow::ensure!(
        version.pre.is_empty() && version.build.is_empty(),
        "baseline must be a final release"
    );
    Ok(tag)
}

fn latest_final_release_tag() -> anyhow::Result<String> {
    let mut cmd = find_command("git", workspace_dir());
    cmd.args([
        "describe",
        "--tags",
        "--abbrev=0",
        "--match",
        "v[0-9]*",
        "--exclude",
        "*-*",
        "HEAD",
    ]);
    let output = cmd
        .output()
        .context("failed to find the latest final release tag")?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!(
            "failed to find the latest final release tag; fetch the repository tags before running update-version: {}",
            stderr.trim()
        );
    }

    let tag = String::from_utf8(output.stdout)
        .context("latest final release tag is not valid UTF-8")?
        .trim()
        .to_string();
    Ok(tag)
}

pub(super) fn next_incompatible_version(version: &Version) -> Version {
    if version.major != 0 {
        Version::new(version.major + 1, 0, 0)
    } else if version.minor != 0 {
        Version::new(0, version.minor + 1, 0)
    } else {
        Version::new(0, 0, version.patch + 1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn version(value: &str) -> Version {
        Version::parse(value).unwrap()
    }

    #[test]
    fn next_incompatible_version_follows_cargo_compatibility() {
        assert_eq!(
            next_incompatible_version(&version("0.58.1")),
            version("0.59.0")
        );
        assert_eq!(
            next_incompatible_version(&version("0.0.1")),
            version("0.0.2")
        );
        assert_eq!(
            next_incompatible_version(&version("1.2.3")),
            version("2.0.0")
        );
    }
}
