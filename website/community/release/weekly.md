---
title: Weekly source releases
sidebar_position: 4
---

# Weekly source releases

The release manager or their delegate selects the source revision and dispatches
`weekly_release.yml`, normally on Thursday. To prepare the current `main` commit, run:

```bash
gh workflow run weekly_release.yml --repo apache/opendal --ref main
```

ATR Trusted Publishing OIDC accepts `push`, `release`, and `workflow_dispatch`
events and rejects `schedule` events, so candidate preparation and ATR
publication are triggered via `workflow_dispatch` rather than GitHub Actions
cron schedules. The workflow prepares a release branch from the selected `main`
commit and calls `release-compose.yml` to build, sign and upload the candidate
to ATR. Preparation creates no version PR and requires no manual merge.

The release manager then follows the [release procedure](release.md) to verify
the candidate and start the vote with automatic resolution and publication
enabled in ATR. Hourly lifecycle synchronization tracks ATR status and notifies
the candidate Discussion once the vote passes; a release manager or committer
then dispatches `release_publish.yml` (or `release_lifecycle.yml`) via
`workflow_dispatch` to finish GitHub publication, announcements, package
distributions, and the version-sync PR.

Starting preparation on Thursday leaves time for a Monday release. The 72-hour
vote period starts when the RM opens the vote, not when preparation starts.
Later vote starts or insufficient votes can delay publication; Monday is a
target, not a forced publication deadline.

## Preparation

Dispatching `weekly_release.yml` prepares a candidate from the selected `main`
commit at dispatch time, even if the branch advances while the run is queued.

Weekly preparation reads the merged PRs between the last published source commit
and the commit selected at dispatch. It validates their optional breaking change declarations,
then calls `update-version --patch` and adds `--breaking <package>` for each
affected package in `dev/src/release/package.rs`. Unmarked PRs require no release
metadata and retain the normal patch policy.

Each package receives at least a patch increment from the latest published final
GitHub Release. For a declared breaking change to a release package, the weekly
plan increments the minor version for `0.x` packages and the major version for
stable `1.x` and later packages. Packages at `0.0.x` follow Cargo's patch
compatibility boundary. Multiple breaking PRs increment a package only once.
Higher configured versions and new package versions are preserved.
A core breaking change does not automatically require an incompatible binding
version. Existing manifest and dependency update code applies the resulting plan.

The candidate commits `.release/plan.json`, containing the baseline, source SHA,
PR declarations and version decisions. Discussions and final release notes read
this snapshot, not live PR descriptions. Resuming downstream jobs keeps the
candidate unchanged; preparing another RC can collect corrected PR declarations.
The next weekly range starts at the published plan's source SHA, independently of
whether the version-sync PR has merged. For older releases without a plan, it
starts at the merge base of the final tag and the commit selected at dispatch.
Draft and prerelease GitHub Releases do not advance the baseline. Preparation stops on missing or ambiguous
PR associations and malformed breaking declarations. For two historical merge
commits, preparation uses archived declarations when GitHub returns no associated
PRs. The exact commits and supporting records are in `dev/scripts/release_impact.py`.

## Declaring breaking changes

Compatible PRs leave the optional **Breaking changes** section empty. Breaking PRs
add the `breaking-changes` label and fill the section in the PR template:

```markdown
# Breaking changes

Affected packages: rust, bindings/java

Migration:
- Replace `old_api()` with `new_api()`.
```

Use comma-separated package names from `dev/src/release/package.rs`. A PR can
name packages in either its base or its proposed inventory. When removing a
package, include its migration instructions in that PR. Later PRs cannot name
it once it is absent from both inventories.

Weekly preparation accepts names from the current inventory and the previous
release's inventory so earlier declarations survive a removal. Only current
packages receive version bumps. Removed packages and the bindings
`bindings/haskell`, `bindings/ocaml`, and `bindings/zig` have no standalone
source archives. Their migration instructions appear in the candidate discussion
and final release notes without changing other packages' versions.

The first Go release in ATR uses the configured Go version `0.2.0`. Subsequent
Go versions follow the same patch and breaking increments as the other release
packages.

Include bindings whose public behavior changes even when their source files do
not. Explain the migration or the available alternatives for removed
functionality.
The **Breaking change declaration** CI check provides feedback on the label,
package names and migration text on PR changes and label/description edits.
Weekly preparation validates declarations before choosing versions. Compatible
PRs need not list packages or declare `none`.

### Rust source package breaking window and SemVer checks

While `rust` in `dev/src/release/package.rs` on `main` stays within the Cargo
compatibility line of the latest published final GitHub Release (for example,
`0.60.0` against baseline `v0.60.0`), `main` is on the patch release track for
Rust source package:

- Both **Breaking change declaration** (`ci_release_impact.yml`) and weekly
  preparation (`weekly_release.yml`) reject `rust` breaking declarations. Other
  packages such as language bindings are not gated by this window and follow
  their own breaking declarations.
- **Core SemVer check** compares changed publishable Rust library crates under
  `rust/` against the PR base commit. It matches Cargo package names across
  revisions, including when a crate moves directories. The check fails on
  reported SemVer violations and reports tool or build errors separately.

To open the next `rust` breaking window, maintainers merge a PR on `main` that
bumps `rust` in `dev/src/release/package.rs` to the next incompatible version (for
example, `0.60.0` to `0.61.0`). The open window allows `rust` breaking declarations.
**Core SemVer check** runs for PRs without a `rust` declaration and asks the author
to declare a breaking change when it detects one. The window closes when a final
GitHub Release brings the baseline onto the same Cargo compatibility line as `main`.

The check covers APIs that `cargo-semver-checks` detects in the selected crates
and feature configurations. The `opendal` facade uses default features and
`blocking`. Removing an optional facade re-export can go undetected even when
its feature is enabled. Review re-exports, feature-dependent API paths, crate
removals and Cargo package renames manually. Reviewers also check for breaks in
behavior, defaults, runtime requirements and non-Rust APIs.

### Revalidate open core breaking PRs

A final GitHub Release updates the baseline for future runs. Earlier green checks
can still appear on open PRs. Keep auto-merge off for declared `rust` breaking PRs
that will remain open when the window closes. As soon as the release closes the
window, the release manager revalidates those PRs before merge.

1. List open PRs targeting `main` with the `breaking-changes` label using
   `gh pr list --repo apache/opendal --base main --label breaking-changes --limit 1000`.
   Find the PRs that list `rust` under **Affected packages**.
2. Using a maintainer's GitHub account, edit each affected PR description to
   record the new final release above the **Breaking changes** section. Preserve
   the declaration. The saved edit starts a fresh **Release impact** run through
   `pull_request: edited`. Rerunning an old workflow attempt reuses its event and
   checkout commit.
3. In the new run, confirm that **Breaking change declaration** logs the current
   PR head, the current `main` base SHA, and the latest final release. Get the
   current base with `gh api repos/apache/opendal/branches/main --jq .commit.sha`.
   If the PR's test merge commit still uses an older base, use **Update branch**
   to bring it up to date and start fresh CI. Resolve merge conflicts if needed.
   Refresh the check if the release advances. The closed window rejects a PR
   that still declares a `rust` break. Before merging, verify that the current PR
   passes **Release impact** after restoring compatibility or opening another
   breaking window.

## Candidate refs

Each attempt commits the version, dependency and changelog updates on
`releases/<version>-rc.N`, for example `releases/0.59.3-rc.1`. It atomically pushes
that branch and its lightweight `v0.59.3-rc.1` tag at the same commit, then passes
the SHA to compose. Compose signs the source archives; the RC tag is unsigned.
Preparation chooses the first unused positive RC number from the fetched tags,
including manual candidates. Retaining RC tags prevents number reuse after branch
cleanup. A conflicting push fails without replacing a tag. Correct preparation
failures before starting another run.

Preparing a new candidate does not cancel an existing vote or replace approved
artifacts. The RM resolves any existing vote or pending publication before starting
another vote. Abandoned branches and ATR drafts can be cleaned up separately.

## Configuration

Before the first candidate using this lifecycle:

- Reuse `GPG_SECRET_KEY` and `SOURCE_SIGNING_FINGERPRINT` for source archives and
  signed final tags. Source signing accepts `workflow_dispatch` events.
- Register `.github/workflows/weekly_release.yml` as an ATR compose caller, along
  with `.github/workflows/release-compose.yml` for direct compose runs.
- Register `.github/workflows/release_lifecycle.yml` and
  `.github/workflows/release_publish.yml` as ATR **finish** callers. Both must be
  dispatched via `workflow_dispatch` when calling ATR OIDC (ATR rejects `schedule`
  events).
- The dispatcher must have an ASF-linked GitHub account with the required OpenDAL
  permissions.
- Existing `NEXUS_STAGE_DEPLOYER_USER` and `NEXUS_STAGE_DEPLOYER_PW` must allow
  promotion of OpenDAL's closed staging repositories, as well as staging uploads.
- Allow GitHub Actions to create pull requests and write the release refs and
  Discussions. Existing package publisher credentials and release environment
  rules continue to apply.

These are external repository/ATR/Nexus settings; merging workflow code does not
configure them. Never publish a release solely to test credentials.

## Builds and preparation notice

After pushing the RC tag, the workflow explicitly dispatches the existing tag
builds, binding checks and documentation workflow against that tag. GitHub does
not trigger downstream push workflows for tags created with `GITHUB_TOKEN`.
These dispatches retain the RC behavior: Java stages to Nexus, Python uses
TestPyPI, NodeJS performs a publish dry run, Ruby and .NET retain artifacts, and
Rust does not publish. Documentation retains RC staging without deploying to
nightlies. Disabled workflows are skipped and recorded in the run summary.
A retry skips workflows already dispatched for the candidate commit;
rerun failed downstream jobs from their own runs.

After ATR upload and dispatch succeed, `Release candidate: <RC>` becomes the
shared release entry point in General Discussions. The opening post records the
exact commit, build links, package versions, migration instructions, and final
announcement draft. The first status reply gives the current ATR revision and
manifest, the check command, and instructions for starting the vote. The RM
independently verifies the candidate before opening voting.

## Vote and community notification

ATR uses the final version, such as `0.60.0`, as the release name. Each Git RC keeps its own tag and commit. After a vote is withdrawn, the next compose replaces the entire draft with the next signed bundle, including signatures and checksums. Compose verifies the paths and digests in ATR's accepted revision and records that revision on the Git RC commit. The project publish location is `{{VERSION}}`, so the approved files land directly under `downloads.apache.org/opendal/0.60.0/`.

For an existing ATR draft registered as `X.Y.Z-rc.N`, continue using its full ATR name. When starting its vote in the ATR web form, set **Publish location** to `X.Y.Z`. To replace an older candidate with a new Git RC, withdraw any active vote first. Once the final-version ATR record exists, the lifecycle follows its revisions for that version.

Use the [official ATR CLI](https://github.com/apache/tooling-releases-client/blob/main/RELEASE-PROCESS.md)
or ATR's browser controls. The latest draft status reply in the candidate
Discussion supplies the ATR release name and revision for these commands.

```bash
atr check status opendal 0.60.0 00004
uv run --python 3.13 --with "apache-trusted-releases @ git+https://github.com/apache/tooling-releases-client" python - <<'PYTHON'
from atrclient import api
from atrclient.models.api import VoteStartArgs

task = api.vote_start(VoteStartArgs(
    project="opendal",
    version="0.60.0",
    revision="00004",
    email_to="dev@opendal.apache.org",
    automatic_resolve_when_finished=True,
    automatic_publish_when_resolved=True,
    notify_when_finished=True,
)).task
print(task.model_dump_json(indent=2))
assert task.task_args["automatic_resolve_when_finished"] is True
assert task.task_args["automatic_publish_when_resolved"] is True
PYTHON
```

This runs the official ATR Python client with the same authentication configuration
as `atr`, and checks both automation flags in the returned task. The dedicated
`atr vote start --auto-publish` command only enables publication, not resolution;
the generic `atr api post` command sends strings instead of the required booleans.
If a flag check fails, inspect the task in ATR; do not repeat the start command.
To read the task again, use `atr api get /task/get/TASK_ID`, replacing `TASK_ID`
with the returned task ID. Do not repeat the start command on an active vote.

At the scheduled vote end, ATR checks its Trusted Vote ballots and automatically
resolves a passing vote, then publishes the approved source files. If the vote
does not pass at that check, ATR leaves it unresolved for manual follow-up. Later
ballots do not guarantee another automatic attempt. End notifications are enabled
so the release manager can follow up. GitHub and email discussion replies do not
count as ATR Trusted Vote ballots; follow ATR's instructions to cast a ballot.

For manual recovery, inspect the tally and resolve according to the result:

```bash
atr vote tabulate opendal 0.60.0
atr vote resolve opendal 0.60.0 passed
```

Use ATR's browser controls to cancel a vote or inspect the tally if the CLI is
unavailable. Agents use the same CLI after the RM authorizes the voting action;
credentials belong in the CLI's hidden prompt. The CLI is an interactive RM tool;
CI reads ATR's JSON API and uses its trusted-publisher announcement endpoint.

`release_lifecycle.yml` runs hourly at minute 17 (GitHub can delay scheduled runs)
to synchronize read-only ATR status into the candidate Discussion. A draft status
reply gives the manifest and commands for the current revision. For drafts staged
under the final version, sync matches the revision to the Git RC and commit using
the manifest recorded by compose. When voting opens, the reply for that round
gives the locked revision, the tally command, and participation instructions. A
passing vote produces a publication reminder. Unchanged status does not generate
another comment. ATR rejects OIDC tokens from scheduled runs. Dispatch
`release_lifecycle.yml` or `release_publish.yml` manually via `workflow_dispatch`
to run publication with a committer's OIDC identity.

```bash
gh workflow run release_lifecycle.yml --repo apache/opendal --ref main
```

GitHub synchronization never starts or resolves a vote; ATR owns those actions.
A failed or cancelled vote cannot trigger publication. Existing votes retain
their original settings: changing the command for future candidates does not
enable automatic resolution on a vote that has already started.

## Recovering an existing candidate

Inspect the weekly run's revision and jobs before assuming automatic dispatch is
available. Workflow changes must be present in the revision used by the run;
merging a fix does not backfill older candidates. List runs for the existing tag
without filtering to `push`, since automatic dispatch produces
`workflow_dispatch` events:

```bash
gh run list --repo apache/opendal --branch "v${release_candidate_version}" \
  --limit 100 --json name,event,headSha,status,conclusion,databaseId,url
```

Check each run's head SHA against the candidate commit. Rerun failed downstream
jobs from their existing runs. If a workflow has no run, dispatch it against the
same RC tag. For example, to recover a missing Python release build:

```bash
gh workflow run release_python.yml --repo apache/opendal \
  --ref "v${release_candidate_version}"
```

This RC path publishes to TestPyPI. Read the selected workflow at the RC tag
before dispatching: it must support `workflow_dispatch` there, not only on main.
Use the workflow list and inputs in the weekly `builds` job as the maintained
reference for other missing builds. In particular, NodeJS uses
`nodejs-publish=false` and `nodejs-publish-dry-run=false` (the RC tag enables its
dry run), and Docs uses the RC tag as `release_version` with
`deploy-nightlies=false`. An old tag without a required
input or dispatch trigger needs a separate recovery decision; do not move it.

A successful dispatch only confirms acceptance. Find the resulting run and follow
it to completion. A candidate notice does not replace checking all required
builds, registry staging and ATR checks.

For an ATR compose 401, check the trigger event, allowed caller and initiating
actor. ATR requires a fresh run for OIDC. To stage an existing candidate, use
the [manual compose procedure](ci-signing-proposal.md) on its retained RC branch
with the same candidate SHA and RC name. A new weekly dispatch prepares a
new candidate.

## After the vote passes

For new `releases/<version>-rc.N` candidates, dispatch `release_publish.yml` (or
`release_lifecycle.yml`) via `workflow_dispatch` once ATR reports a resolved
passing vote. It:

1. Matches the vote's locked revision and its full file manifest to the compose status on the Git RC commit. The RC branch and tag must point to that commit. Creates the retained `releases/<version>` branch and signed `v<version>` tag there, or verifies existing final refs on a retry.
2. Creates the GitHub Release and asks ATR to send the announcement to
   `announce@apache.org`. ATR checks source publication and download propagation.
   Posts the reviewed announcement in GitHub Announcements, which the repository
   mirrors to dev@opendal.apache.org.
   When the new GitHub Release closes a Rust source package breaking window, the release
   manager [revalidates open breaking PRs](#revalidate-open-core-breaking-prs).
3. Opens a draft version-sync PR from the latest main. `update-version --baseline
   v<version> --sync` takes the higher of main and released versions per package,
   preserves new packages and development changes, and regenerates dependencies,
   lockfiles and the changelog entry. Review and merge complete the sync; the
   workflow does not merge the release branch or auto-merge the PR. Because
   `GITHUB_TOKEN` does not trigger PR CI, a maintainer closes and reopens the
   reviewed PR (or pushes an update) to start checks.
4. Independently follows optional language distributions: dispatches existing
   Rust, Python, Node.js, Ruby, .NET, Dart and Docs workflows at the final tag,
   skipping disabled workflows, and promotes the approved Java Nexus staging
   repository. When the voted inventory includes Go, dispatches
   `release_go_publish.yml` after ATR reaches `release`. It publishes one frozen
   five-target bundle on the final core release. The lifecycle verifies the ASF
   origin and checks companion module sums through direct discovery and the
   public Go proxy with `sum.golang.org` enabled. It pushes a signed Go module
   tag at the voted commit or verifies an existing tag's target and signature.
   Once the public proxy serves the root module, the lifecycle checks `LICENSE`
   and `NOTICE` in its zip and runs a fresh Go consumer. The ASF release,
   announcement and version-sync PR can proceed independently.
5. Reports optional distribution progress in the candidate Discussion. Retains
   RC branches while distribution needs follow-up so the release manager can
   resume publication for the approved candidate. Once complete, removes same-version RC branches; each deletion requires
   its RC tag to retain the commit. The approved branch is deleted last so partial
   cleanup remains discoverable. Final branch, final tag and RC tags stay.

A publication run can finish while downstream packages are still building. Check
the candidate Discussion and downstream runs, recover any failed package jobs,
then dispatch publication again for the same RC to verify distribution and
complete cleanup.

```bash
gh workflow run release_publish.yml --repo apache/opendal --ref main \
  -f rc=0.59.3-rc.1
```

If the version-sync PR was closed without merging, reopen it before resuming.
If pushing its branch succeeded but PR creation failed, the retry reuses that
branch. A successful publication run can still mean it is waiting for packages;
inspect the candidate Discussion and downstream results for completion. For Go,
official workflow success and registry verification both precede branch cleanup.
If the Go upload fails, rerun failed jobs on the original publication run to reuse
the frozen bundle and signatures. An existing asset with a different SHA-256
requires investigation before retry.

This lifecycle discovers only the new branch namespace. Existing
`release-candidates/weekly-*` candidates, including 0.59.2, retain
the [manual official-release procedure](release.md#official-release). Do not rename
or migrate them to opt into automation. Source archives remain the approved ATR
revision throughout; the manual SVN procedure applies only to SVN-staged sources.
