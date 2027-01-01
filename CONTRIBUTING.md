# Contributing

First, thank you for contributing to OpenDAL! The goal of this document is to provide everything you need to start contributing to OpenDAL. The following TOC is sorted progressively, starting with the basics and expanding into more specifics.

- [Contributing](#contributing)
  - [Where Your Help Matters Most](#where-your-help-matters-most)
  - [Your First Contribution](#your-first-contribution)
  - [AI-Assisted Contributions](#ai-assisted-contributions)
    - [Accountability and Agent Participation](#accountability-and-agent-participation)
    - [AI Usage Statement](#ai-usage-statement)
    - [Bug Reports](#bug-reports)
    - [Code Changes](#code-changes)
    - [AI-Assisted Maintenance](#ai-assisted-maintenance)
  - [Workflow](#workflow)
    - [Design Proposals](#design-proposals)
    - [Git Branches](#git-branches)
    - [GitHub Pull Requests](#github-pull-requests)
      - [Title](#title)
      - [Breaking Changes](#breaking-changes)
      - [Reviews \& Approvals](#reviews--approvals)
      - [Merge Style](#merge-style)
    - [CI](#ci)
  - [Setup](#setup)
    - [Using a dev container environment](#using-a-dev-container-environment)
    - [Bring your own toolbox](#bring-your-own-toolbox)
  - [Code of Conduct](#code-of-conduct)

## Where Your Help Matters Most

Coding agents make wording tweaks, example edits, and isolated test additions
cheap to produce, while every pull request still requires maintainer attention
to review. What remains scarce—and helps OpenDAL most—is work grounded in real
use:

1. **Put OpenDAL to work in something you actually run, then report back.** You
   do not need a large production cluster: try replacing an existing storage SDK
   (such as `boto3`, AWS SDK, or local file I/O) in a tool, pipeline, or agent
   workflow you use against a real storage backend, then
   [share what happened in Discussions](https://github.com/apache/opendal/discussions/new?category=show-and-tell).
   Tell us the binding and service you used, what broke or surprised you, where
   the API felt awkward, and any numbers you observed. Reports explaining why
   you hit friction or walked away are just as valuable as success stories.

   For deeper production stories—covering architecture, I/O patterns, trade-offs,
   and lessons learned—open a pull request to publish a `use-case` post under
   `website/blog/` (see [ScopeDB on OpenDAL](https://opendal.apache.org/blog/2026/11/11/scopedb-on-opendal/)
   as an example; keep posts technical and grounded in real deployment rather than
   promotional copy). Set `tags: [use-case]` in the front matter and avoid
   generic tutorials.

2. **Build, verify, and fix real gaps.** File an actionable
   [Issue](https://github.com/apache/opendal/issues/new/choose) for reproducible
   bugs or concrete feature gaps you hit against a real backend, or pick up an
   existing issue or open
   [Proposal](https://github.com/apache/opendal/discussions/categories/proposals).
   Every binding and service benefits from contributors who actually build and
   exercise it end-to-end against real storage—not just in-memory unit tests.
3. **Fix docs and examples you actually hit.** If a guide is broken or misled
   you while building something, please fix it—and group related fixes into one
   focused PR rather than scanning the repository for a stream of tiny wording,
   example, or test-assertion PRs.

To see how contributors build long-term trust in the community, read
[Becoming a Committer](https://opendal.apache.org/community/committers/becoming-a-committer).

## Your First Contribution

1. Start with a problem you encountered using OpenDAL or an [existing issue](https://github.com/apache/opendal/issues) that describes a real use case. [Open an issue](https://github.com/apache/opendal/issues/new/choose) for a reproducible bug or concrete feature gap if none exists.
1. Read [DESIGN.md](DESIGN.md) to align with OpenDAL's architectural boundaries and API design principles.
1. [Fork the OpenDAL repository](https://github.com/apache/opendal/fork) in your own GitHub account.
1. [Create a new Git branch](https://help.github.com/en/github/collaborating-with-issues-and-pull-requests/creating-and-deleting-branches-within-your-repository).
1. Make your changes.
1. [Submit the branch as a pull request](https://help.github.com/en/github/collaborating-with-issues-and-pull-requests/creating-a-pull-request-from-a-fork) to the main OpenDAL repo. An OpenDAL team member should comment and/or review your pull request within a few days. Although, depending on the circumstances, it may take longer.

## AI-Assisted Contributions

Attention is the scarcest resource in an open source community. We appreciate
everyone who gives their attention to OpenDAL, and we ask contributors to
protect the attention of others. These standards apply to every contribution,
whether authored by a human or an AI agent; AI assistance does not lower them.

### Accountability and Agent Participation

OpenDAL welcomes AI-assisted contributions and authorized AI agents
participating in Issues, Pull Requests, Discussions, and code reviews, as long
as every submission has clear human accountability and meets our evidence and
quality standards.

- **Accountable human owner:** Every AI-assisted submission or agent
  interaction must have an identifiable human contributor or maintainer who
  owns its accuracy, licensing compliance, and follow-through. When an agent
  gets stuck, makes unsupported claims, or reaches a design disagreement, the
  accountable human must step in.
- **Transparent AI attribution:** Clearly identify AI-authored comments,
  triage notes, and reviews as AI-generated, including when posted under a
  contributor's or committer's personal GitHub account. Pull requests must
  disclose material AI involvement in the AI Usage Statement below.
- **Verified, high-signal communication:** Do not paste unverified LLM output,
  filler, or repetitive summaries into project conversations. Verify claims
  against the codebase and tests before posting, add concrete technical
  evidence when replying, and stop rather than looping on unresolved
  disagreements.

The accountable human contributor or maintainer, not the AI tool, remains
responsible for the accuracy, relevance, license compliance, and quality of
every submission.

### AI Usage Statement

If AI materially assisted or authored a Pull Request, include the following in
its AI Usage Statement:

- **Harness:** The application or agent framework used to run the model.
- **Model:** The model name or identifier shown by the harness, including its
  version when available.
- **Effort:** The reasoning effort setting used, as named by the harness.
- **Role:** How AI contributed, and any assumptions or unknowns that affect
  review.

List each harness, model, and effort combination that materially contributed.
Keep the statement brief and omit routine command output or information already
provided elsewhere. If AI did not materially assist the PR, write `None`.

### Bug Reports

OpenDAL welcomes the use of AI tools to analyze source code and find bugs. A
source-code hypothesis is not sufficient evidence for a bug report.

- Reproduce the reported behavior against the affected component. For a
  service-specific bug, reproduce it against the actual service being reported.
  A mock server, emulator, or source-code analysis alone does not establish a
  bug in the service.
- Provide the OpenDAL version or commit, the service or component, relevant
  sanitized configuration, minimal reproduction steps, the actual result, and
  the expected result.
- Submit an unverified hypothesis as a
  [Discussion](https://github.com/apache/opendal/discussions) or question, not as
  a confirmed bug.

Do not publish credentials or other sensitive data. Report security concerns
through the process described in [Security](website/community/security.md).

### Code Changes

OpenDAL welcomes AI-assisted bug fixes and feature implementations that solve a
demonstrated problem or meet a concrete use case.

- Link the change to an Issue that establishes the problem or requirement.
- Keep [Node.js behavior tests](bindings/nodejs/CONTRIBUTING.md#test) portable. Use Vitest capability gates, keep local and service-specific tests separate, and run `just lint`.
- Keep `rust/opendal/tests/behavior/` portable: gate cases on `Capability` / `Hints` (not service schemes), never silently return `Ok(())` to skip, and place service-specific regressions in `rust/services/<service>/tests/`.
- Keep [Java behavior tests](bindings/java/CONTRIBUTING.md#run-behavior-tests) portable. Use JUnit assumptions, keep service regressions separate, and run `just lint`.
- Keep [C behavior cases](bindings/c/tests/README.md#setup-skips) portable and report setup and capability skips through the runner.
- Follow the same portability rules in [Python binding tests](bindings/python/CONTRIBUTING.md#running-tests) and [C++ behavior tests](bindings/cpp/CONTRIBUTING.md#test). Run `just lint` before submitting changes. Remove obsolete exceptions from `dev/lint/allowlists/` when migrating cases.
- Apply the same rules to [Go binding tests](bindings/go/CONTRIBUTING.md#behavior-tests). Report unmet prerequisites with Go test skips and keep local binding checks independent of the selected service.
- Keep [Ruby service tests](bindings/ruby/CONTRIBUTING.md#service-tests) portable. Only the harness reads setup configuration.
- Apply these rules to [.NET behavior tests](bindings/dotnet/README.md#behavior-tests). Keep binding-only checks in ordinary tests with explicit local operators.
- Verify a bug before fixing it, and add tests that demonstrate the failure and
  protect the intended behavior when practical.
- Explain the user-facing, correctness, or maintenance value of the change,
  including who hits the scenario in practice. Maintainers may decline changes
  that add core or stack-wide complexity for rare or synthetic edge
  combinations, or ask to simplify them, even when tests pass.
- Keep changes focused on the stated goal; avoid unrelated refactors,
  formatting churn, speculative abstractions, or new mechanisms added to mask
  an existing design flaw.
- Report only checks and tests that actually ran, and do not weaken or delete
  existing tests or assertions to make CI pass.
- Avoid opening multiple concurrent speculative or low-effort pull requests;
  address review feedback on existing submissions first.

OpenDAL does not accept speculative fixes for unverified bugs or mechanical
refactors without an agreed technical goal. Maintainers may close submissions
without a detailed technical review when they lack real reproduction or
evidence, misrepresent validation, duplicate existing work, expand scope
without consensus, fail to converge after feedback, or lack an accountable
human owner when human follow-up is required.

### AI-Assisted Maintenance

OpenDAL maintainers also use AI agents to help maintain the project, including
issue triage, initial pull request screening, code review, reproduction
assistance, release checks, and routine maintenance changes.

- **Attribution:** Maintenance agents may post through a dedicated bot account
  or under a committer's personal GitHub account with a clear AI label so
  contributors can distinguish automated analysis from a maintainer's human
  judgment or a formal PMC decision.
- **Committer and PMC authority:** Human OpenDAL committers and the PMC set
  project direction and remain accountable for it. See
  [Reviews & Approvals](#reviews--approvals) for the limits on delegation.
- **Proportional review:** AI review applies the same real-usage and
  maintenance-cost standard, prioritizing concrete defects and real workloads
  over speculative edge hardening.
- **Human escalation:** Automated triage and review can be wrong. If an AI
  maintenance agent misclassifies or closes an Issue or Pull Request, reply
  with concrete technical evidence and request review from a human maintainer.

## Workflow

### Design Proposals

OpenDAL keeps only living documentation in `main` (`DESIGN.md`, `rust/core/src/docs/specs/`, API docs, and tests). Substantial design changes go through [GitHub Discussions (Proposals)](https://github.com/apache/opendal/discussions/categories/proposals) rather than committing standalone RFC files to the repository. Every Discussion mirrors automatically to `dev@opendal.apache.org`.

A Proposal Discussion is a decision-making thread for converging on direction before writing code—not a living document or a long-term task tracker. Keep a Proposal **Open** only while its direction is still undecided or awaiting community input, and close it once settled.

- **When to open a proposal:** Open one when the direction itself is still open and needs consensus before anyone writes the implementation: new or changed `DESIGN.md` invariants or `rust/core/src/docs/specs/` portable contracts, new services or core dependencies, concurrency or consistency semantics, security boundaries, or a public API design with real alternatives.
- **When a pull request is enough:** Changes whose direction is already clear go straight to a pull request, including breaking ones: removing deprecated, unused, or accidentally public items, narrowing visibility, and API or behavior changes a committer has agreed to on the issue. Declare them as described in [Breaking Changes](#breaking-changes); the pull request is where they are reviewed. Routine bug fixes, single-service protocol fixes, and contract-preserving refactors also go through normal Issues and Pull Requests. A committer may ask for a proposal on any pull request whose direction turns out to be contested.
- **What to include:** Keep proposals concise and contract-first:
  1. **Problem & Evidence:** Concrete user need, expected usage breadth and depth, linked issue or real-service reproduction, and the real cost of doing nothing or keeping a simpler rule.
  2. **Living Truth Diff:** Exact changes proposed for `DESIGN.md` or `rust/core/src/docs/specs/` (attaching a draft PR with the living-doc diff, API signatures, or behavior-test outline is encouraged).
  3. **Alternatives & Trade-offs:** Key rejected options and why.
  4. **Compatibility & Migration:** Impact on Rust callers, services, layers, and language bindings.
  5. **Verification Plan:** How conformance will be proved.
- **Consensus:** Build consensus under human committer and PMC authority (see [Reviews & Approvals](#reviews--approvals)). Standard proposals follow Apache lazy consensus: allow at least **72 hours** of open discussion; with committer support and no unresolved objections, the proposal is accepted. Leave a longer window (typically **7 days**) for broad architectural, governance, or component retirement proposals, and start a formal `[VOTE]` on `dev@opendal.apache.org` when consensus does not converge. Silence does not imply someone will implement the work—if an open or accepted proposal stalls without an owner, a committer may close it as declined; anyone ready to drive it later can reopen or start a new proposal.
- **Landing and closing:** Land the implementation, behavior tests, living documentation updates (`DESIGN.md` and `rust/core/src/docs/specs/`), and `rust/core/src/docs/upgrade.md` entry (when breaking) together in the implementation pull request, without adding a static proposal file to `main`.
  - **Small or single-phase proposals (1–2 PRs):** Close the Proposal Discussion when the implementation PR merges.
  - **Multi-phase proposals (spanning multiple PRs or bindings):** Once consensus is reached, open or link a GitHub Tracking Issue for the task breakdown and close the Proposal Discussion so ongoing progress lives in Issues rather than an indefinitely open Discussion.
- **Recording the outcome:** Distinguish outcomes using GitHub Discussions' native close reason plus a one-line closing comment—do not add separate proposal status labels:
  - **Implemented** — Close as **Resolved**: `Implemented in #<PR>.`
  - **Accepted for multi-phase work** — Close as **Resolved**: `Accepted; implementation tracked in #<Issue>.`
  - **Declined or abandoned** — Close as **Outdated**: `Declined: <brief reason>.`
  - **Superseded** — Close as **Outdated**: `Superseded by #<PR or Discussion>.`
  - **Duplicate** — Close as **Duplicate**: `Duplicate of #<Discussion>.`

### Git Branches

*All* changes must be made in a branch and submitted as [pull requests](#github-pull-requests). OpenDAL does not adopt any type of branch naming style, but please use something descriptive of your changes.

### GitHub Pull Requests

Once your changes are ready you must submit your branch as a [pull request](https://github.com/apache/opendal/pulls).

#### Title

The pull request title must follow the format outlined in the [conventional commits spec](https://www.conventionalcommits.org). [Conventional commits](https://www.conventionalcommits.org) is a standardized format for commit messages. OpenDAL only requires this format for commits on the `main` branch. And because OpenDAL squashes commits before merging branches, this means that only the pull request title must conform to this format.

The following are all good examples of pull request titles:

```text
feat(services/gcs): Add start-after support for list
docs: add hdfs classpath related troubleshoot
ci: Mark job as skipped if owner is not apache
fix(services/s3): Ignore prefix if it's empty
refactor: Polish the implementation of webhdfs
```

#### Breaking Changes

OpenDAL checks breaking change declarations and Rust API compatibility in CI (`.github/workflows/ci_release_impact.yml`).

- **Declaring a breaking change:** Leave the `# Breaking changes` section of the PR template empty for compatible changes. For an incompatible change, add the `breaking-changes` label and fill in `# Breaking changes` with `Affected packages:` (comma-separated package names from `dev/release.toml` in the PR or its base, plus `bindings/haskell`, `bindings/ocaml`, and `bindings/zig` when applicable) and `Migration:` instructions. For Rust breaking changes, also update `rust/core/src/docs/upgrade.md`.
- **Rust breaking window and SemVer checks:** While `rust` in `dev/release.toml` on `main` stays on the same Cargo compatibility line as the latest final GitHub Release (for example, `0.60.0` against `v0.60.0`), `main` is on the patch release track: CI rejects `rust` breaking declarations and runs `cargo-semver-checks` against changed publishable Rust library crates. Keep changes backwards-compatible or defer them to [the pending breaking changes tracking issue](https://github.com/apache/opendal/issues/9753). Language bindings are not gated by this window.
- **Opening and closing the window:** Maintainers open the next Rust breaking window by merging a PR on `main` that bumps `rust` in `dev/release.toml` to the next incompatible version (for example, `0.60.0` to `0.61.0`). While the window is open, PRs may declare `rust` breaking changes; PRs without a `rust` declaration still run `cargo-semver-checks` to catch undeclared API breaks. Publishing the next final GitHub Release closes the window automatically.

See [Weekly source releases](website/community/release/weekly.md#declaring-breaking-changes) for the full declaration rules, SemVer check coverage, and release-manager revalidation steps.

#### Reviews & Approvals

Human OpenDAL committers and the PMC set project direction and remain
accountable for it. Before merging changes involving public APIs, portable
specifications, project architecture, breaking changes, new services or
dependencies, concurrency or consistency semantics, security boundaries,
vulnerability classifications, or release decisions, obtain a decision from
the responsible human committer or the PMC.

Within established project direction, a committer may explicitly delegate
routine review, approval, and merge to an AI agent acting from the committer's
account. The committer remains accountable for each approval and merge made
under their account.

Every pull request requires approval from a committer's account. Before merge,
obtain at least one independent review of the exact head commit, address
substantive review findings, and confirm that required CI checks pass on that
commit.

Label agent-authored reviews and comments as AI-generated. Agents must never
declare PMC consensus, cast Apache release votes, or issue official security
decisions.

#### Merge Style

All pull requests are squash merged.
We generally discourage large pull requests that are over 300–500 lines of diff.
If you would like to propose a change that is larger, we suggest
coming onto our [Discussions](https://github.com/apache/opendal/discussions) and discussing it with us.
This way we can talk through the solution and discuss if a change that large is even needed!
This will produce a quicker response to the change and likely produce code that aligns better with our process.

### CI

OpenDAL runs CI with GitHub Actions workflows defined in `.github/workflows`. Because `apache/opendal` shares ASF GitHub Actions runner capacity across Apache projects, OpenDAL separates iterative branch checks from final pre-merge verification:

- **Run iterative checks in your fork (`Fork CI`):** Enable GitHub Actions in your fork of OpenDAL. Pushing to any branch other than `main` (or triggering `Fork CI` manually via `workflow_dispatch`) runs only the workflows matching your branch's changed files against `main`, using your fork's runner quota instead of queuing on ASF runners.
- **Draft pull requests stay lightweight:** Opening or updating a draft pull request on `apache/opendal` runs lightweight static checks (`Check`, `ASF Allowlist Check`, and breaking-change declaration checks) while skipping heavy compilation, binding, and behavior-test workflows.
- **Ready pull requests run full upstream verification:** Marking a pull request ready for review automatically runs all applicable workflows on `apache/opendal` against the merge commit. Binding CI runs for changes to the binding, its workflow, or relevant code generators. Web CI watches only `bindings/web/**` and its workflow because Web does not use the Rust generators. `Nightly Tier A` tests all bindings against `main`.

When iterating frequently or working with a coding agent, develop on a branch in your fork (or open a draft PR) until `Fork CI` passes, then mark the pull request ready for review.

## Setup

For small or first-time contributions, we recommend the dev container method. Prefer to do it yourself? That's fine too!

### Using a dev container environment

OpenDAL provides a pre-configured [dev container](https://containers.dev/)
that could be used in [GitHub Codespaces](https://github.com/features/codespaces),
[VSCode](https://code.visualstudio.com/), [JetBrains](https://www.jetbrains.com/remote-development/gateway/),
[JupyterLab](https://jupyterlab.readthedocs.io/en/stable/).
Please pick up your favourite runtime environment.

The fastest way is:

[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/apache/opendal?quickstart=1&machine=standardLinux32gb)

### Bring your own toolbox

OpenDAL is primarily a Rust project. To build OpenDAL, you will need to set up Rust development first. We highly recommend using [rustup](https://rustup.rs/) for the setup process.

For Linux or macOS, use the following command:

```shell
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
```

For Windows, download `rustup-init.exe` from [here](https://win.rustup.rs/x86_64) instead.

Rustup will read OpenDAL's `rust-toolchain.toml` and set up everything else automatically. To ensure that everything works correctly, run `cargo version` under OpenDAL's root directory:

```shell
$ cargo version
cargo 1.95.0 (stable)
```

Some components may require specific setup steps. Please refer to their respective `CONTRIBUTING` documentation for more details.

- [Core](rust/CONTRIBUTING.md)
- [Node.js Binding](bindings/nodejs/CONTRIBUTING.md)
- [Python Binding](bindings/python/CONTRIBUTING.md)
- [Java Binding](bindings/java/CONTRIBUTING.md#build)

## Code of Conduct

We expect all community members to follow our [Code of Conduct](https://www.apache.org/foundation/policies/conduct.html).
