# OpenDAL Specifications

Specifications define the portable behavior OpenDAL promises: the observable
contracts that hold across every supporting service. They are living
documents; implementations, API documentation, and behavior tests must remain
consistent with them as OpenDAL evolves. Some promises apply only when the
service advertises the corresponding capability, and an unsupported request
fails with an explicit error. Behavior outside a specification's promises is
outside the portable contract, and callers must not rely on it holding across
services.

Specifications state the contract. Behavior tests under `rust/opendal/tests/behavior`
provide executable conformance coverage for the specified contracts. Public
API documentation explains the observable behavior, capability requirements,
parameter meaning, and relevant errors at the API site, then links to the
specification for the complete cross-operation contract.

Editorial corrections and changes that codify already implemented behavior use
the normal pull request process and include evidence for that behavior. A
substantial contract change requires a design proposal in
[GitHub Discussions (Proposals)](https://github.com/apache/opendal/discussions/categories/proposals)
first. Once consensus is reached, the implementation, behavior tests, API
documentation, and specification updates land together in the same pull request.

## Active specifications

- [Checksums](https://opendal.apache.org/docs/specifications/checksum/) define
  portable write intents, checksum metadata, and read verification.
- [Conditional operations](https://opendal.apache.org/docs/specifications/conditional-operations/)
  define portable predicate, error, and atomicity semantics, including the
  behavior when the file does not exist.
- [List resumption](https://opendal.apache.org/docs/specifications/list-resumption/)
  defines checkpoint lifetime, progress, and replay under concurrent changes.
- [Write resumption](https://opendal.apache.org/docs/specifications/write-resumption/)
  defines binary checkpoints, confirmed offsets and replay after interruption.
- [Metadata](https://opendal.apache.org/docs/specifications/metadata/) defines
  owned metadata, compact construction limits, and result completion semantics.
- [Operator configuration](https://opendal.apache.org/docs/specifications/operator-configuration/)
  defines how URI and map options select and compose services, context providers, and layers.
- [Paths and directories](https://opendal.apache.org/docs/specifications/paths-and-directories/)
  define portable path normalization, directory creation, prefix listing, and recursive deletion semantics.
