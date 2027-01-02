# opendal-executor-compio — Compio executor

> Maintained by opendal-contrib outside the Apache Software Foundation. Community releases are not ASF releases, and the Apache OpenDAL PMC does not maintain, endorse, support, or handle security issues for this project.

Runs OpenDAL background tasks and timers on a Compio dispatcher.

- Kind: Extension
- Language: Rust
- Package: crates.io `opendal-executor-compio` 0.60.0
- Installation and quickstart verified with: 0.60.0
- OpenDAL requirement for 0.60.0: opendal-core ^0.60.0
- Maintainer: opendal-contrib
- Repository: https://github.com/opendal-contrib/opendal-compio
- Links: [HTML](https://opendal.apache.org/ecosystem/opendal-executor-compio/), [README](https://github.com/opendal-contrib/opendal-compio/blob/main/executors/compio/README.md), [Package](https://crates.io/crates/opendal-executor-compio), [API docs](https://docs.rs/opendal-executor-compio), [Issues](https://github.com/opendal-contrib/opendal-compio/issues)
- Upstream files: [executors/compio/src/lib.rs](https://github.com/opendal-contrib/opendal-compio/blob/main/executors/compio/src/lib.rs)

Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.

## Installation

Depend on `opendal-executor-compio` alongside `opendal-core` and `compio` (`dispatcher` feature):

**Cargo.toml**

```toml
[dependencies]
compio = { version = "0.19", features = ["dispatcher"] }
opendal-core = "0.60"
opendal-executor-compio = "=0.60.0"
```

## Quickstart

Install `CompioExecutor` on an operator's `OperationContext`:

```rust
use std::sync::Arc;
use compio::dispatcher::Dispatcher;
use opendal_core::{Executor, Operator, services::Memory};
use opendal_executor_compio::CompioExecutor;

fn build_operator() -> std::io::Result<Operator> {
    let dispatcher = Arc::new(Dispatcher::new()?);
    let executor = Executor::with(CompioExecutor::new(dispatcher));
    let op = Operator::new(Memory::default()).expect("memory operator");
    let context = op.context().with_executor(executor);
    Ok(op.with_context(context))
}
```
