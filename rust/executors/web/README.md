# Apache OpenDAL™ Web Executor

`opendal-executor-web` runs OpenDAL background tasks and timers on the
JavaScript event loop. It supports the `wasm32-unknown-unknown` target and does
not require a Tokio runtime.

## Use the Web executor with an operator

Add `opendal-executor-web` alongside `opendal` or `opendal-core`. Pass
`WebExecutor` to `Executor::with` when configuring an operator's
`OperationContext`. The example uses `opendal-core` for the core types. The
`opendal` facade also exports those types.

```rust
use opendal_core::{Executor, Operator, services::Memory};
use opendal_executor_web::WebExecutor;

let op = Operator::new(Memory::default()).expect("memory operator");
let context = op
    .context()
    .with_executor(Executor::with(WebExecutor::default()));
let op = op.with_context(context);
```

To use it for every operator that has no explicit executor, pass
`WebExecutor::default()` to `Executor::install_default` before another default
is installed.

The executor runs tasks with `wasm_bindgen_futures::spawn_local` and supplies
`setTimeout` timers for layers such as `RetryLayer` and `TimeoutLayer`. Dropping
a pending timer cancels it with `clearTimeout`. The host can delay timers, for
example in background tabs.

The selected service and HTTP transport keep their runtime requirements.

## License

Licensed under the Apache License, Version 2.0.
