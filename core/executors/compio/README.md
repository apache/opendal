# Apache OpenDAL™ Compio Executor

`opendal-executor-compio` runs OpenDAL background tasks on a Compio dispatcher and provides timers that
work independently of its task queue.

## Use Compio with an operator

Add `opendal-executor-compio` alongside `opendal` or `opendal-core` on native
targets. The Compio executor requires Rust 1.95 or later. To construct a
dispatcher, enable the `dispatcher` feature of `compio` 0.19.

Pass `CompioExecutor` to `Executor::with` when configuring an operator's
`OperationContext`. The example uses `opendal-core` for the core types. The
`opendal` facade also exports those types.

```rust
# fn main() -> std::io::Result<()> {
use std::sync::Arc;

use compio::dispatcher::Dispatcher;
use opendal_core::{Executor, Operator, services::Memory};
use opendal_executor_compio::CompioExecutor;

let dispatcher = Arc::new(Dispatcher::new()?);
let executor = Executor::with(CompioExecutor::new(dispatcher));
let op = Operator::new(Memory::default()).expect("memory operator");
let context = op.context().with_executor(executor);
let op = op.with_context(context);
# drop(op);
# Ok(())
# }
```

The executor schedules background work and supplies timers for `TimeoutLayer`.
The selected service, HTTP transport, and other layers keep their runtime
requirements. `Fs` and the Reqwest HTTP transport require a Tokio runtime
where their futures are polled. `RetryLayer` and `TailCutLayer` also use Tokio
for delays and deadlines on native targets.

The dispatcher is shared with every clone of the executor. Once the last
reference is dropped, the dispatcher closes its submission channel. To wait for
its workers explicitly, keep a dispatcher reference and call `Dispatcher::join`
when you have sole ownership.

## License

Licensed under the Apache License, Version 2.0.
