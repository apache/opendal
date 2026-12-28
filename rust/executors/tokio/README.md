# Apache OpenDAL™ Tokio Executor

`opendal-executor-tokio` runs OpenDAL background tasks and timers on Tokio.

## Use the process-wide default

The `opendal` facade enables `executors-tokio` by default. This feature makes
`opendal::install_default_runtime()` and `opendal::install_default()` install
Tokio as the process-wide executor. With `auto-register-services`, the facade
calls `opendal::install_default()` before `main` on platforms that support the
process constructor.

## Construct an executor explicitly

Add `opendal-executor-tokio` alongside `opendal` or `opendal-core` and import
`opendal_executor_tokio::TokioExecutor`. Pass `TokioExecutor::default()` to
`Executor::with` when configuring an operator's `OperationContext`, or to
`Executor::install_default` to set the process-wide default before one is
installed. Tokio tasks require an active Tokio runtime.

## License

Licensed under the Apache License, Version 2.0.
