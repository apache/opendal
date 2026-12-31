# Apache OpenDAL™ Blocking API

`opendal-blocking` runs storage operations on a Tokio runtime. Enable the
`blocking` feature of `opendal` to use the same API through `opendal::blocking`.

Create an [`Operator`] while the runtime is entered. Keep the runtime alive
and call blocking methods from a synchronous thread.

```rust
use opendal_blocking::Operator;
use opendal_core::services::Memory;

let runtime = tokio::runtime::Runtime::new()?;
let op = {
    let _guard = runtime.enter();
    Operator::new(opendal_core::Operator::new(Memory::default())?)?
};

op.write("hello", "Hello, world!")?;
assert_eq!(op.read("hello")?.to_bytes(), "Hello, world!");
# Ok::<(), Box<dyn std::error::Error>>(())
```

## License

Licensed under the Apache License, Version 2.0.
