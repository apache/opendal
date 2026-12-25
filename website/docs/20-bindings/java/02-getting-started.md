---
title: Getting started
sidebar_label: Getting started
description: Run your first OpenDAL program in Java, then point it at a real storage backend.
---

# Getting started

## Your first program

This program writes a file, reads it back, checks its size, and deletes it.
Each call that opens `memory://` creates a fresh store. Reuse the operator
within a test to exercise your storage code without credentials or mocks.

Build the Java and native JARs [from source](https://github.com/apache/opendal/blob/main/bindings/java/CONTRIBUTING.md) to use
`Operator.fromUri` and `AsyncOperator.fromUri`. Maven Central 0.51.0 has neither
factory. For the memory example on 0.51.0, replace `Operator.fromUri("memory://")`
with `Operator.of("memory", java.util.Collections.emptyMap())`.

The operator holds a native resource, so close it when you are done — a
try-with-resources block does this for you:

```java file=bindings/java/src/test/java/org/apache/opendal/examples/Main.java region=quickstart
```

`write` accepts a `String` or `byte[]`; `read` returns `byte[]`.

## Point it at a real backend

With a source build, replace `memory://` with a trusted S3 URI. Configure
credentials separately.
The path in the URI puts `hello.txt` under `reports/` in the bucket.

```java
import org.apache.opendal.Operator;

try (Operator op = Operator.fromUri("s3://my-bucket/reports?region=us-west-2")) {
    op.write("hello.txt", "Hello from S3!");
    System.out.println(new String(op.read("hello.txt")));
}
```

On Maven Central 0.51.0, replace the `Operator.fromUri(...)` call with
`Operator.of(s3)` using this configuration.

```java
import org.apache.opendal.ServiceConfig;

ServiceConfig.S3 s3 = ServiceConfig.S3.builder()
    .bucket("my-bucket")
    .root("/reports/")
    .region("us-west-2")
    .build();
```

[Connecting to your storage](./03-connecting.md) covers typed config builders
and credentials. [Services](/services) lists the backends and their configuration
keys.

## Build with additional services

The native JARs on Maven Central use the `opendal` dependency features in the
binding's [Cargo.toml](https://github.com/apache/opendal/blob/main/bindings/java/Cargo.toml).

The [Java layers](./05-production.md#layers) are built in. Exposing a new Rust
layer requires Java and JNI binding code.

To add a service, add its feature name, such as `"services-d1"`, to the
`opendal` feature list and run this from `bindings/java`:

```shell
./mvnw clean package -DskipTests=true
```

Use the resulting JARs in `target/`, including the JAR with your platform's
classifier.

## Sync vs async {#sync-vs-async}

`Operator` runs every call synchronously. For non-blocking code, use
[`AsyncOperator`]: it has the same verbs, but each returns a
`CompletableFuture`. The example uses `AsyncOperator.fromUri` from a source
build. On Maven Central 0.51.0, use `AsyncOperator.of(s3)` with the
[S3 configuration above](#point-it-at-a-real-backend).

```java
import org.apache.opendal.AsyncOperator;

try (AsyncOperator op = AsyncOperator.fromUri("s3://my-bucket/reports?region=us-west-2")) {
    op.write("hello.txt", "Hello, World!")
        .thenCompose(v -> op.read("hello.txt"))
        .thenAccept(data -> System.out.println(new String(data)))
        .join();
}
```

Call `op.blocking()` on an `AsyncOperator` to get a synchronous `Operator`
backed by the same configuration.

[`AsyncOperator`]: https://opendal.apache.org/docs/java/org/apache/opendal/AsyncOperator.html
