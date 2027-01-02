---
title: Connecting to your storage
sidebar_label: Connecting to your storage
description: Build an OpenDAL operator in Java for any backend — URIs, schemes, typed config, and credentials.
---

# Connecting to your storage

Use `Operator.of` or `AsyncOperator.of` with the service's configuration
keys from [Services](/services). On Maven Central 0.51.0, both factories
accept a scheme or URI with an options map, or a typed configuration.

## Build an operator

### From a scheme and map

The scheme selects the service. The `root` option makes paths relative to
a prefix. Here, `op.read("2025.csv")` reads `reports/2025.csv` from the bucket.

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> conf = new HashMap<>();
conf.put("bucket", "my-bucket");
conf.put("region", "us-west-2");
conf.put("root", "/reports/");

try (Operator op = Operator.of("s3", conf)) {
    byte[] data = op.read("2025.csv");
}
```

Use one operator per service and root. Close each operator after its streams
and asynchronous operations have finished.

### From a typed config builder

`ServiceConfig` exposes a typed builder per service so the compiler can check
the option names. This builder selects the same bucket and prefix.

```java
import org.apache.opendal.Operator;
import org.apache.opendal.ServiceConfig;

ServiceConfig.S3 s3 = ServiceConfig.S3.builder()
    .bucket("my-bucket")
    .region("us-west-2")
    .root("/reports/")
    .build();

try (Operator op = Operator.of(s3)) {
    byte[] data = op.read("2025.csv");
}
```

## Credentials

S3 can use an EC2 instance role or the environment variables
`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`. Include `AWS_SESSION_TOKEN`
for temporary credentials. To use an S3-compatible service, supply its
`endpoint`, `region`, `access_key_id`, and `secret_access_key` as in the
[R2 example](./01-overview.md#cloudflare-r2-and-s3-compatible-storage).

For Google Cloud Storage, use Application Default Credentials or specify
the path to a credentials file. Keep secrets out of source code.

```java
Map<String, String> conf = new HashMap<>();
conf.put("bucket", "my-bucket");
conf.put("credential_path", "/path/to/credentials.json");

try (Operator op = Operator.of("gcs", conf)) {
    byte[] data = op.read("reports/2025.csv");
}
```

## Build with additional services

The native JARs for Java 0.51.0 use the `opendal` dependency features in
[bindings/java/Cargo.toml](https://github.com/apache/opendal/blob/v0.60.0/bindings/java/Cargo.toml)
from the OpenDAL v0.60.0 release.

The [Java layers](./05-production.md#layers) are built in. Exposing a new Rust
layer requires Java and JNI binding code.

To add a service, add its feature name, such as `"services-ftp"`, to the
`opendal` feature list and run this from `bindings/java`:

```shell
./mvnw clean package -DskipTests=true
```

Use the resulting JARs in `target/`, including the JAR with your platform's
classifier.

## From an operator URI

On Java 0.51.0, pass a trusted URI directly to `Operator.of`. The URI
supplies the bucket, root, and region. Keep credentials out of the URI.

```java
import java.util.Collections;
import org.apache.opendal.Operator;

String uri = "s3://my-bucket/reports?region=us-west-2";
try (Operator op = Operator.of(uri, Collections.emptyMap())) {
    byte[] data = op.read("2025.csv");
}
```

For futures, use `AsyncOperator.of(uri, options)` with an empty map or
`AsyncOperator.of(uri, options, executor)` with a dedicated executor.
Keep the executor open until the operator closes.

### URI factories in newer builds

[Source builds](https://github.com/apache/opendal/blob/main/bindings/java/CONTRIBUTING.md)
also support `Operator.fromUri` and `AsyncOperator.fromUri`. Maven Central
0.51.0 predates both factories. For example, a source build can combine a
trusted S3 URI with a dedicated executor and a timeout override.

```java
import java.util.Collections;
import org.apache.opendal.AsyncExecutor;
import org.apache.opendal.AsyncOperator;

try (AsyncExecutor executor = AsyncExecutor.createTokioExecutor(2);
     AsyncOperator op = AsyncOperator.fromUri(
         "s3://my-bucket/reports?region=us-west-2&layers=timeout&layer.timeout.timeout=5s",
         Collections.singletonMap("layer.timeout.timeout", "2s"), executor)) {
    byte[] data = op.read("2025.csv").join();
}
```

Use `AsyncOperator.fromUri(uri, executor)` to omit the options map or omit
the executor for the default runtime. A bare `null` second argument is
ambiguous between the map and executor overloads.

OpenDAL decodes query keys and values and compares keys ignoring ASCII case.
The last query value wins. Map values override matching keys, even with an
empty string. Use one spelling per key in the map. Each service decides how
URI components such as the bucket and path interact with options.

Use `context.<name>.<field>` to configure runtime resources such as
`context.http.connect_timeout`. List layers from inner to outer in `layers`
and configure each with `layer.<name>.<field>`. In the example, the map changes
the timeout to two seconds and the URI still selects the timeout layer.

Only use trusted URIs and options. Unmatched query options remain active.
For external URLs, build a new configuration from validated, allowlisted
components and supply your own credentials, context and layers.
See [Operator configuration](../../04-specifications/04-operator-configuration.mdx)
for precedence and errors.

## Executors

An `AsyncOperator` runs on a shared default executor unless you pass it an
`AsyncExecutor`. A dedicated executor doesn't give the operator its own HTTP
connection pool. By default, operators for services such as S3 share HTTP
connections, even across executors.

A connection depends on the executor that opened it. Operators, resources created
from them, and operations in progress keep their executor alive. A dedicated
executor also stays alive until you close it. Once nothing keeps an executor
alive, it shuts down, and requests from other operators that are using its
connections can fail. Bind all operators that share connections to the same
long-lived executor, or let them all use the default.

Don't block in completion callbacks. They can run on the executor's threads, and
blocking those can stall requests from other executors that use its connections.

If you need several executors, give each operator its own HTTP connections. Set
at least one supported `context.http.*` option when you construct it, for example
`conf.put("context.http.connect_timeout", "10s")`.

## Local development and tests

Use `Operator.of("fs", java.util.Collections.singletonMap("root", "/tmp/opendal"))`
to work under a local directory. Use
`Operator.of("memory", java.util.Collections.emptyMap())` for an isolated
in-memory store.
