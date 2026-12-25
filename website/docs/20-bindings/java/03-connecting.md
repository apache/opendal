---
title: Connecting to your storage
sidebar_label: Connecting to your storage
description: Build an OpenDAL operator in Java for any backend — URIs, schemes, typed config, and credentials.
---

# Connecting to your storage

The URI scheme selects the storage service. See [Services](/services) for
the configuration keys each service accepts.

See [Build with additional services](./02-getting-started.md#build-with-additional-services)
for the services included in the release and how to enable others.

## Build an operator

### From an operator URI

Build the Java and native JARs [from source](https://github.com/apache/opendal/blob/main/bindings/java/CONTRIBUTING.md) to use
`Operator.fromUri` and `AsyncOperator.fromUri`. Maven Central 0.51.0 has neither
factory. For the memory example on 0.51.0, replace `Operator.fromUri("memory://")`
with `Operator.of("memory", java.util.Collections.emptyMap())`.

Both examples below require a source build. Pass a trusted URI and an optional
`Map<String, String>` of extra options to either factory.

```java
import java.util.Collections;
import org.apache.opendal.AsyncExecutor;
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.Operator;

try (Operator op = Operator.fromUri("memory://")) {
    op.write("example.txt", "Hello, OpenDAL!");
}

try (AsyncExecutor executor = AsyncExecutor.createTokioExecutor(2);
     AsyncOperator op = AsyncOperator.fromUri(
         "memory:///?layers=timeout&layer.timeout.timeout=5s",
         Collections.singletonMap("layer.timeout.timeout", "2s"), executor)) {
    op.write("example.txt", "Hello, OpenDAL!").join();
}
```

Use `s3://my-bucket/reports?region=us-west-2` for S3 and `memory://` for tests.
Each call with `memory://` creates a fresh store. Reuse the operator to share
files within a test.

With a source build, use `AsyncOperator.fromUri(uri, executor)` for a dedicated
executor without extra options. On Maven Central 0.51.0, use
`AsyncOperator.of("memory", Collections.emptyMap(), executor)` for a plain
memory operator with that executor. This omits the timeout layer.
Keep the executor open until the operator finishes its work. For the default
executor, omit the executor argument. For `AsyncOperator.fromUri`, a bare `null`
second argument is ambiguous between the map and executor overloads.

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

### From a scheme and map

The first argument is the service scheme; configuration follows as a
`Map<String, String>` whose keys match the service's configuration keys:

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> conf = new HashMap<>();
conf.put("bucket", "my-bucket");
conf.put("region", "us-east-1");
conf.put("endpoint", "https://s3.amazonaws.com");

Operator op = Operator.of("s3", conf);
```

A local filesystem operator roots every path under one directory:

```java
Map<String, String> conf = new HashMap<>();
conf.put("root", "/tmp/opendal");

Operator op = Operator.of("fs", conf);
```

### From a typed config builder

`ServiceConfig` exposes a typed builder per service, so configuration keys are
checked at compile time. Pass the built config to `Operator.of`:

```java
import org.apache.opendal.Operator;
import org.apache.opendal.ServiceConfig;

Operator op = Operator.of(
    ServiceConfig.S3.builder()
        .bucket("my-bucket")
        .region("us-east-1")
        .endpoint("https://s3.amazonaws.com")
        .build());
```

Use `AsyncOperator.of(...)` with the same arguments for the async API.

## Credentials

Credentials are just more configuration keys. Set them in the map (or on the
typed builder) — for example S3's `access_key_id` and `secret_access_key`:

```java
Map<String, String> conf = new HashMap<>();
conf.put("bucket", "my-bucket");
conf.put("region", "us-east-1");
conf.put("access_key_id", System.getenv("AWS_ACCESS_KEY_ID"));
conf.put("secret_access_key", System.getenv("AWS_SECRET_ACCESS_KEY"));

Operator op = Operator.of("s3", conf);
```

Some services also load credentials from their platform's default sources (for
S3, the standard AWS environment variables and profiles). See each service's
page under [Services](/services) for the exact keys and credential behavior.

Avoid hard-coding secrets in source. Read them from the environment or a secret
manager and pass them in when you build the operator.

## One operator per service and root

An operator maps to one service and one root path. To work with two buckets or
two roots, build two operators. Each operator owns a native resource, so close
it when you are done — a try-with-resources block does this for you, or call
`close()` explicitly.
