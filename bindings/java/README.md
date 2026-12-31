# Apache OpenDAL™ Java Bindings

[![](https://img.shields.io/badge/status-released-blue)](https://central.sonatype.com/search?q=opendal&smo=true)
[![Maven Central](https://img.shields.io/maven-central/v/org.apache.opendal/opendal.svg?logo=Apache+Maven&logoColor=blue)](https://central.sonatype.com/search?q=opendal&smo=true)
[![Website](https://img.shields.io/badge/opendal-OpenDAL_Website-red?logo=Apache&logoColor=red)](https://opendal.apache.org/docs/java/)

A native Java binding for Apache OpenDAL™: access S3, GCS, Azure Blob, the
local filesystem, and many more services through one API.

We release the OpenDAL Java binding independently of the
[`opendal` crate](https://crates.io/crates/opendal) (Rust core). For updates
and compatibility, use the Java binding version instead of the `opendal` crate
version.

## Useful Links

- **User guide**: [opendal.apache.org/docs/bindings/java](https://opendal.apache.org/docs/bindings/java) — install, connect, common tasks, and going to production.
- **API reference**: [opendal.apache.org/docs/java](https://opendal.apache.org/docs/java/)
- **Services & configuration**: [opendal.apache.org/services](https://opendal.apache.org/services)
- **Upgrade guide**: [`upgrade.md`](./upgrade.md)

## Installation

The `all` classifier bundles the Java API and the JNI libraries for all seven
published platforms. Declare a single Maven dependency to compile and run
without an OS detector plugin or a separate platform JAR.

```xml
<dependency>
  <groupId>org.apache.opendal</groupId>
  <artifactId>opendal</artifactId>
  <version>0.51.0</version>
  <classifier>all</classifier>
</dependency>
```

For Gradle, use `implementation "org.apache.opendal:opendal:0.51.0:all"`.

## Quickstart

Replace `my-bucket` and `us-west-2` with your Amazon S3 bucket and its Region.
Use an IAM role on EC2 or set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`
in your environment. For temporary credentials, also set `AWS_SESSION_TOKEN`.

The program writes a uniquely named object under `reports/`, reads it back,
prints its size, and deletes it. Grant `s3:PutObject`, `s3:GetObject`, and
`s3:DeleteObject` on that prefix.

Save this example as `Main.java`. It uses the API published on Maven Central
in OpenDAL 0.51.0. The try-with-resources block closes the native operator.

```java
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.apache.opendal.Operator;

public class Main {
    public static void main(String[] args) {
        Map<String, String> conf = new HashMap<>();
        conf.put("bucket", "my-bucket");
        conf.put("region", "us-west-2");
        conf.put("root", "/reports/");

        String path = UUID.randomUUID() + ".txt";
        try (Operator op = Operator.of("s3", conf)) {
            op.write(path, "Hello, OpenDAL!");
            System.out.println(new String(op.read(path), StandardCharsets.UTF_8));
            System.out.println("size = " + op.stat(path).getContentLength() + " bytes");
            op.delete(path);
        }
    }
}
```

With JDK 11 or newer, run the example directly from the command line.

```shell
curl -fLO https://repo.maven.apache.org/maven2/org/apache/opendal/opendal/0.51.0/opendal-0.51.0-all.jar
java -cp opendal-0.51.0-all.jar Main.java
```

For `CompletableFuture`-based calls, use `AsyncOperator.of("s3", conf)`.
See the [async example](https://opendal.apache.org/docs/bindings/java/getting-started/#sync-vs-async).

### Cloudflare R2 and S3-compatible storage

For Cloudflare R2, use the `r2` scheme with your Cloudflare account ID. Replace
`ACCOUNT_ID` and `my-bucket`, set `R2_ACCESS_KEY_ID` and `R2_SECRET_ACCESS_KEY`
to your R2 S3 credentials, and pass `"r2"` to `Operator.of`.

```java
Map<String, String> conf = new HashMap<>();
conf.put("bucket", "my-bucket");
conf.put("root", "/reports/");
conf.put("account_id", "ACCOUNT_ID");
conf.put("access_key_id", System.getenv("R2_ACCESS_KEY_ID"));
conf.put("secret_access_key", System.getenv("R2_SECRET_ACCESS_KEY"));

try (Operator op = Operator.of("r2", conf)) {
    // ...
}
```

For MinIO, use `s3` with your server's access keys, `endpoint` (for example,
`https://minio.example.com`) and signing `region` (often `us-east-1`). Keep the
bucket name out of the endpoint.

Bindings built with the upcoming Rust 0.61 also support the `provider` option.
See [Compatible providers](https://opendal.apache.org/services/s3#compatible-providers).

For offline tests, use `Operator.of("memory", java.util.Collections.emptyMap())`
and reuse the operator within a test.

## Install for one platform

The `all` JAR is about 200 MB. To download only the native library for your
target platform, use the default JAR and a platform classifier as shown below.

### Maven

```xml
<build>
<extensions>
  <extension>
    <groupId>kr.motd.maven</groupId>
    <artifactId>os-maven-plugin</artifactId>
    <version>1.7.0</version>
  </extension>
</extensions>
</build>

<dependencies>
  <dependency>
    <groupId>org.apache.opendal</groupId>
    <artifactId>opendal</artifactId>
    <version>0.51.0</version>
  </dependency>
  <dependency>
    <groupId>org.apache.opendal</groupId>
    <artifactId>opendal</artifactId>
    <version>0.51.0</version>
    <classifier>${os.detected.classifier}</classifier>
  </dependency>
</dependencies>
```

### Gradle

```groovy
plugins {
    id "com.google.osdetector" version "1.7.3"
}

dependencies {
    implementation "org.apache.opendal:opendal:0.51.0"
    implementation "org.apache.opendal:opendal:0.51.0:$osdetector.classifier"
}
```

On musl-based Linux distributions such as Alpine, use the `linux-x86_64-musl` or
`linux-aarch_64-musl` classifier instead of the detected one.

## Build with additional services

The native JARs on Maven Central use the `opendal` dependency features in the
binding's [Cargo.toml](https://github.com/apache/opendal/blob/main/bindings/java/Cargo.toml).

Java layers such as `RetryLayer` and `ConcurrentLimitLayer` are built in.
Exposing a new Rust layer requires Java and JNI binding code.

To add a service, add its feature name, such as `"services-ftp"`, to the
`opendal` feature list and run this from `bindings/java`:

```shell
./mvnw clean package -DskipTests=true
```

Use the resulting JARs in `target/`, including the JAR with your platform's
classifier.

## Reuse a reader

`Operator.createReader(path, readerOptions)` creates an `OperatorReader` for repeated
reads. `ReaderOptions` selects versions, conditions, and execution controls;
each call selects its own byte range.

```java
ReaderOptions options = ReaderOptions.builder().chunk(8 * 1024 * 1024L).build();
try (OperatorReader reader = op.createReader("large.bin", options)) {
    byte[] first = reader.read(0, 1024);
    byte[] next = reader.read(1024, 1024);
}
```

The [Java task guide](../../website/docs/20-bindings/java/04-tasks.md#read-part-of-a-file)
covers streams and resource lifetimes.
See [ReaderOptions](src/main/java/org/apache/opendal/ReaderOptions.java) for all
supported options, defaults, and constraints.

## List entries incrementally

`Operator.list` and `AsyncOperator.list` collect all entries. With a source build,
use `Operator.createLister` to process entries as they arrive or stop early.

```java
try (OperatorLister lister = op.createLister("logs/")) {
    while (lister.hasNext()) {
        System.out.println(lister.next().getPath());
    }
}
```

Close the lister separately from the operator. The lister keeps working after
its operator closes. Both `createLister(path, options)` and `list(path, options)`
accept the same [ListOptions](src/main/java/org/apache/opendal/ListOptions.java).
The [Java task guide](../../website/docs/20-bindings/java/04-tasks.md#list-entries-incrementally)
shows how to stop before fetching more pages.

## Documentation

The full user guide — getting started, connecting to services, common tasks, and
going to production — lives at
[opendal.apache.org/docs/bindings/java](https://opendal.apache.org/docs/bindings/java).

## Contributing

The Maven `source-release.zip` includes `bindings/java` and the `rust`
workspace. After extracting it, run `./mvnw package` from `bindings/java`.
The wrapper downloads its JAR on first use; the source archive does not bundle it.

This project is built upon the native OpenDAL library and depends on JDK 8 or
later. See [CONTRIBUTING.md](CONTRIBUTING.md) for how to build the binding, run
tests, and apply the code style.

## Used by

Check out the [users](./users.md) list for more details on who is using OpenDAL.

## License and Trademarks

Licensed under the Apache License, Version 2.0: http://www.apache.org/licenses/LICENSE-2.0

Apache OpenDAL, OpenDAL, and Apache are either registered trademarks or trademarks of the Apache Software Foundation.

Compiled distributions include the following Mozilla Public License 2.0
components. Their source code is available from the linked project pages:

### Third-party software

- `colored` 3.1.1 ([source](https://crates.io/crates/colored/3.1.1), [homepage](https://github.com/mackwic/colored)), licensed under MPL-2.0.
- `option-ext` 0.2.0 ([source](https://crates.io/crates/option-ext/0.2.0), [homepage](https://github.com/soc/option-ext)), licensed under MPL-2.0.
- `persy` 1.8.1 ([source](https://crates.io/crates/persy/1.8.1), [homepage](https://persy.rs)), licensed under MPL-2.0.

The distribution includes the MPL-2.0 text in `META-INF/LICENSE-MPL-2.0.txt`.
