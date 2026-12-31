---
sidebar_label: Java
slug: /bindings/java
description: Write and read objects in Amazon S3, Cloudflare R2, or Google Cloud Storage with Java.
---

# Apache OpenDAL™ for Java

Read and write objects in Java with `Operator` for blocking calls or `AsyncOperator` for futures.

## Installation

Add OpenDAL from Maven Central. The `all` classifier includes the Java API and
the native libraries for all seven published platforms.

```xml
<dependency>
  <groupId>org.apache.opendal</groupId>
  <artifactId>opendal</artifactId>
  <version>0.51.0</version>
  <classifier>all</classifier>
</dependency>
```

For Gradle, use `implementation "org.apache.opendal:opendal:0.51.0:all"`.

<details>
<summary>Download only the native library for your platform</summary>

Use the default JAR and a platform classifier to avoid downloading the full `all` JAR.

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

</details>

## Amazon S3

Replace `my-bucket` and `us-west-2` with your bucket and its AWS Region.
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

`write` accepts a `String` or `byte[]` and `read` returns `byte[]`.

## Cloudflare R2 and S3-compatible storage

For Cloudflare R2, use the [`r2`](/services/r2/) scheme with your Cloudflare
account ID (or `s3` with your account's S3 endpoint and `region = "auto"` on
earlier releases). Replace `ACCOUNT_ID` and `my-bucket`, set `R2_ACCESS_KEY_ID`
and `R2_SECRET_ACCESS_KEY` to your R2 S3 credentials, and pass `"r2"` to
`Operator.of`.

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
See [Compatible providers](/services/s3/#compatible-providers).

## Google Cloud Storage

Use Google Application Default Credentials. For example, set
`GOOGLE_APPLICATION_CREDENTIALS` to the path of a credentials JSON file.
Use a bucket where you can create, read, and delete objects.
In the S3 example, remove the `region` setting, set `bucket` to your GCS
bucket, and replace the try-with-resources block with this one.

```java
try (Operator op = Operator.of("gcs", conf)) {
    op.write(path, "Hello, OpenDAL!");
    System.out.println(new String(op.read(path), StandardCharsets.UTF_8));
    op.delete(path);
}
```

## Sync vs async {#sync-vs-async}

For non-blocking operations, import `org.apache.opendal.AsyncOperator`
and replace the S3 try-with-resources block with the following code.
The final `join()` waits for the chain of futures before closing the operator.

```java
try (AsyncOperator op = AsyncOperator.of("s3", conf)) {
    op.write(path, "Hello, OpenDAL!")
        .thenCompose(v -> op.read(path))
        .thenAccept(data -> System.out.println(new String(data, StandardCharsets.UTF_8)))
        .thenCompose(v -> op.delete(path))
        .join();
}
```

`op.blocking()` returns a synchronous `Operator` with the same configuration.

## Local development and tests

For local disk, replace `Operator.of("s3", conf)` with
`Operator.of("fs", java.util.Collections.singletonMap("root", "/tmp/opendal"))`.
For tests, use `Operator.of("memory", java.util.Collections.emptyMap())`.
Each memory operator owns a separate store.

<details>
<summary>In-memory example for a source build</summary>

The repository's example uses `Operator.fromUri`, which is available in a
[source build](./03-connecting.md#from-an-operator-uri) only.

```java file=bindings/java/src/test/java/org/apache/opendal/examples/Main.java region=quickstart
```

</details>

## Next steps

- [Connecting to your storage](./03-connecting.md)
- [Common tasks](./04-tasks.md)
- [Going to production](./05-production.md)

## Reference

- [API reference](https://opendal.apache.org/docs/java/)
- [Upgrade guide](https://github.com/apache/opendal/blob/main/bindings/java/upgrade.md)
- [Source and examples](https://github.com/apache/opendal/tree/main/bindings/java)
- [Community integrations for Java](/ecosystem/?language=java)
