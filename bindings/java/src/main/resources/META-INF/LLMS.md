# Apache OpenDAL for Java · 0.51.0

## Connect to Amazon S3

Use `org.apache.opendal:opendal:0.51.0:all` from Maven Central. The example
accesses `s3://my-bucket/reports/` through a configuration map.

Replace `my-bucket` and `us-west-2` with your bucket and its AWS Region.
Use an IAM role on EC2 or set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`
in your environment. For temporary credentials, also set `AWS_SESSION_TOKEN`.

The program writes a uniquely named object under `reports/`, reads it back,
prints its size, and deletes it. Grant `s3:PutObject`, `s3:GetObject`, and
`s3:DeleteObject` on that prefix.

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

Run `java -cp opendal-0.51.0-all.jar Main.java` with JDK 11 or newer.
For S3-compatible storage, add `endpoint` to the map and use the provider's
region and credentials. Use `AsyncOperator.of("s3", conf)` for futures.

For tests use `Operator.of("memory", java.util.Collections.emptyMap())`
and reuse the operator within the test. Keep Java classes and native
libraries from the same build.

## Transfer data

- Only treat `OpenDALException.Code.NotFound` from `e.getCode()` as a
  missing object. Propagate other failures.
- Only source builds provide `Operator.fromUri` and `AsyncOperator.fromUri`.
  Pass a trusted URI such as
  `s3://my-bucket/reports?region=us-west-2` and a `Map<String, String>` of
  extra options to `Operator.fromUri(uri, options)`. Supply credentials
  separately. Read `2025.csv` to access `reports/2025.csv` in that bucket.
- `op.list("daily/")` returns entries under the directory. Keep the slash
  for directories. Check `op.info.capability.copy` before assuming the
  service supports `op.copy(source, destination)`.
- Use `op.createInputStream(path)` for incremental reads. Read until -1,
  processing only the bytes returned. For uploads, keep the concrete
  `OperatorOutputStream` from `op.createOutputStream(path)`. Abort on input
  failure before try-with-resources closes the stream. Check close failures
  because they can mean the upload failed.
- For futures, keep the `AsyncOperator` alive until completion. Inspect the
  cause of `CompletionException` from `join()` or `ExecutionException` from
  `get()` for the underlying `OpenDALException`. Preserve other failures.
