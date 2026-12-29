# Apache OpenDAL for Java · 0.51.0

## Connect to Amazon S3

Use the Java classes and native library from the same build. Save the
example as `Main.java`. With the `all` JAR for your installed version, run
`java -cp /path/to/opendal-all.jar Main.java` on JDK 11 or newer.

Replace `my-bucket` and `us-west-2` with your bucket and its AWS Region.
Use an IAM role on EC2 or set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`
in your environment. For temporary credentials, also set `AWS_SESSION_TOKEN`.

The program writes a uniquely named object under `reports/`, reads it back,
prints its size, and deletes it. Grant `s3:PutObject`, `s3:GetObject`, and
`s3:DeleteObject` on that prefix.

```java
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.apache.opendal.Operator;

public class Main {
    public static void main(String[] args) {
        String uri = "s3://my-bucket/reports?region=us-west-2";
        String path = UUID.randomUUID() + ".txt";
        try (Operator op = Operator.fromUri(uri)) {
            op.write(path, "Hello, OpenDAL!");
            System.out.println(new String(op.read(path), StandardCharsets.UTF_8));
            System.out.println("size = " + op.stat(path).getContentLength() + " bytes");
            op.delete(path);
        }
    }
}
```

Pass only trusted URIs and keep credentials out of them. For S3-compatible
storage, use the provider's region and credentials and pass `endpoint` in a
`Map<String, String>` to `Operator.fromUri(uri, options)`. For futures, use
`AsyncOperator.fromUri(uri, options)`.

For tests, reuse one `Operator.fromUri("memory://")` within each test.

## Transfer data

- Only treat `OpenDALException.Code.NotFound` from `e.getCode()` as a
  missing object. Propagate other failures.
- Use paths relative to the operator root. In the example, reading `2025.csv`
  accesses `reports/2025.csv` in the bucket.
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
