# Apache OpenDAL for Java · 0.51.0

Check the origin of the JAR before choosing a constructor. This source tree
has `Operator.fromUri` and `AsyncOperator.fromUri`. Maven Central 0.51.0
predates both factories. With that release replace the factory call below
with `Operator.of("memory", java.util.Collections.emptyMap())`. For S3 use
`Operator.of("s3", options)` with `bucket`, `root` and `region` in the map.
Use the Java classes and the native library for your platform from the same
build. A missing JNI library or symbol is a packaging problem to resolve
before debugging storage permissions.

## Test a complete operation

Run this as `Main.java`. Each new memory operator has its own store. Keep it
open for the whole test, including any streams created from it.

```java
import java.nio.charset.StandardCharsets;
import org.apache.opendal.Metadata;
import org.apache.opendal.OpenDALException;
import org.apache.opendal.Operator;

public class Main {
    public static void main(String[] args) {
        try (Operator op = Operator.fromUri("memory://")) {
            op.write("hello.txt", "Hello");
            byte[] data = op.read("hello.txt");
            Metadata meta = op.stat("hello.txt");
            if (!"Hello".equals(new String(data, StandardCharsets.UTF_8))
                    || meta.getContentLength() != data.length) {
                throw new AssertionError("Unexpected object");
            }
            op.delete("hello.txt");
            try {
                op.read("hello.txt");
                throw new AssertionError("Expected a missing object");
            } catch (OpenDALException e) {
                if (e.getCode() != OpenDALException.Code.NotFound) throw e;
            }
        }
    }
}
```

## Connect and transfer

- With the source factories, pass a trusted URI such as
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
