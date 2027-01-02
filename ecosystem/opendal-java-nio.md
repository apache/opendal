# opendal-java-nio — Java NIO.2 FileSystemProvider

> Maintained by opendal-contrib outside the Apache Software Foundation. Community releases are not ASF releases, and the Apache OpenDAL PMC does not maintain, endorse, support, or handle security issues for this project.

A JDK NIO.2 `FileSystemProvider` that exposes OpenDAL services through standard `java.nio.file` APIs.

- Kind: Integration
- Language: Java
- Package: Maven Central `io.github.opendal-contrib:opendal-java-nio` 0.1.0
- Installation and quickstart verified with: 0.1.0
- OpenDAL requirement for 0.1.0: Java binding 0.51.0
- Maintainer: opendal-contrib
- Repository: https://github.com/opendal-contrib/opendal-java-nio
- Links: [HTML](https://opendal.apache.org/ecosystem/opendal-java-nio/), [README](https://github.com/opendal-contrib/opendal-java-nio/blob/main/README.md), [Package](https://central.sonatype.com/artifact/io.github.opendal-contrib/opendal-java-nio), [Releases](https://github.com/opendal-contrib/opendal-java-nio/releases), [Issues](https://github.com/opendal-contrib/opendal-java-nio/issues)
- Upstream files: [OpenDALFileSystemProvider.java](https://github.com/opendal-contrib/opendal-java-nio/blob/main/src/main/java/io/github/opendalcontrib/nio/OpenDALFileSystemProvider.java), [OpenDALUriSpec.java](https://github.com/opendal-contrib/opendal-java-nio/blob/main/src/main/java/io/github/opendalcontrib/nio/OpenDALUriSpec.java), [META-INF/services provider registration](https://github.com/opendal-contrib/opendal-java-nio/blob/main/src/main/resources/META-INF/services/java.nio.file.spi.FileSystemProvider), [pom.xml](https://github.com/opendal-contrib/opendal-java-nio/blob/main/pom.xml)

## Installation

Add the provider and the OpenDAL native library for your platform. The `osdetector` plugin selects the classifier; Maven users can use `os-maven-plugin` with `${os.detected.classifier}` instead.

**build.gradle**

```groovy
plugins {
    id "com.google.osdetector" version "1.7.3"
}

dependencies {
    implementation "io.github.opendal-contrib:opendal-java-nio:0.1.0"
    runtimeOnly "org.apache.opendal:opendal:0.51.0:${osdetector.classifier}"
}
```

## Quickstart

`ServiceLoader` discovers the provider, so standard `java.nio.file` calls work on `opendal://` URIs.

```java
import java.net.URI;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

URI uri = URI.create("opendal://memory/");
try (FileSystem fs = FileSystems.newFileSystem(uri, Map.of())) {
    Path file = fs.getPath("/greetings/hello.txt");
    Files.writeString(file, "Hello from OpenDAL NIO!");
    System.out.println(Files.readString(file));
}
```
