/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

// Listed at /ecosystem/opendal-java-nio/. See README.md in this directory for the format.
module.exports = {
  name: "opendal-java-nio",
  title: "Java NIO.2 FileSystemProvider",
  kind: "integration",
  language: "java",
  maintainer: "opendal-contrib",
  status: "community",
  summary: "A JDK NIO.2 `FileSystemProvider` that exposes OpenDAL services through standard `java.nio.file` APIs.",
  verifiedVersion: "0.1.0",
  compatibleOpendal: "Java binding 0.51.0",
  package: {
    ecosystem: "maven",
    coordinate: "io.github.opendal-contrib:opendal-java-nio",
    version: "0.1.0",
    published: true,
  },
  links: {
    repo: "https://github.com/opendal-contrib/opendal-java-nio",
    readme: "https://github.com/opendal-contrib/opendal-java-nio/blob/main/README.md",
    registry: "https://central.sonatype.com/artifact/io.github.opendal-contrib/opendal-java-nio",
    releases: "https://github.com/opendal-contrib/opendal-java-nio/releases",
    issues: "https://github.com/opendal-contrib/opendal-java-nio/issues",
    files: [
      {
        label: "OpenDALFileSystemProvider.java",
        url: "https://github.com/opendal-contrib/opendal-java-nio/blob/main/src/main/java/io/github/opendalcontrib/nio/OpenDALFileSystemProvider.java",
      },
      {
        label: "OpenDALUriSpec.java",
        url: "https://github.com/opendal-contrib/opendal-java-nio/blob/main/src/main/java/io/github/opendalcontrib/nio/OpenDALUriSpec.java",
      },
      {
        label: "META-INF/services provider registration",
        url: "https://github.com/opendal-contrib/opendal-java-nio/blob/main/src/main/resources/META-INF/services/java.nio.file.spi.FileSystemProvider",
      },
      {
        label: "pom.xml",
        url: "https://github.com/opendal-contrib/opendal-java-nio/blob/main/pom.xml",
      },
    ],
  },
  installation: [
    "Add the provider and the OpenDAL native library for your platform. The `osdetector` plugin selects the classifier; Maven users can use `os-maven-plugin` with `${os.detected.classifier}` instead.",
    {
      language: "groovy",
      title: "build.gradle",
      code: `plugins {
    id "com.google.osdetector" version "1.7.3"
}

dependencies {
    implementation "io.github.opendal-contrib:opendal-java-nio:0.1.0"
    runtimeOnly "org.apache.opendal:opendal:0.51.0:\${osdetector.classifier}"
}`,
    },
  ],
  quickstart: [
    "`ServiceLoader` discovers the provider, so standard `java.nio.file` calls work on `opendal://` URIs.",
    {
      language: "java",
      code: `import java.net.URI;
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
}`,
    },
  ],
};
