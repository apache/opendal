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

// Listed at /ecosystem/opendal-spring-boot-starter/. See README.md in this directory for the format.
module.exports = {
  name: "opendal-spring-boot-starter",
  title: "Spring Boot Starter",
  kind: "integration",
  language: "java",
  maintainer: "opendal-contrib",
  status: "community",
  summary: "Spring Boot auto-configuration for OpenDAL `Operator` beans, layers, and `opendal://` Spring `Resource` URLs.",
  verifiedVersion: "unreleased",
  compatibleOpendal: "Java binding 0.51.0",
  package: {
    ecosystem: "maven",
    coordinate: "io.github.opendal-contrib:opendal-spring-boot-starter",
    published: false,
  },
  links: {
    repo: "https://github.com/opendal-contrib/opendal-spring-boot-starter",
    readme: "https://github.com/opendal-contrib/opendal-spring-boot-starter/blob/main/README.md",
    issues: "https://github.com/opendal-contrib/opendal-spring-boot-starter/issues",
    files: [
      {
        label: "OpenDALAutoConfiguration.java",
        url: "https://github.com/opendal-contrib/opendal-spring-boot-starter/blob/main/src/main/java/io/github/opendal/spring/boot/autoconfigure/OpenDALAutoConfiguration.java",
      },
      {
        label: "OpenDALProperties.java",
        url: "https://github.com/opendal-contrib/opendal-spring-boot-starter/blob/main/src/main/java/io/github/opendal/spring/boot/autoconfigure/OpenDALProperties.java",
      },
      {
        label: "OpenDALProtocolResolver.java",
        url: "https://github.com/opendal-contrib/opendal-spring-boot-starter/blob/main/src/main/java/io/github/opendal/spring/boot/resource/OpenDALProtocolResolver.java",
      },
      {
        label: "pom.xml",
        url: "https://github.com/opendal-contrib/opendal-spring-boot-starter/blob/main/pom.xml",
      },
    ],
  },
  installation: [
    "The starter is not on Maven Central yet. Build and install the current `0.1.0-SNAPSHOT` into your local Maven repository:",
    {
      language: "shell",
      code: `git clone https://github.com/opendal-contrib/opendal-spring-boot-starter.git
cd opendal-spring-boot-starter
./mvnw install`,
    },
    "Then depend on the snapshot and an OpenDAL native classifier for your platform:",
    {
      language: "kotlin",
      title: "build.gradle.kts",
      code: `dependencies {
    implementation("io.github.opendal-contrib:opendal-spring-boot-starter:0.1.0-SNAPSHOT")
    runtimeOnly("org.apache.opendal:opendal:0.51.0:linux-x86_64")
}`,
    },
  ],
  quickstart: [
    "Configure the default operator, then inject it like any other bean.",
    {
      language: "yaml",
      title: "application.yml",
      code: `opendal:
  scheme: fs
  options:
    root: /tmp/opendal-data`,
    },
    {
      language: "java",
      code: `@Service
public class StorageService {
    private final Operator operator;

    public StorageService(Operator operator) {
        this.operator = operator;
    }

    public void save(String path, String content) {
        operator.write(path, content);
    }
}`,
    },
  ],
};
