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

package org.apache.opendal.test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.CopyOptions;
import org.apache.opendal.Metadata;
import org.apache.opendal.OpenDALException.Code;
import org.apache.opendal.Operator;
import org.apache.opendal.ServiceConfig;
import org.apache.opendal.test.condition.OpenDALExceptionCondition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

@Timeout(10)
public class CopyOptionsTest {
    private static final byte[] SOURCE_CONTENT = "source-data".getBytes(StandardCharsets.UTF_8);
    private static final byte[] TARGET_CONTENT = "target-data".getBytes(StandardCharsets.UTF_8);

    @TempDir
    Path root;

    @Test
    void testBuilderDefaultsAndToBuilder() {
        CopyOptions defaults = CopyOptions.builder().build();
        assertThat(defaults.ifNotExists).isFalse();
        assertThat(defaults.ifMatch).isNull();
        assertThat(defaults.ifNoneMatch).isNull();
        assertThat(defaults.ifVersionMatch).isNull();
        assertThat(defaults.ifVersionNotMatch).isNull();
        assertThat(defaults.ifNotChanged).isNull();
        assertThat(defaults.sourceVersion).isNull();
        assertThat(defaults.replaceMetadata).isFalse();
        assertThat(defaults.userMetadata).isNull();
        assertThat(defaults.contentType).isNull();
        assertThat(defaults.contentLanguage).isNull();
        assertThat(defaults.contentDisposition).isNull();
        assertThat(defaults.contentEncoding).isNull();
        assertThat(defaults.cacheControl).isNull();
        assertThat(defaults.sourceContentLengthHint).isEqualTo(-1L);
        assertThat(defaults.concurrent).isEqualTo(1);
        assertThat(defaults.chunk).isEqualTo(-1L);

        Metadata snapshot = Metadata.builder().etag("\"etag\"").version("v1").build();
        Map<String, String> userMetadata = Collections.singletonMap("owner", "analytics");
        CopyOptions populated = defaults.toBuilder()
                .ifNotExists(true)
                .ifMatch("\"m\"")
                .ifNoneMatch("\"nm\"")
                .ifVersionMatch("vm")
                .ifVersionNotMatch("vnm")
                .ifNotChanged(snapshot)
                .sourceVersion("sv1")
                .replaceMetadata(true)
                .userMetadata(userMetadata)
                .contentType("text/csv")
                .contentLanguage("fr-CA, en")
                .contentDisposition("attachment")
                .contentEncoding("gzip")
                .cacheControl("no-store")
                .sourceContentLengthHint(128L)
                .concurrent(4)
                .chunk(8192L)
                .build();
        CopyOptions copy = populated.toBuilder().build();
        assertThat(copy.ifNotExists).isTrue();
        assertThat(copy.ifMatch).isEqualTo("\"m\"");
        assertThat(copy.ifNoneMatch).isEqualTo("\"nm\"");
        assertThat(copy.ifVersionMatch).isEqualTo("vm");
        assertThat(copy.ifVersionNotMatch).isEqualTo("vnm");
        assertThat(copy.ifNotChanged).isSameAs(snapshot);
        assertThat(copy.sourceVersion).isEqualTo("sv1");
        assertThat(copy.replaceMetadata).isTrue();
        assertThat(copy.userMetadata).isEqualTo(userMetadata);
        assertThat(copy.contentType).isEqualTo("text/csv");
        assertThat(copy.contentLanguage).isEqualTo("fr-CA, en");
        assertThat(copy.contentDisposition).isEqualTo("attachment");
        assertThat(copy.contentEncoding).isEqualTo("gzip");
        assertThat(copy.cacheControl).isEqualTo("no-store");
        assertThat(copy.sourceContentLengthHint).isEqualTo(128L);
        assertThat(copy.concurrent).isEqualTo(4);
        assertThat(copy.chunk).isEqualTo(8192L);
    }

    @Test
    void testNullOptionsRejected() {
        try (AsyncOperator async = newFsOperator();
                Operator op = async.blocking()) {
            assertThatThrownBy(() -> op.copy("source", "target", null))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("options");
            assertThatThrownBy(() -> async.copy("source", "target", null))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("options");
        }
    }

    @Test
    void testDefaultAndExecutionOptionsCopyOnFs() {
        try (AsyncOperator async = newFsOperator();
                Operator op = async.blocking()) {
            op.write("source", SOURCE_CONTENT);
            op.write("target", TARGET_CONTENT);

            CopyOptions defaults = CopyOptions.builder().build();
            op.copy("source", "target", defaults);
            assertThat(op.read("target")).isEqualTo(SOURCE_CONTENT);

            op.write("target", TARGET_CONTENT);
            async.copy("source", "target", defaults).join();
            assertThat(async.read("target").join()).isEqualTo(SOURCE_CONTENT);

            CopyOptions tuned = CopyOptions.builder()
                    .concurrent(2)
                    .chunk(4)
                    .sourceContentLengthHint(0)
                    .build();
            op.copy("source", "tuned-sync", tuned);
            async.copy("source", "tuned-async", tuned).join();
            assertThat(op.read("tuned-sync")).isEqualTo(SOURCE_CONTENT);
            assertThat(op.read("tuned-async")).isEqualTo(SOURCE_CONTENT);

            assertThatThrownBy(() -> op.copy("missing", "dest", defaults))
                    .is(OpenDALExceptionCondition.ofSync(Code.NotFound));
            assertThatThrownBy(async.copy("missing", "dest", defaults)::join)
                    .is(OpenDALExceptionCondition.ofAsync(Code.NotFound));
        }
    }

    static Stream<CopyOptions> invalidExecutionOptions() {
        return Stream.of(
                CopyOptions.builder().concurrent(0).build(),
                CopyOptions.builder().concurrent(-1).build(),
                CopyOptions.builder().concurrent(-2).build(),
                CopyOptions.builder().chunk(0).build(),
                CopyOptions.builder().chunk(-2).build(),
                CopyOptions.builder().sourceContentLengthHint(-2).build());
    }

    @ParameterizedTest
    @MethodSource("invalidExecutionOptions")
    void testInvalidExecutionOptionsThrowAtCallTime(CopyOptions options) {
        try (AsyncOperator async = newFsOperator();
                Operator op = async.blocking()) {
            assertThatThrownBy(() -> op.copy("source", "target", options))
                    .is(OpenDALExceptionCondition.ofSync(Code.ConfigInvalid));
            assertThatThrownBy(() -> async.copy("source", "target", options))
                    .is(OpenDALExceptionCondition.ofSync(Code.ConfigInvalid));
        }
    }

    static Stream<Arguments> invalidMaps() {
        return Stream.of(
                Arguments.of("non-string value", "owner", 12345),
                Arguments.of("non-string key", 12345, "analytics"),
                Arguments.of("null value", "owner", null),
                Arguments.of("null key", null, "analytics"));
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private static Map<String, String> rawMapWith(Object key, Object value) {
        Map map = new HashMap();
        map.put(key, value);
        return (Map<String, String>) map;
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidMaps")
    void testInvalidUserMetadataMapEntriesThrowAtCallTime(String label, Object key, Object value) {
        CopyOptions options = CopyOptions.builder()
                .replaceMetadata(true)
                .userMetadata(rawMapWith(key, value))
                .build();
        try (AsyncOperator async = newFsOperator();
                Operator op = async.blocking()) {
            assertThatThrownBy(() -> op.copy("source", "target", options))
                    .as(label)
                    .is(OpenDALExceptionCondition.ofSync(Code.ConfigInvalid));
            assertThatThrownBy(() -> async.copy("source", "target", options))
                    .as(label)
                    .is(OpenDALExceptionCondition.ofSync(Code.ConfigInvalid));
        }
    }

    static Stream<Arguments> coreConfigInvalidOptions() {
        return Stream.of(
                Arguments.of(
                        "userMetadata without replaceMetadata",
                        CopyOptions.builder()
                                .userMetadata(Collections.singletonMap("k", "v"))
                                .build()),
                Arguments.of(
                        "contentType without replaceMetadata",
                        CopyOptions.builder().contentType("text/plain").build()),
                Arguments.of(
                        "contentLanguage without replaceMetadata",
                        CopyOptions.builder().contentLanguage("en").build()),
                Arguments.of(
                        "contentDisposition without replaceMetadata",
                        CopyOptions.builder().contentDisposition("attachment").build()),
                Arguments.of(
                        "contentEncoding without replaceMetadata",
                        CopyOptions.builder().contentEncoding("gzip").build()),
                Arguments.of(
                        "cacheControl without replaceMetadata",
                        CopyOptions.builder().cacheControl("no-store").build()),
                Arguments.of(
                        "ifNotChanged without identity",
                        CopyOptions.builder()
                                .ifNotChanged(Metadata.builder().build())
                                .build()));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("coreConfigInvalidOptions")
    void testCoreConfigInvalidOptions(String label, CopyOptions options) {
        try (AsyncOperator async = newFsOperator();
                Operator op = async.blocking()) {
            op.write("source", SOURCE_CONTENT);
            assertThatThrownBy(() -> op.copy("source", "target", options))
                    .as(label)
                    .is(OpenDALExceptionCondition.ofSync(Code.ConfigInvalid));
            assertThatThrownBy(async.copy("source", "target", options)::join)
                    .as(label)
                    .is(OpenDALExceptionCondition.ofAsync(Code.ConfigInvalid));
        }
    }

    static Stream<Arguments> unsupportedOptions() {
        return Stream.of(
                Arguments.of(
                        "ifNotExists", CopyOptions.builder().ifNotExists(true).build()),
                Arguments.of(
                        "ifMatch", CopyOptions.builder().ifMatch("\"etag\"").build()),
                Arguments.of(
                        "ifNoneMatch",
                        CopyOptions.builder().ifNoneMatch("\"etag\"").build()),
                Arguments.of(
                        "ifVersionMatch",
                        CopyOptions.builder().ifVersionMatch("v1").build()),
                Arguments.of(
                        "ifVersionNotMatch",
                        CopyOptions.builder().ifVersionNotMatch("v1").build()),
                Arguments.of(
                        "ifNotChanged with ETag ignoring out-of-range timestamp",
                        CopyOptions.builder()
                                .ifNotChanged(Metadata.builder()
                                        .etag("\"etag\"")
                                        .lastModified(Instant.MAX)
                                        .build())
                                .build()),
                Arguments.of(
                        "ifNotChanged with version",
                        CopyOptions.builder()
                                .ifNotChanged(Metadata.builder().version("v1").build())
                                .build()),
                Arguments.of(
                        "sourceVersion",
                        CopyOptions.builder().sourceVersion("v1").build()),
                Arguments.of(
                        "replaceMetadata",
                        CopyOptions.builder().replaceMetadata(true).build()),
                Arguments.of(
                        "replaceMetadata with empty userMetadata",
                        CopyOptions.builder()
                                .replaceMetadata(true)
                                .userMetadata(Collections.emptyMap())
                                .build()));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("unsupportedOptions")
    void testUnsupportedCopyOptionsOnFs(String label, CopyOptions options) {
        try (AsyncOperator async = newFsOperator();
                Operator op = async.blocking()) {
            op.write("source", SOURCE_CONTENT);
            op.write("target", TARGET_CONTENT);

            assertThatThrownBy(() -> op.copy("source", "target", options))
                    .as(label)
                    .is(OpenDALExceptionCondition.ofSync(Code.Unsupported));
            assertThatThrownBy(async.copy("source", "target", options)::join)
                    .as(label)
                    .is(OpenDALExceptionCondition.ofAsync(Code.Unsupported));
            assertThat(op.read("target")).isEqualTo(TARGET_CONTENT);
        }
    }

    @Test
    void testS3CopyOptionsReachRequest() throws Exception {
        AtomicInteger headCount = new AtomicInteger();
        List<Map<String, String>> capturedHeaders = new CopyOnWriteArrayList<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/bucket/", exchange -> {
            try {
                if ("HEAD".equals(exchange.getRequestMethod())) {
                    headCount.incrementAndGet();
                    exchange.getResponseHeaders().set("Connection", "close");
                    exchange.getResponseHeaders().set("Content-Length", "7");
                    exchange.getResponseHeaders().set("ETag", "\"src-etag\"");
                    exchange.sendResponseHeaders(200, -1);
                    return;
                }
                Map<String, String> headers = new HashMap<>();
                for (String name : new String[] {
                    "x-amz-copy-source",
                    "If-Match",
                    "If-None-Match",
                    "x-amz-metadata-directive",
                    "Content-Type",
                    "Content-Language",
                    "Content-Disposition",
                    "Content-Encoding",
                    "Cache-Control",
                    "x-amz-meta-owner"
                }) {
                    String value = exchange.getRequestHeaders().getFirst(name);
                    if (value != null) {
                        headers.put(name, value);
                    }
                }
                capturedHeaders.add(headers);
                if ("*".equals(headers.get("If-None-Match"))) {
                    exchange.sendResponseHeaders(412, -1);
                    return;
                }
                byte[] body = "<CopyObjectResult><ETag>\"new-etag\"</ETag></CopyObjectResult>"
                        .getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            } finally {
                exchange.close();
            }
        });
        server.start();
        try (AsyncOperator async = AsyncOperator.of(ServiceConfig.S3
                        .builder()
                        .bucket("bucket")
                        .region("us-east-1")
                        .skipSignature(true)
                        .endpoint("http://127.0.0.1:" + server.getAddress().getPort())
                        .build());
                Operator op = async.blocking()) {
            CopyOptions full = CopyOptions.builder()
                    .sourceVersion("v1")
                    .ifMatch("\"dest-etag\"")
                    .replaceMetadata(true)
                    .contentType("text/csv")
                    .contentLanguage("fr-CA, en")
                    .contentDisposition("attachment")
                    .contentEncoding("gzip")
                    .cacheControl("no-store")
                    .userMetadata(Collections.singletonMap("owner", "analytics"))
                    .sourceContentLengthHint(7L)
                    .build();
            op.copy("source", "target", full);
            async.copy("source", "target", full).join();

            CopyOptions snapshotMatch = CopyOptions.builder()
                    .ifNotChanged(Metadata.builder()
                            .etag("\"snap-etag\"")
                            .lastModified(Instant.MAX)
                            .build())
                    .sourceContentLengthHint(7L)
                    .build();
            async.copy("source", "target", snapshotMatch).join();

            CopyOptions createOnly = CopyOptions.builder()
                    .ifNotExists(true)
                    .sourceContentLengthHint(7L)
                    .build();
            assertThatThrownBy(() -> op.copy("source", "target", createOnly))
                    .is(OpenDALExceptionCondition.ofSync(Code.ConditionNotMatch));
            assertThatThrownBy(async.copy("source", "target", createOnly)::join)
                    .is(OpenDALExceptionCondition.ofAsync(Code.ConditionNotMatch));
        } finally {
            server.stop(0);
        }

        assertThat(headCount.get()).isZero();
        assertThat(capturedHeaders).hasSize(5);
        for (Map<String, String> headers : capturedHeaders.subList(0, 2)) {
            assertThat(headers)
                    .containsEntry("x-amz-copy-source", "bucket/source?versionId=v1")
                    .containsEntry("If-Match", "\"dest-etag\"")
                    .containsEntry("x-amz-metadata-directive", "REPLACE")
                    .containsEntry("Content-Type", "text/csv")
                    .containsEntry("Content-Language", "fr-CA, en")
                    .containsEntry("Content-Disposition", "attachment")
                    .containsEntry("Content-Encoding", "gzip")
                    .containsEntry("Cache-Control", "no-store")
                    .containsEntry("x-amz-meta-owner", "analytics");
        }
        assertThat(capturedHeaders.get(2))
                .containsEntry("x-amz-copy-source", "bucket/source")
                .containsEntry("If-Match", "\"snap-etag\"")
                .doesNotContainKey("x-amz-metadata-directive");
        assertThat(capturedHeaders.get(3)).containsEntry("If-None-Match", "*");
        assertThat(capturedHeaders.get(4)).containsEntry("If-None-Match", "*");
    }

    @Test
    void testGcsCopyVersionConditionsAndChunkReachRequest() throws Exception {
        List<String> queries = new CopyOnWriteArrayList<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
        server.createContext("/storage/v1/b/bucket/o/", exchange -> {
            try {
                exchange.getRequestBody().close();
                queries.add(exchange.getRequestURI().getQuery());
                byte[] body = ("{\"done\":true,\"totalBytesRewritten\":\"7\","
                                + "\"resource\":{\"size\":\"7\",\"generation\":\"20\"}}")
                        .getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            } finally {
                exchange.close();
            }
        });
        server.start();
        try (AsyncOperator async = AsyncOperator.of(ServiceConfig.Gcs.builder()
                        .bucket("bucket")
                        .endpoint(endpoint)
                        .skipSignature(true)
                        .build());
                Operator op = async.blocking()) {
            CopyOptions direct = CopyOptions.builder()
                    .sourceVersion("10")
                    .ifVersionMatch("17")
                    .ifVersionNotMatch("18")
                    .chunk(2 * 1024 * 1024L)
                    .build();
            op.copy("source", "target", direct);

            CopyOptions fromSnapshot = CopyOptions.builder()
                    .ifNotChanged(Metadata.builder()
                            .version("19")
                            .etag("\"etag\"")
                            .lastModified(Instant.MAX)
                            .build())
                    .build();
            async.copy("source", "target", fromSnapshot).join();
        } finally {
            server.stop(0);
        }

        assertThat(queries).hasSize(2);
        assertThat(queries.get(0))
                .contains(
                        "sourceGeneration=10",
                        "ifGenerationMatch=17",
                        "ifGenerationNotMatch=18",
                        "maxBytesRewrittenPerCall=2097152");
        assertThat(queries.get(1)).contains("ifGenerationMatch=19");
    }

    private AsyncOperator newFsOperator() {
        return AsyncOperator.of("fs", Collections.singletonMap("root", root.toString()));
    }
}
