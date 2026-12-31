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
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.ComposeOptions;
import org.apache.opendal.ComposeSource;
import org.apache.opendal.ComposeSourceOptions;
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

@Timeout(15)
public class ComposeOptionsTest {
    @TempDir
    Path root;

    @Test
    void testBuilderDefaultsToBuilderAndComposeSource() {
        ComposeOptions defaults = ComposeOptions.builder().build();
        assertThat(defaults.cacheControl).isNull();
        assertThat(defaults.contentType).isNull();
        assertThat(defaults.contentDisposition).isNull();
        assertThat(defaults.contentEncoding).isNull();
        assertThat(defaults.userMetadata).isNull();
        assertThat(defaults.ifMatch).isNull();
        assertThat(defaults.ifNoneMatch).isNull();
        assertThat(defaults.ifVersionMatch).isNull();
        assertThat(defaults.ifVersionNotMatch).isNull();
        assertThat(defaults.ifNotExists).isFalse();
        assertThat(defaults.ifNotChanged).isNull();
        assertThat(defaults.concurrent).isEqualTo(1);

        Metadata snapshot = Metadata.builder().etag("\"etag\"").version("v1").build();
        Map<String, String> userMetadata = Collections.singletonMap("pipeline", "rollup");
        ComposeOptions populated = defaults.toBuilder()
                .cacheControl("no-store")
                .contentType("application/x-ndjson")
                .contentDisposition("attachment")
                .contentEncoding("gzip")
                .userMetadata(userMetadata)
                .ifMatch("\"m\"")
                .ifNoneMatch("\"nm\"")
                .ifVersionMatch("vm")
                .ifVersionNotMatch("vnm")
                .ifNotExists(true)
                .ifNotChanged(snapshot)
                .concurrent(4)
                .build();
        ComposeOptions copy = populated.toBuilder().build();
        assertThat(copy.cacheControl).isEqualTo("no-store");
        assertThat(copy.contentType).isEqualTo("application/x-ndjson");
        assertThat(copy.contentDisposition).isEqualTo("attachment");
        assertThat(copy.contentEncoding).isEqualTo("gzip");
        assertThat(copy.userMetadata).isEqualTo(userMetadata);
        assertThat(copy.ifMatch).isEqualTo("\"m\"");
        assertThat(copy.ifNoneMatch).isEqualTo("\"nm\"");
        assertThat(copy.ifVersionMatch).isEqualTo("vm");
        assertThat(copy.ifVersionNotMatch).isEqualTo("vnm");
        assertThat(copy.ifNotExists).isTrue();
        assertThat(copy.ifNotChanged).isSameAs(snapshot);
        assertThat(copy.concurrent).isEqualTo(4);

        ComposeSourceOptions sourceDefaults = ComposeSourceOptions.builder().build();
        assertThat(sourceDefaults.version).isNull();
        assertThat(sourceDefaults.ifMatch).isNull();
        assertThat(sourceDefaults.ifNotChanged).isNull();

        ComposeSourceOptions sourcePopulated = sourceDefaults.toBuilder()
                .version("sv1")
                .ifMatch("\"src-etag\"")
                .ifNotChanged(snapshot)
                .build();
        ComposeSourceOptions sourceCopy = sourcePopulated.toBuilder().build();
        assertThat(sourceCopy.version).isEqualTo("sv1");
        assertThat(sourceCopy.ifMatch).isEqualTo("\"src-etag\"");
        assertThat(sourceCopy.ifNotChanged).isSameAs(snapshot);

        ComposeSource plain = ComposeSource.of("part-0");
        assertThat(plain.path).isEqualTo("part-0");
        assertThat(plain.getPath()).isEqualTo("part-0");
        assertThat(plain.options).isNotNull();
        assertThat(plain.getOptions()).isSameAs(plain.options);
        assertThat(plain.options.version).isNull();
        assertThat(plain.options.ifMatch).isNull();
        assertThat(plain.options.ifNotChanged).isNull();

        ComposeSource nullOptions = new ComposeSource("part-1", null);
        assertThat(nullOptions.options).isNotNull();
        assertThat(nullOptions.options.version).isNull();

        ComposeSource withOptions = ComposeSource.of("part-2", sourcePopulated);
        assertThat(withOptions.path).isEqualTo("part-2");
        assertThat(withOptions.options).isSameAs(sourcePopulated);

        assertThatThrownBy(() -> new ComposeSource(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("path");
        assertThatThrownBy(() -> ComposeSource.of(null, sourcePopulated))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("path");
    }

    @Test
    @SuppressWarnings({"rawtypes", "unchecked"})
    void testNullAndInvalidArgumentsRejected() {
        List<String> validPaths = Arrays.asList("a", "b");
        List<ComposeSource> validSources = Arrays.asList(ComposeSource.of("a"), ComposeSource.of("b"));
        ComposeOptions defaults = ComposeOptions.builder().build();
        List<String> listWithNullPath = Collections.singletonList(null);
        List<ComposeSource> listWithNullSource = Collections.singletonList(null);
        List rawWrongType = Collections.singletonList(12345);

        try (AsyncOperator async = AsyncOperator.of("memory", Collections.emptyMap());
                Operator op = async.blocking()) {
            assertThatThrownBy(() -> op.compose(null, "target"))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("sources");
            assertThatThrownBy(() -> op.compose(validPaths, null))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("target");
            assertThatThrownBy(() -> op.compose(validPaths, "target", null))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("options");
            assertThatThrownBy(() -> op.compose(listWithNullPath, "target", defaults))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("sources[0]");
            assertThatThrownBy(() -> op.compose((List<String>) rawWrongType, "target", defaults))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("sources[0] must be a String");

            assertThatThrownBy(() -> async.compose(null, "target"))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("sources");
            assertThatThrownBy(() -> async.compose(validPaths, null))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("target");
            assertThatThrownBy(() -> async.compose(validPaths, "target", null))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("options");
            assertThatThrownBy(() -> async.compose(listWithNullPath, "target", defaults))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("sources[0]");
            assertThatThrownBy(() -> async.compose((List<String>) rawWrongType, "target", defaults))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("sources[0] must be a String");

            assertThatThrownBy(() -> op.composeSources(null, "target"))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("sources");
            assertThatThrownBy(() -> op.composeSources(validSources, null))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("target");
            assertThatThrownBy(() -> op.composeSources(validSources, "target", null))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("options");
            assertThatThrownBy(() -> op.composeSources(listWithNullSource, "target", defaults))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("sources[0]");
            assertThatThrownBy(() -> op.composeSources((List<ComposeSource>) rawWrongType, "target", defaults))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("sources[0] must be a ComposeSource");

            assertThatThrownBy(() -> async.composeSources(null, "target"))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("sources");
            assertThatThrownBy(() -> async.composeSources(validSources, null))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("target");
            assertThatThrownBy(() -> async.composeSources(validSources, "target", null))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("options");
            assertThatThrownBy(() -> async.composeSources(listWithNullSource, "target", defaults))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("sources[0]");
            assertThatThrownBy(() -> async.composeSources((List<ComposeSource>) rawWrongType, "target", defaults))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("sources[0] must be a ComposeSource");
        }
    }

    static Stream<ComposeOptions> invalidExecutionOptions() {
        return Stream.of(
                ComposeOptions.builder().concurrent(0).build(),
                ComposeOptions.builder().concurrent(-1).build(),
                ComposeOptions.builder().concurrent(-2).build());
    }

    @ParameterizedTest
    @MethodSource("invalidExecutionOptions")
    void testInvalidExecutionOptionsThrowAtCallTime(ComposeOptions options) {
        List<String> paths = Arrays.asList("a", "b");
        List<ComposeSource> sources = Arrays.asList(ComposeSource.of("a"), ComposeSource.of("b"));
        try (AsyncOperator async = AsyncOperator.of("memory", Collections.emptyMap());
                Operator op = async.blocking()) {
            assertThatThrownBy(() -> op.compose(paths, "target", options))
                    .is(OpenDALExceptionCondition.ofSync(Code.ConfigInvalid));
            assertThatThrownBy(() -> async.compose(paths, "target", options))
                    .is(OpenDALExceptionCondition.ofSync(Code.ConfigInvalid));
            assertThatThrownBy(() -> op.composeSources(sources, "target", options))
                    .is(OpenDALExceptionCondition.ofSync(Code.ConfigInvalid));
            assertThatThrownBy(() -> async.composeSources(sources, "target", options))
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
        ComposeOptions options =
                ComposeOptions.builder().userMetadata(rawMapWith(key, value)).build();
        List<String> paths = Arrays.asList("a", "b");
        List<ComposeSource> sources = Arrays.asList(ComposeSource.of("a"), ComposeSource.of("b"));
        try (AsyncOperator async = AsyncOperator.of("memory", Collections.emptyMap());
                Operator op = async.blocking()) {
            assertThatThrownBy(() -> op.compose(paths, "target", options))
                    .as(label)
                    .is(OpenDALExceptionCondition.ofSync(Code.ConfigInvalid));
            assertThatThrownBy(() -> async.compose(paths, "target", options))
                    .as(label)
                    .is(OpenDALExceptionCondition.ofSync(Code.ConfigInvalid));
            assertThatThrownBy(() -> op.composeSources(sources, "target", options))
                    .as(label)
                    .is(OpenDALExceptionCondition.ofSync(Code.ConfigInvalid));
            assertThatThrownBy(() -> async.composeSources(sources, "target", options))
                    .as(label)
                    .is(OpenDALExceptionCondition.ofSync(Code.ConfigInvalid));
        }
    }

    @Test
    void testUnsupportedAndCoreValidationOnMemoryAndFs() {
        List<String> paths = Arrays.asList("a", "b");
        List<ComposeSource> sources = Arrays.asList(ComposeSource.of("a"), ComposeSource.of("b"));
        ComposeOptions missingIdentity = ComposeOptions.builder()
                .ifNotChanged(Metadata.builder().build())
                .build();

        for (AsyncOperator async : Arrays.asList(
                AsyncOperator.of("memory", Collections.emptyMap()),
                AsyncOperator.of("fs", Collections.singletonMap("root", root.toString())))) {
            try (AsyncOperator managedAsync = async;
                    Operator op = managedAsync.blocking()) {
                assertThat(op.info.capability.compose).isFalse();

                assertThatThrownBy(() -> op.compose(paths, "target"))
                        .is(OpenDALExceptionCondition.ofSync(Code.Unsupported));
                assertThatThrownBy(managedAsync.compose(paths, "target")::join)
                        .is(OpenDALExceptionCondition.ofAsync(Code.Unsupported));
                assertThatThrownBy(() -> op.composeSources(sources, "target"))
                        .is(OpenDALExceptionCondition.ofSync(Code.Unsupported));
                assertThatThrownBy(managedAsync.composeSources(sources, "target")::join)
                        .is(OpenDALExceptionCondition.ofAsync(Code.Unsupported));

                assertThatThrownBy(() -> op.compose(paths, "dir/"))
                        .is(OpenDALExceptionCondition.ofSync(Code.IsADirectory));
                assertThatThrownBy(managedAsync.compose(paths, "dir/")::join)
                        .is(OpenDALExceptionCondition.ofAsync(Code.IsADirectory));

                assertThatThrownBy(() -> op.compose(paths, "target", missingIdentity))
                        .is(OpenDALExceptionCondition.ofSync(Code.ConfigInvalid));
                assertThatThrownBy(managedAsync.compose(paths, "target", missingIdentity)::join)
                        .is(OpenDALExceptionCondition.ofAsync(Code.ConfigInvalid));
            }
        }
    }

    @Test
    void testGcsComposeOptionsAndSourcesReachRequest() throws Exception {
        List<CapturedRequest> requests = new CopyOnWriteArrayList<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
        server.createContext("/storage/v1/b/bucket/o/", exchange -> {
            try {
                String method = exchange.getRequestMethod();
                String path = exchange.getRequestURI().getRawPath();
                String query = exchange.getRequestURI().getQuery();
                String body = readAllUtf8(exchange.getRequestBody());
                requests.add(new CapturedRequest(method, path, query, body));

                if ("ifGenerationMatch=0".equals(query) && path.endsWith("conflict.bin/compose")) {
                    byte[] err = ("{\"error\":{\"code\":412,\"message\":\"condition failed\","
                                    + "\"errors\":[{\"reason\":\"conditionNotMet\"}]}}")
                            .getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(412, err.length);
                    exchange.getResponseBody().write(err);
                    return;
                }

                byte[] response = ("{\"size\":\"42\",\"generation\":\"99\",\"etag\":\"\\\"composed-etag\\\"\","
                                + "\"contentType\":\"application/x-ndjson\","
                                + "\"metadata\":{\"pipeline\":\"rollup\"}}")
                        .getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, response.length);
                exchange.getResponseBody().write(response);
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
            Metadata basic = op.compose(Arrays.asList("part-a", "part-b"), "out/combined.bin");
            assertThat(basic.getContentLength()).isEqualTo(42L);
            assertThat(basic.getVersion()).isEqualTo("99");
            assertThat(basic.getEtag()).isEqualTo("\"composed-etag\"");
            assertThat(basic.getContentType()).isEqualTo("application/x-ndjson");
            assertThat(basic.getUserMetadata()).containsEntry("pipeline", "rollup");

            ComposeOptions full = ComposeOptions.builder()
                    .cacheControl("no-store")
                    .contentType("application/x-ndjson")
                    .contentDisposition("attachment")
                    .contentEncoding("gzip")
                    .userMetadata(Collections.singletonMap("pipeline", "rollup"))
                    .ifVersionMatch("17")
                    .concurrent(2)
                    .build();
            Metadata fullMeta = async.compose(Arrays.asList("part-a", "part-b"), "out/full.bin", full)
                    .join();
            assertThat(fullMeta.getContentLength()).isEqualTo(42L);
            assertThat(fullMeta.getVersion()).isEqualTo("99");

            ComposeOptions fromSnapshot = ComposeOptions.builder()
                    .ifNotChanged(Metadata.builder()
                            .version("42")
                            .etag("\"snap-etag\"")
                            .lastModified(Instant.MAX)
                            .build())
                    .build();
            op.compose(Collections.singletonList("part-a"), "out/snap.bin", fromSnapshot);

            List<ComposeSource> sources = Arrays.asList(
                    ComposeSource.of(
                            "part-a",
                            ComposeSourceOptions.builder().version("11").build()),
                    ComposeSource.of(
                            "part-b",
                            ComposeSourceOptions.builder()
                                    .ifNotChanged(Metadata.builder()
                                            .version("22")
                                            .etag("\"src-etag\"")
                                            .lastModified(Instant.MAX)
                                            .build())
                                    .build()),
                    ComposeSource.of("part-c"));
            Metadata composedSync = op.composeSources(sources, "out/sources-sync.bin", full);
            Metadata composedAsync =
                    async.composeSources(sources, "out/sources-async.bin", full).join();
            assertThat(composedSync.getVersion()).isEqualTo("99");
            assertThat(composedAsync.getVersion()).isEqualTo("99");

            ComposeOptions createOnly =
                    ComposeOptions.builder().ifNotExists(true).build();
            assertThatThrownBy(() -> op.compose(Arrays.asList("part-a"), "out/conflict.bin", createOnly))
                    .is(OpenDALExceptionCondition.ofSync(Code.ConditionNotMatch));
            assertThatThrownBy(async.compose(Arrays.asList("part-a"), "out/conflict.bin", createOnly)::join)
                    .is(OpenDALExceptionCondition.ofAsync(Code.ConditionNotMatch));

            assertThatThrownBy(() -> op.compose(Collections.emptyList(), "out/empty.bin"))
                    .is(OpenDALExceptionCondition.ofSync(Code.ConfigInvalid));
            assertThatThrownBy(async.compose(Collections.emptyList(), "out/empty.bin")::join)
                    .is(OpenDALExceptionCondition.ofAsync(Code.ConfigInvalid));

            assertThatThrownBy(() -> op.compose(Collections.singletonList("same.bin"), "same.bin"))
                    .is(OpenDALExceptionCondition.ofSync(Code.IsSameFile));
            assertThatThrownBy(async.compose(Collections.singletonList("same.bin"), "same.bin")::join)
                    .is(OpenDALExceptionCondition.ofAsync(Code.IsSameFile));

            assertThatThrownBy(() -> op.composeSources(
                            Collections.singletonList(ComposeSource.of(
                                    "part-a",
                                    ComposeSourceOptions.builder()
                                            .ifNotChanged(Metadata.builder().build())
                                            .build())),
                            "out/invalid-src.bin"))
                    .is(OpenDALExceptionCondition.ofSync(Code.ConfigInvalid));

            assertThatThrownBy(() -> op.composeSources(
                            Collections.singletonList(ComposeSource.of(
                                    "part-a",
                                    ComposeSourceOptions.builder()
                                            .ifMatch("\"src-etag\"")
                                            .build())),
                            "out/unsupported-src.bin"))
                    .is(OpenDALExceptionCondition.ofSync(Code.Unsupported));

            ComposeOptions unsupportedDestIfMatch =
                    ComposeOptions.builder().ifMatch("\"etag\"").build();
            assertThatThrownBy(() -> op.compose(Arrays.asList("part-a"), "out/unsupported.bin", unsupportedDestIfMatch))
                    .is(OpenDALExceptionCondition.ofSync(Code.Unsupported));

            ComposeOptions conflictingSnapshot = ComposeOptions.builder()
                    .ifVersionMatch("17")
                    .ifNotChanged(Metadata.builder().version("18").build())
                    .build();
            assertThatThrownBy(() -> op.compose(Arrays.asList("part-a"), "out/conflict-cond.bin", conflictingSnapshot))
                    .is(OpenDALExceptionCondition.ofSync(Code.ConditionNotMatch));
        } finally {
            server.stop(0);
        }

        assertThat(requests).hasSize(7);
        assertThat(requests.get(0).method).isEqualTo("POST");
        assertThat(requests.get(0).path).isEqualTo("/storage/v1/b/bucket/o/out%2Fcombined.bin/compose");
        assertThat(requests.get(0).query).isNull();
        assertThat(requests.get(0).body).contains("\"sourceObjects\":[{\"name\":\"part-a\"},{\"name\":\"part-b\"}]");

        assertThat(requests.get(1).path).isEqualTo("/storage/v1/b/bucket/o/out%2Ffull.bin/compose");
        assertThat(requests.get(1).query).isEqualTo("ifGenerationMatch=17");
        assertThat(requests.get(1).body)
                .contains(
                        "\"sourceObjects\":[{\"name\":\"part-a\"},{\"name\":\"part-b\"}]",
                        "\"cacheControl\":\"no-store\"",
                        "\"contentType\":\"application/x-ndjson\"",
                        "\"contentDisposition\":\"attachment\"",
                        "\"contentEncoding\":\"gzip\"",
                        "\"metadata\":{\"pipeline\":\"rollup\"}");

        assertThat(requests.get(2).path).isEqualTo("/storage/v1/b/bucket/o/out%2Fsnap.bin/compose");
        assertThat(requests.get(2).query).isEqualTo("ifGenerationMatch=42");
        assertThat(requests.get(2).body).contains("\"sourceObjects\":[{\"name\":\"part-a\"}]");

        for (CapturedRequest req : Arrays.asList(requests.get(3), requests.get(4))) {
            assertThat(req.query).isEqualTo("ifGenerationMatch=17");
            assertThat(req.body)
                    .contains("\"sourceObjects\":["
                            + "{\"name\":\"part-a\",\"generation\":\"11\"},"
                            + "{\"name\":\"part-b\",\"generation\":\"22\"},"
                            + "{\"name\":\"part-c\"}]");
        }

        assertThat(requests.get(5).query).isEqualTo("ifGenerationMatch=0");
        assertThat(requests.get(5).body).contains("\"sourceObjects\":[{\"name\":\"part-a\"}]");
        assertThat(requests.get(6).query).isEqualTo("ifGenerationMatch=0");
        assertThat(requests.get(6).body).contains("\"sourceObjects\":[{\"name\":\"part-a\"}]");
    }

    @Test
    void testGcsTreeComposeWithMoreThan32Sources() throws Exception {
        List<CapturedRequest> composeRequests = new CopyOnWriteArrayList<>();
        List<CapturedRequest> deleteRequests = new CopyOnWriteArrayList<>();
        AtomicInteger generation = new AtomicInteger(100);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
        server.createContext("/storage/v1/b/bucket/o/", exchange -> {
            try {
                String method = exchange.getRequestMethod();
                String path = exchange.getRequestURI().getRawPath();
                String query = exchange.getRequestURI().getQuery();
                String body = readAllUtf8(exchange.getRequestBody());
                if ("DELETE".equals(method)) {
                    deleteRequests.add(new CapturedRequest(method, path, query, body));
                    exchange.sendResponseHeaders(204, -1);
                    return;
                }
                composeRequests.add(new CapturedRequest(method, path, query, body));
                int gen = generation.incrementAndGet();
                byte[] response =
                        ("{\"size\":\"340\",\"generation\":\"" + gen + "\"}").getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, response.length);
                exchange.getResponseBody().write(response);
            } finally {
                exchange.close();
            }
        });
        server.start();

        List<String> sources = new ArrayList<>();
        for (int i = 0; i < 34; i++) {
            sources.add("part-" + i);
        }
        try (AsyncOperator async = AsyncOperator.of(ServiceConfig.Gcs.builder()
                        .bucket("bucket")
                        .endpoint(endpoint)
                        .skipSignature(true)
                        .build());
                Operator op = async.blocking()) {
            Metadata result = op.compose(
                    sources,
                    "out/tree.bin",
                    ComposeOptions.builder().concurrent(2).build());
            assertThat(result.getContentLength()).isEqualTo(340L);
            assertThat(result.getVersion()).isEqualTo("102");
        } finally {
            server.stop(0);
        }

        assertThat(composeRequests).hasSize(2);
        CapturedRequest intermediateReq = composeRequests.get(0);
        CapturedRequest finalReq = composeRequests.get(1);

        assertThat(intermediateReq.path)
                .startsWith("/storage/v1/b/bucket/o/__opendal%2Fcompose%2F")
                .endsWith("/compose");
        assertThat(intermediateReq.query).isEqualTo("ifGenerationMatch=0");
        StringBuilder expectedFirstBatch = new StringBuilder("\"sourceObjects\":[");
        for (int i = 0; i < 32; i++) {
            if (i > 0) {
                expectedFirstBatch.append(',');
            }
            expectedFirstBatch.append("{\"name\":\"part-").append(i).append("\"}");
        }
        expectedFirstBatch.append(']');
        assertThat(intermediateReq.body).contains(expectedFirstBatch.toString());

        String encodedIntermediate = intermediateReq.path.substring(
                "/storage/v1/b/bucket/o/".length(), intermediateReq.path.length() - "/compose".length());
        String intermediateName = encodedIntermediate.replace("%2F", "/");
        assertThat(finalReq.path).isEqualTo("/storage/v1/b/bucket/o/out%2Ftree.bin/compose");
        assertThat(finalReq.query).isNull();
        assertThat(finalReq.body)
                .contains("\"sourceObjects\":["
                        + "{\"name\":\"" + intermediateName + "\",\"generation\":\"101\"},"
                        + "{\"name\":\"part-32\"},"
                        + "{\"name\":\"part-33\"}]");

        assertThat(deleteRequests).hasSize(1);
        assertThat(deleteRequests.get(0).path).isEqualTo("/storage/v1/b/bucket/o/" + encodedIntermediate);
        assertThat(deleteRequests.get(0).query).isEqualTo("ifGenerationMatch=101");
    }

    private static String readAllUtf8(InputStream in) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buf = new byte[1024];
        int n;
        while ((n = in.read(buf)) != -1) {
            out.write(buf, 0, n);
        }
        return new String(out.toByteArray(), StandardCharsets.UTF_8);
    }

    private static final class CapturedRequest {
        final String method;
        final String path;
        final String query;
        final String body;

        CapturedRequest(String method, String path, String query, String body) {
            this.method = method;
            this.path = path;
            this.query = query;
            this.body = body;
        }
    }
}
