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
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.apache.opendal.DeleteOptions;
import org.apache.opendal.DeleterOptions;
import org.apache.opendal.Entry;
import org.apache.opendal.ListOptions;
import org.apache.opendal.Metadata;
import org.apache.opendal.OpenDALException.Code;
import org.apache.opendal.Operator;
import org.apache.opendal.OperatorDeleter;
import org.apache.opendal.OperatorLister;
import org.apache.opendal.ServiceConfig;
import org.apache.opendal.test.condition.OpenDALExceptionCondition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class OperatorDeleterTest {
    @TempDir
    Path root;

    @Test
    void deleterOptionsDefaultsAndValidation() {
        DeleterOptions defaults = DeleterOptions.builder().build();
        assertThat(defaults.concurrent).isEqualTo(1);
        assertThat(defaults.toBuilder().concurrent(4).build().concurrent).isEqualTo(4);

        try (Operator op = Operator.of(ServiceConfig.Memory.builder().build())) {
            for (int invalid : new int[] {0, -1, Integer.MIN_VALUE}) {
                DeleterOptions options =
                        DeleterOptions.builder().concurrent(invalid).build();
                assertThatThrownBy(() -> op.createDeleter(options))
                        .is(OpenDALExceptionCondition.ofSync(Code.ConfigInvalid))
                        .hasMessageContaining("concurrent");
            }
            assertThatThrownBy(() -> op.createDeleter(null)).isInstanceOf(NullPointerException.class);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"memory", "fs"})
    void deletesStreamedPathsFromListerWithConcurrency(String scheme) {
        try (Operator op = newOperator(scheme)) {
            for (int i = 0; i < 16; i++) {
                op.write("staging/file-" + i + ".tmp", "payload-" + i);
            }
            op.write("staging/nested/deep.tmp", "deep");
            op.write("staging/dir.tmp/keep.txt", "keep-in-tmp-dir");
            op.write("staging/dir.tmp/nested.tmp", "delete-in-tmp-dir");
            op.write("staging/keep.txt", "keep");

            ListOptions listOptions =
                    ListOptions.builder().recursive(true).glob("**/*.tmp").build();
            DeleterOptions deleterOptions =
                    DeleterOptions.builder().concurrent(4).build();
            try (OperatorLister lister = op.createLister("staging/", listOptions);
                    OperatorDeleter deleter = op.createDeleter(deleterOptions)) {
                while (lister.hasNext()) {
                    Entry entry = lister.next();
                    if (entry.getMetadata().isFile()) {
                        deleter.delete(entry.getPath());
                    }
                }
                deleter.delete("staging/missing.tmp");
            }

            for (int i = 0; i < 16; i++) {
                final String path = "staging/file-" + i + ".tmp";
                assertThatThrownBy(() -> op.stat(path)).is(OpenDALExceptionCondition.ofSync(Code.NotFound));
            }
            assertThatThrownBy(() -> op.stat("staging/nested/deep.tmp"))
                    .is(OpenDALExceptionCondition.ofSync(Code.NotFound));
            assertThatThrownBy(() -> op.stat("staging/dir.tmp/nested.tmp"))
                    .is(OpenDALExceptionCondition.ofSync(Code.NotFound));
            assertThat(op.stat("staging/dir.tmp/").isDir()).isTrue();
            assertThat(op.stat("staging/dir.tmp/keep.txt").isFile()).isTrue();
            assertThat(op.stat("staging/keep.txt").isFile()).isTrue();

            try (OperatorDeleter empty = op.createDeleter()) {
                empty.flush();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"memory", "fs"})
    void deletesRecursivelyWithPerEntryOptions(String scheme) {
        try (Operator op = newOperator(scheme)) {
            op.write("tree/nested/file", "content");
            op.write("tree-sibling/file", "keep");

            try (OperatorDeleter deleter = op.createDeleter()) {
                deleter.delete("tree/", DeleteOptions.builder().recursive(true).build());
            }

            assertThatThrownBy(() -> op.stat("tree/nested/file")).is(OpenDALExceptionCondition.ofSync(Code.NotFound));
            assertThatThrownBy(() -> op.stat("tree/")).is(OpenDALExceptionCondition.ofSync(Code.NotFound));
            assertThat(op.stat("tree-sibling/file").isFile()).isTrue();
        }
    }

    static Stream<Arguments> unsupportedDeleteOptions() {
        return Stream.of(
                Arguments.of("version", DeleteOptions.builder().version("v1").build()),
                Arguments.of(
                        "ifMatch", DeleteOptions.builder().ifMatch("\"etag\"").build()),
                Arguments.of(
                        "ifNoneMatch",
                        DeleteOptions.builder().ifNoneMatch("\"etag\"").build()),
                Arguments.of(
                        "ifVersionMatch",
                        DeleteOptions.builder().ifVersionMatch("v1").build()),
                Arguments.of(
                        "ifVersionNotMatch",
                        DeleteOptions.builder().ifVersionNotMatch("v1").build()),
                Arguments.of(
                        "ifNotChanged with ETag",
                        DeleteOptions.builder()
                                .ifNotChanged(
                                        Metadata.builder().etag("\"etag\"").build())
                                .build()),
                Arguments.of(
                        "ifNotChanged with version",
                        DeleteOptions.builder()
                                .ifNotChanged(Metadata.builder().version("v1").build())
                                .build()));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("unsupportedDeleteOptions")
    void rejectsUnsupportedPerEntryOptions(String name, DeleteOptions options) {
        try (Operator op = Operator.of(ServiceConfig.Memory.builder().build())) {
            op.write("file", "content");
            try (OperatorDeleter deleter = op.createDeleter()) {
                assertThatThrownBy(() -> deleter.delete("file", options))
                        .is(OpenDALExceptionCondition.ofSync(Code.Unsupported));
            }
            assertThat(op.stat("file").isFile()).isTrue();
        }
    }

    @Test
    void rejectsInvalidPerEntryOptionsAndNullArguments() {
        try (Operator op = Operator.of(ServiceConfig.Memory.builder().build())) {
            op.write("file", "content");
            DeleteOptions missingIdentity =
                    DeleteOptions.builder().ifNotChanged(op.stat("file")).build();
            try (OperatorDeleter deleter = op.createDeleter()) {
                assertThatThrownBy(() -> deleter.delete("file", missingIdentity))
                        .is(OpenDALExceptionCondition.ofSync(Code.ConfigInvalid));
                assertThatThrownBy(() -> deleter.delete(null)).isInstanceOf(NullPointerException.class);
                assertThatThrownBy(() -> deleter.delete("file", null)).isInstanceOf(NullPointerException.class);
                // Deleter stays usable after validation rejections.
                deleter.delete("file");
            }
            assertThatThrownBy(() -> op.stat("file")).is(OpenDALExceptionCondition.ofSync(Code.NotFound));
        }
    }

    @Test
    void flushRetriesAfterFailureAndOutlivesOperator() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        List<String> bodies = Collections.synchronizedList(new ArrayList<>());
        List<String> paths = Collections.synchronizedList(new ArrayList<>());
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            try {
                int attempt = requests.incrementAndGet();
                String body = readBody(exchange.getRequestBody());
                bodies.add(body);
                paths.add(exchange.getRequestURI().getPath());
                if (attempt == 1) {
                    byte[] err = "<Error><Code>AccessDenied</Code><Message>denied</Message></Error>"
                            .getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(403, err.length);
                    exchange.getResponseBody().write(err);
                    return;
                }
                if ("DELETE".equals(exchange.getRequestMethod())) {
                    exchange.sendResponseHeaders(204, -1);
                    return;
                }
                String xml =
                        "<DeleteResult><Deleted><Key>a</Key></Deleted><Deleted><Key>b</Key></Deleted></DeleteResult>";
                byte[] resp = xml.getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, resp.length);
                exchange.getResponseBody().write(resp);
            } finally {
                exchange.close();
            }
        });
        server.start();
        try (Operator op = localS3Operator(server);
                OperatorDeleter deleter = op.createDeleter()) {
            deleter.delete("a");
            deleter.delete("b");
            // Closing the operator must leave the deleter usable.
            op.close();

            assertThatThrownBy(deleter::flush).is(OpenDALExceptionCondition.ofSync(Code.PermissionDenied));
            assertThat(deleter.isDisposed()).isFalse();

            // Retrying flush sends the retained failed batch again and succeeds.
            deleter.flush();
            assertThat(deleter.isDisposed()).isFalse();

            // The deleter remains open after flush for additional entries.
            deleter.delete("c");
            deleter.close();
            assertThat(deleter.isDisposed()).isTrue();
        } finally {
            server.stop(0);
        }
        assertThat(requests.get()).isEqualTo(3);
        assertThat(bodies.get(0)).contains("<Key>a</Key>").contains("<Key>b</Key>");
        assertThat(bodies.get(1)).contains("<Key>a</Key>").contains("<Key>b</Key>");
        assertThat(paths.get(2)).endsWith("/c");
    }

    @Test
    void closeAlwaysDisposesWhenFlushFails() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            try {
                requests.incrementAndGet();
                readBody(exchange.getRequestBody());
                byte[] err = "<Error><Code>AccessDenied</Code><Message>denied</Message></Error>"
                        .getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(403, err.length);
                exchange.getResponseBody().write(err);
            } finally {
                exchange.close();
            }
        });
        server.start();
        try (Operator op = localS3Operator(server)) {
            OperatorDeleter deleter = op.createDeleter();
            deleter.delete("a");
            assertThatThrownBy(deleter::close).is(OpenDALExceptionCondition.ofSync(Code.PermissionDenied));
            assertThat(deleter.isDisposed()).isTrue();
            // Second close is a no-op and must not issue another backend request.
            deleter.close();
            assertThat(requests.get()).isOne();
            assertThatThrownBy(() -> deleter.delete("b")).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(deleter::flush).isInstanceOf(IllegalStateException.class);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void doubleCloseAndUseAfterClose() {
        try (Operator op = Operator.of(ServiceConfig.Memory.builder().build())) {
            OperatorDeleter deleter = op.createDeleter();
            deleter.close();
            deleter.close();
            assertThat(deleter.isDisposed()).isTrue();
            assertThatThrownBy(() -> deleter.delete("file")).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(
                            () -> deleter.delete("file", DeleteOptions.builder().build()))
                    .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> deleter.delete(null)).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(deleter::flush).isInstanceOf(IllegalStateException.class);

            op.close();
            assertThatThrownBy(op::createDeleter).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> op.createDeleter(DeleterOptions.builder().build()))
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void overlappingCallsAreRejectedWithoutDisposingHandle() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            try {
                readBody(exchange.getRequestBody());
                started.countDown();
                if (resume.await(10, TimeUnit.SECONDS)) {
                    if ("DELETE".equals(exchange.getRequestMethod())) {
                        exchange.sendResponseHeaders(204, -1);
                    } else {
                        byte[] resp = "<DeleteResult><Deleted><Key>a</Key></Deleted></DeleteResult>"
                                .getBytes(StandardCharsets.UTF_8);
                        exchange.sendResponseHeaders(200, resp.length);
                        exchange.getResponseBody().write(resp);
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
            }
        });
        server.start();
        try (Operator op = localS3Operator(server);
                OperatorDeleter deleter = op.createDeleter()) {
            deleter.delete("a");
            CompletableFuture<Void> flushing = CompletableFuture.runAsync(deleter::flush);
            assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> deleter.delete("b")).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(deleter::flush).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(deleter::close).isInstanceOf(IllegalStateException.class);
            assertThat(deleter.isDisposed()).isFalse();
            resume.countDown();
            flushing.get(10, TimeUnit.SECONDS);
        } finally {
            resume.countDown();
            server.stop(0);
        }
    }

    private Operator newOperator(String scheme) {
        return Operator.of(
                scheme,
                "fs".equals(scheme) ? Collections.singletonMap("root", root.toString()) : Collections.emptyMap());
    }

    private static Operator localS3Operator(HttpServer server) {
        return Operator.of(ServiceConfig.S3
                .builder()
                .endpoint("http://127.0.0.1:" + server.getAddress().getPort())
                .bucket("delete-fixture")
                .region("us-east-1")
                .skipSignature(true)
                .disableConfigLoad(true)
                .disableEc2Metadata(true)
                .build());
    }

    private static String readBody(InputStream in) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buf = new byte[1024];
        int n;
        while ((n = in.read(buf)) != -1) {
            out.write(buf, 0, n);
        }
        return new String(out.toByteArray(), StandardCharsets.UTF_8);
    }
}
