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
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.Metadata;
import org.apache.opendal.OpenDALException.Code;
import org.apache.opendal.Operator;
import org.apache.opendal.OperatorOutputStream;
import org.apache.opendal.PresignedRequest;
import org.apache.opendal.ServiceConfig;
import org.apache.opendal.StatOptions;
import org.apache.opendal.WriteChecksum;
import org.apache.opendal.WriteOptions;
import org.apache.opendal.test.condition.OpenDALExceptionCondition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

@Timeout(10)
public class WriteOptionsTest {
    private static final String CONTENT_LANGUAGE = "fr-CA, en";
    private static final byte[] CONTENT = "content".getBytes(StandardCharsets.UTF_8);
    private static final Duration PRESIGN_EXPIRY = Duration.ofMinutes(1);

    @TempDir
    Path root;

    @Test
    void testWriteMetadataOnMemory() {
        try (AsyncOperator async =
                        AsyncOperator.of(ServiceConfig.Memory.builder().build());
                Operator op = async.blocking()) {
            WriteOptions cache =
                    WriteOptions.builder().cacheControl("max-age=3600").build();
            op.write("cache", CONTENT, cache);
            assertThat(op.stat("cache").getCacheControl()).isEqualTo("max-age=3600");
            op.write(
                    "type",
                    CONTENT,
                    WriteOptions.builder().contentType("application/json").build());
            assertThat(op.stat("type").getContentType()).isEqualTo("application/json");
            String disposition = "attachment; filename=\"test.txt\"";
            op.write(
                    "disposition",
                    CONTENT,
                    WriteOptions.builder().contentDisposition(disposition).build());
            assertThat(op.stat("disposition").getContentDisposition()).isEqualTo(disposition);
            async.write("async", CONTENT, cache).join();
            assertThat(async.stat("async").join().getCacheControl()).isEqualTo("max-age=3600");
        }
    }

    @Test
    void testContentLanguageRoundTripOnMemory() throws Exception {
        try (AsyncOperator async =
                        AsyncOperator.of(ServiceConfig.Memory.builder().build());
                Operator op = async.blocking()) {
            WriteOptions options =
                    WriteOptions.builder().contentLanguage(CONTENT_LANGUAGE).build();

            op.write("blocking", CONTENT, options);
            assertThat(op.stat("blocking").contentLanguage).isEqualTo(CONTENT_LANGUAGE);
            async.write("async", CONTENT, options).join();
            assertThat(async.stat("async").join().contentLanguage).isEqualTo(CONTENT_LANGUAGE);
            try (OperatorOutputStream out = op.createOutputStream("stream", options)) {
                out.write(CONTENT);
            }
            assertThat(op.stat("stream").contentLanguage).isEqualTo(CONTENT_LANGUAGE);
        }
    }

    @Test
    void testContentLanguageIsBestEffortOnFilesystem() {
        try (AsyncOperator fs = AsyncOperator.of(
                        ServiceConfig.Fs.builder().root(root.toString()).build());
                Operator op = fs.blocking()) {
            WriteOptions options =
                    WriteOptions.builder().contentLanguage(CONTENT_LANGUAGE).build();
            op.write("file", CONTENT, options);
            assertThat(op.read("file")).containsExactly(CONTENT);
        }
    }

    static Stream<WriteOptions> invalidOptions() {
        return Stream.of(
                WriteOptions.builder().concurrent(0).build(),
                WriteOptions.builder().concurrent(-1).build(),
                WriteOptions.builder().concurrent(-2).build(),
                WriteOptions.builder().chunk(0).build(),
                WriteOptions.builder().chunk(-2).build(),
                WriteOptions.builder().expires(Duration.ZERO).build(),
                WriteOptions.builder().expires(Duration.ofSeconds(-1)).build(),
                WriteOptions.builder().expires(Duration.ofNanos(-1)).build(),
                WriteOptions.builder()
                        .checksum(WriteChecksum.algorithm("unknown"))
                        .build(),
                WriteOptions.builder()
                        .checksum(WriteChecksum.algorithm("CRC32C"))
                        .build(),
                WriteOptions.builder().checksum(WriteChecksum.algorithm("any")).build(),
                WriteOptions.builder()
                        .checksum(WriteChecksum.expected("unknown", new byte[4]))
                        .build());
    }

    @ParameterizedTest
    @MethodSource("invalidOptions")
    void testInvalidOptionsThrowAtCallTime(WriteOptions options) {
        try (AsyncOperator async =
                        AsyncOperator.of(ServiceConfig.Memory.builder().build());
                Operator op = async.blocking()) {
            assertThatThrownBy(() -> op.write("file", CONTENT, options))
                    .is(OpenDALExceptionCondition.ofSync(Code.ConfigInvalid));
            assertThatThrownBy(() -> async.write("file", CONTENT, options))
                    .is(OpenDALExceptionCondition.ofSync(Code.ConfigInvalid));
            assertThatThrownBy(() -> op.createOutputStream("file", options))
                    .is(OpenDALExceptionCondition.ofSync(Code.ConfigInvalid));
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {-1, 4})
    void testValidChunkAndConcurrent(long chunk) {
        try (AsyncOperator async =
                        AsyncOperator.of(ServiceConfig.Memory.builder().build());
                Operator op = async.blocking()) {
            WriteOptions options =
                    WriteOptions.builder().concurrent(2).chunk(chunk).build();
            op.write("blocking", CONTENT, options);
            async.write("async", CONTENT, options).join();
            assertThat(op.read("blocking")).containsExactly(CONTENT);
            assertThat(async.read("async").join()).containsExactly(CONTENT);
        }
    }

    @Test
    void testIfNotChangedRequiresMetadataIdentity() {
        try (AsyncOperator async =
                        AsyncOperator.of(ServiceConfig.Memory.builder().build());
                Operator op = async.blocking()) {
            WriteOptions options = WriteOptions.builder()
                    .ifNotChanged(Metadata.builder().build())
                    .build();
            assertThatThrownBy(() -> op.write("file", CONTENT, options))
                    .is(OpenDALExceptionCondition.ofSync(Code.ConfigInvalid));
            assertThatThrownBy(async.write("file", CONTENT, options)::join)
                    .is(OpenDALExceptionCondition.ofAsync(Code.ConfigInvalid));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"memory", "fs"})
    void testUnsupportedConditionsAndExpires(String scheme) {
        ServiceConfig config = "memory".equals(scheme)
                ? ServiceConfig.Memory.builder().build()
                : ServiceConfig.Fs.builder().root(root.toString()).build();
        try (AsyncOperator async = AsyncOperator.of(config);
                Operator op = async.blocking()) {
            assertThat(op.info.capability.writeWithIfVersionMatch).isFalse();
            assertThat(op.info.capability.writeWithIfVersionNotMatch).isFalse();
            assertThat(op.info.capability.writeWithIfMatch).isFalse();
            assertThat(op.info.capability.writeWithExpires).isFalse();

            op.write("file", CONTENT);
            Metadata snapshot = Metadata.builder()
                    .etag("\"etag\"")
                    .lastModified(Instant.MAX)
                    .build();
            for (WriteOptions options : new WriteOptions[] {
                WriteOptions.builder().ifVersionMatch("17").build(),
                WriteOptions.builder().ifVersionNotMatch("18").build(),
                WriteOptions.builder().ifNotChanged(snapshot).build(),
                WriteOptions.builder().expires(Duration.ofNanos(1)).build(),
                WriteOptions.builder()
                        .expires(Duration.ofSeconds(Long.MAX_VALUE, 999_999_999))
                        .build()
            }) {
                assertThatThrownBy(() -> op.write("file", "updated", options))
                        .is(OpenDALExceptionCondition.ofSync(Code.Unsupported));
                assertThatThrownBy(async.write("file", "updated", options)::join)
                        .is(OpenDALExceptionCondition.ofAsync(Code.Unsupported));
            }
            assertThat(op.read("file")).isEqualTo(CONTENT);
        }
    }

    @Test
    void testVersionConditionsReachGcsUploadRequest() throws Exception {
        List<String> queries = new CopyOnWriteArrayList<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
        server.createContext("/upload/storage/v1/b/bucket/o", exchange -> {
            try {
                exchange.getRequestBody().close();
                queries.add(exchange.getRequestURI().getQuery());
                byte[] metadata = "{\"size\":\"7\",\"generation\":\"20\"}".getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, metadata.length);
                exchange.getResponseBody().write(metadata);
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
            assertThat(op.info.capability.writeWithIfVersionMatch).isTrue();
            assertThat(op.info.capability.writeWithIfVersionNotMatch).isTrue();
            WriteOptions direct = WriteOptions.builder()
                    .ifVersionMatch("17")
                    .ifVersionNotMatch("18")
                    .build();
            op.write("file", CONTENT, direct);

            Metadata snapshot = Metadata.builder()
                    .version("19")
                    .etag("\"etag\"")
                    .lastModified(Instant.MAX)
                    .build();
            WriteOptions fromSnapshot = direct.toBuilder()
                    .ifVersionMatch(null)
                    .ifNotChanged(snapshot)
                    .build();
            async.write("file", CONTENT, fromSnapshot).join();

            WriteOptions createOnly = WriteOptions.builder().ifNotExists(true).build();
            WriteOptions versionMatch =
                    WriteOptions.builder().ifVersionMatch("42").build();
            WriteOptions snapshotMatch = WriteOptions.builder()
                    .ifNotChanged(Metadata.builder().version("42").build())
                    .build();
            op.write("file", CONTENT, createOnly);
            op.write("file", CONTENT, versionMatch);
            async.write("file", CONTENT, snapshotMatch).join();

            for (WriteOptions matching : new WriteOptions[] {versionMatch, snapshotMatch}) {
                WriteOptions conflicting =
                        matching.toBuilder().ifNotExists(true).build();
                assertThatThrownBy(() -> op.write("file", CONTENT, conflicting))
                        .is(OpenDALExceptionCondition.ofSync(Code.Unsupported));
                assertThatThrownBy(
                                () -> async.write("file", CONTENT, conflicting).join())
                        .is(OpenDALExceptionCondition.ofAsync(Code.Unsupported));
                assertThatThrownBy(() -> async.presignWrite("file", PRESIGN_EXPIRY, conflicting)
                                .join())
                        .is(OpenDALExceptionCondition.ofAsync(Code.Unsupported));
            }
        } finally {
            server.stop(0);
        }

        assertThat(queries).hasSize(5);
        assertThat(queries.get(0)).contains("uploadType=media", "ifGenerationMatch=17", "ifGenerationNotMatch=18");
        assertThat(queries.get(1)).contains("uploadType=media", "ifGenerationMatch=19", "ifGenerationNotMatch=18");
        assertThat(queries.get(2)).contains("ifGenerationMatch=0");
        assertThat(queries.get(3)).contains("ifGenerationMatch=42");
        assertThat(queries.get(4)).contains("ifGenerationMatch=42");
    }

    @Test
    void testGcsPresignWriteGenerationConditions() throws Exception {
        // An ephemeral RSA key lets GCS sign locally with a test service account.
        KeyPairGenerator keyGenerator = KeyPairGenerator.getInstance("RSA");
        keyGenerator.initialize(2048);
        String privateKey = Base64.getMimeEncoder(64, new byte[] {'\n'})
                .encodeToString(keyGenerator.generateKeyPair().getPrivate().getEncoded());
        String credential = "{\"type\":\"service_account\",\"client_email\":\"test@example.com\","
                + "\"private_key\":\"-----BEGIN PRIVATE KEY-----\\n"
                + privateKey.replace("\n", "\\n")
                + "\\n-----END PRIVATE KEY-----\\n\"}";

        try (AsyncOperator async = AsyncOperator.of(ServiceConfig.Gcs.builder()
                .bucket("bucket")
                .credential(Base64.getEncoder().encodeToString(credential.getBytes(StandardCharsets.UTF_8)))
                .disableConfigLoad(true)
                .disableVmMetadata(true)
                .build())) {
            WriteOptions versionNotMatch =
                    WriteOptions.builder().ifVersionNotMatch("42").build();
            assertThatThrownBy(() -> async.presignWrite("file", PRESIGN_EXPIRY, versionNotMatch)
                            .join())
                    .is(OpenDALExceptionCondition.ofAsync(Code.Unsupported));

            WriteOptions versionMatch =
                    WriteOptions.builder().ifVersionMatch("42").build();
            WriteOptions createOnly = WriteOptions.builder().ifNotExists(true).build();
            PresignedRequest match =
                    async.presignWrite("file", PRESIGN_EXPIRY, versionMatch).join();
            PresignedRequest create =
                    async.presignWrite("file", PRESIGN_EXPIRY, createOnly).join();
            assertThat(match.getHeaders()).containsEntry("x-goog-if-generation-match", "42");
            assertThat(create.getHeaders()).containsEntry("x-goog-if-generation-match", "0");
            for (PresignedRequest request : new PresignedRequest[] {match, create}) {
                assertThat(request.getMethod()).isEqualTo("PUT");
                assertThat(URI.create(request.getUri()).getQuery())
                        .contains("X-Goog-SignedHeaders=host;x-goog-if-generation-match", "X-Goog-Signature=");
            }
        }
    }

    @Test
    void testToBuilder() {
        WriteChecksum checksum = WriteChecksum.algorithm("crc32c");
        WriteOptions original = WriteOptions.builder()
                .contentLanguage(CONTENT_LANGUAGE)
                .expires(Duration.ofSeconds(60))
                .checksum(checksum)
                .build();
        WriteOptions updated = original.toBuilder().chunk(1024).build();
        assertThat(updated.contentLanguage).isEqualTo(CONTENT_LANGUAGE);
        assertThat(updated.expires).isEqualTo(original.expires);
        assertThat(updated.checksum).isEqualTo(checksum);
        assertThat(updated.chunk).isEqualTo(1024);
        assertThat(original.chunk).isEqualTo(-1);
        assertThat(original.concurrent).isEqualTo(1);
        assertThat(original).isNotEqualTo(original.toBuilder().build());
    }

    @Test
    void testWriteChecksumValueContract() {
        WriteChecksum any = WriteChecksum.any();
        assertThat(any.getAlgorithm()).isNull();
        assertThat(any.getDigest()).isNull();
        assertThat(any).isEqualTo(WriteChecksum.any());
        assertThat(any.hashCode()).isEqualTo(WriteChecksum.any().hashCode());
        assertThat(any.toString()).isEqualTo("WriteChecksum(any)");

        WriteChecksum algo = WriteChecksum.algorithm("crc32c");
        assertThat(algo.getAlgorithm()).isEqualTo("crc32c");
        assertThat(algo.getDigest()).isNull();
        assertThat(algo).isEqualTo(WriteChecksum.algorithm("crc32c"));
        assertThat(algo).isNotEqualTo(any);
        assertThat(algo.toString()).isEqualTo("WriteChecksum(algorithm=crc32c)");

        byte[] source = new byte[] {(byte) 0xe3, (byte) 0x06, (byte) 0x92, (byte) 0x83};
        WriteChecksum expected = WriteChecksum.expected("crc32c", source);
        source[0] = 0;
        assertThat(expected.getAlgorithm()).isEqualTo("crc32c");
        assertThat(expected.getDigest()).containsExactly((byte) 0xe3, (byte) 0x06, (byte) 0x92, (byte) 0x83);
        expected.getDigest()[0] = 0;
        assertThat(expected.getDigest()).containsExactly((byte) 0xe3, (byte) 0x06, (byte) 0x92, (byte) 0x83);
        assertThat(expected)
                .isEqualTo(WriteChecksum.expected(
                        "crc32c", new byte[] {(byte) 0xe3, (byte) 0x06, (byte) 0x92, (byte) 0x83}));
        assertThat(expected).isNotEqualTo(algo);
        assertThat(expected.toString()).isEqualTo("WriteChecksum(algorithm=crc32c, digestLength=4)");

        assertThatThrownBy(() -> WriteChecksum.algorithm(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> WriteChecksum.expected(null, new byte[4])).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> WriteChecksum.expected("crc32c", null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> WriteChecksum.expected((Metadata.Checksum) null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void testWriteChecksumWrongDigestLength() {
        try (AsyncOperator async =
                        AsyncOperator.of(ServiceConfig.Memory.builder().build());
                Operator op = async.blocking()) {
            for (WriteChecksum invalid : new WriteChecksum[] {
                WriteChecksum.expected("crc32c", new byte[3]),
                WriteChecksum.expected("md5", new byte[15]),
                WriteChecksum.expected("sha256", new byte[31]),
            }) {
                WriteOptions options = WriteOptions.builder().checksum(invalid).build();
                assertThatThrownBy(() -> op.write("file", CONTENT, options))
                        .is(OpenDALExceptionCondition.ofSync(Code.ConfigInvalid));
                assertThatThrownBy(async.write("file", CONTENT, options)::join)
                        .is(OpenDALExceptionCondition.ofAsync(Code.ConfigInvalid));
                assertThatThrownBy(() -> op.createOutputStream("file", options))
                        .is(OpenDALExceptionCondition.ofSync(Code.ConfigInvalid));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"memory", "fs"})
    void testUnsupportedWriteChecksum(String scheme) {
        ServiceConfig config = "memory".equals(scheme)
                ? ServiceConfig.Memory.builder().build()
                : ServiceConfig.Fs.builder().root(root.toString()).build();
        try (AsyncOperator async = AsyncOperator.of(config);
                Operator op = async.blocking()) {
            assertThat(op.info.capability.writeWithChecksum).isFalse();
            op.write("file", CONTENT);

            for (WriteChecksum intent : new WriteChecksum[] {
                WriteChecksum.any(), WriteChecksum.algorithm("crc32c"), WriteChecksum.expected("crc32c", new byte[4]),
            }) {
                WriteOptions options = WriteOptions.builder().checksum(intent).build();
                assertThatThrownBy(() -> op.write("file", "updated", options))
                        .is(OpenDALExceptionCondition.ofSync(Code.Unsupported));
                assertThatThrownBy(async.write("file", "updated", options)::join)
                        .is(OpenDALExceptionCondition.ofAsync(Code.Unsupported));
                assertThatThrownBy(() -> op.createOutputStream("file", options))
                        .is(OpenDALExceptionCondition.ofSync(Code.Unsupported));
            }
            assertThat(op.read("file")).isEqualTo(CONTENT);
        }
    }

    @Test
    void testWriteChecksumIntentsReachS3UploadRequest() throws Exception {
        byte[] payload = "123456789".getBytes(StandardCharsets.UTF_8);
        byte[] crc32cDigest = new byte[] {(byte) 0xe3, (byte) 0x06, (byte) 0x92, (byte) 0x83};
        String expectedCrc32cBase64 = "4waSgw==";
        byte[] badDigest = new byte[] {0, 0, 0, 0};
        byte[] badDigestBody = "<Error><Code>BadDigest</Code><Message>Checksum mismatch</Message></Error>"
                .getBytes(StandardCharsets.UTF_8);

        List<String> putHeaders = new CopyOnWriteArrayList<>();
        AtomicInteger requestCount = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
        byte[] gcsMetadata =
                ("{\"size\":\"9\",\"crc32c\":\"" + expectedCrc32cBase64 + "\"}").getBytes(StandardCharsets.UTF_8);
        server.createContext("/storage/v1/b/bucket/o/file", exchange -> {
            try {
                exchange.getRequestBody().close();
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, gcsMetadata.length);
                exchange.getResponseBody().write(gcsMetadata);
            } finally {
                exchange.close();
            }
        });
        server.createContext("/bucket/file", exchange -> {
            try {
                exchange.getRequestBody().close();
                requestCount.incrementAndGet();
                if (!"PUT".equals(exchange.getRequestMethod())) {
                    exchange.sendResponseHeaders(405, -1);
                    return;
                }
                String crc32c = exchange.getRequestHeaders().getFirst("x-amz-checksum-crc32c");
                String crc64nvme = exchange.getRequestHeaders().getFirst("x-amz-checksum-crc64nvme");
                if (crc32c != null) {
                    putHeaders.add("crc32c:" + crc32c);
                    if (!expectedCrc32cBase64.equals(crc32c)) {
                        exchange.getResponseHeaders().set("Content-Type", "application/xml");
                        exchange.sendResponseHeaders(400, badDigestBody.length);
                        exchange.getResponseBody().write(badDigestBody);
                        return;
                    }
                    exchange.getResponseHeaders().set("x-amz-checksum-crc32c", crc32c);
                } else if (crc64nvme != null) {
                    putHeaders.add("crc64nvme:" + crc64nvme);
                    exchange.getResponseHeaders().set("x-amz-checksum-crc64nvme", crc64nvme);
                } else {
                    exchange.sendResponseHeaders(400, -1);
                    return;
                }
                exchange.getResponseHeaders().set("ETag", "\"etag\"");
                exchange.sendResponseHeaders(200, -1);
            } finally {
                exchange.close();
            }
        });
        server.start();

        try (AsyncOperator async = AsyncOperator.of(ServiceConfig.S3
                        .builder()
                        .bucket("bucket")
                        .region("us-east-1")
                        .endpoint(endpoint)
                        .skipSignature(true)
                        .disableConfigLoad(true)
                        .disableEc2Metadata(true)
                        .build());
                Operator op = async.blocking();
                Operator gcs = Operator.of(ServiceConfig.Gcs.builder()
                        .bucket("bucket")
                        .endpoint(endpoint)
                        .skipSignature(true)
                        .build())) {
            assertThat(op.info.capability.writeWithChecksum).isTrue();

            WriteOptions anyOptions =
                    WriteOptions.builder().checksum(WriteChecksum.any()).build();
            op.write("file", payload, anyOptions);
            async.write("file", payload, anyOptions).join();
            try (OperatorOutputStream out = op.createOutputStream("file", anyOptions)) {
                out.write(payload);
            }

            WriteOptions algoOptions = WriteOptions.builder()
                    .checksum(WriteChecksum.algorithm("crc32c"))
                    .build();
            op.write("file", payload, algoOptions);
            async.write("file", payload, algoOptions).join();
            try (OperatorOutputStream out = op.createOutputStream("file", algoOptions)) {
                out.write(payload);
            }

            WriteOptions expectedOptions = WriteOptions.builder()
                    .checksum(WriteChecksum.expected("crc32c", crc32cDigest))
                    .build();
            op.write("file", payload, expectedOptions);
            async.write("file", payload, expectedOptions).join();
            try (OperatorOutputStream out = op.createOutputStream("file", expectedOptions)) {
                out.write(payload);
            }

            Metadata metadata =
                    gcs.stat("file", StatOptions.builder().checksum(true).build());
            assertThat(metadata.getChecksum()).isNotNull();
            WriteOptions fromMetadata = WriteOptions.builder()
                    .checksum(WriteChecksum.expected(metadata.getChecksum()))
                    .build();
            op.write("file", payload, fromMetadata);

            WriteOptions mismatched = WriteOptions.builder()
                    .checksum(WriteChecksum.expected("crc32c", badDigest))
                    .build();
            assertThatThrownBy(() -> op.write("file", payload, mismatched))
                    .is(OpenDALExceptionCondition.ofSync(Code.ChecksumMismatch));
            assertThatThrownBy(async.write("file", payload, mismatched)::join)
                    .is(OpenDALExceptionCondition.ofAsync(Code.ChecksumMismatch));
            assertThatThrownBy(() -> {
                        try (OperatorOutputStream out = op.createOutputStream("file", mismatched)) {
                            out.write(payload);
                        }
                    })
                    .is(OpenDALExceptionCondition.ofSync(Code.ChecksumMismatch));

            int requestsBeforeUnsupported = requestCount.get();
            for (WriteOptions unsupported : new WriteOptions[] {
                WriteOptions.builder()
                        .checksum(WriteChecksum.algorithm("sha256"))
                        .build(),
                WriteOptions.builder()
                        .checksum(WriteChecksum.expected("sha256", new byte[32]))
                        .build(),
                WriteOptions.builder()
                        .append(true)
                        .checksum(WriteChecksum.algorithm("crc32c"))
                        .build(),
                WriteOptions.builder()
                        .append(true)
                        .checksum(WriteChecksum.expected("crc32c", crc32cDigest))
                        .build(),
            }) {
                assertThatThrownBy(() -> op.write("file", payload, unsupported))
                        .is(OpenDALExceptionCondition.ofSync(Code.Unsupported));
                assertThatThrownBy(async.write("file", payload, unsupported)::join)
                        .is(OpenDALExceptionCondition.ofAsync(Code.Unsupported));
                assertThatThrownBy(() -> op.createOutputStream("file", unsupported))
                        .is(OpenDALExceptionCondition.ofSync(Code.Unsupported));
            }
            assertThat(requestCount.get()).isEqualTo(requestsBeforeUnsupported);
        } finally {
            server.stop(0);
        }

        assertThat(putHeaders).hasSize(13);
        assertThat(putHeaders.subList(0, 3))
                .allSatisfy(
                        header -> assertThat(header).startsWith("crc64nvme:").isNotEqualTo("crc64nvme:"));
        assertThat(putHeaders.subList(3, 10)).containsOnly("crc32c:" + expectedCrc32cBase64);
        assertThat(putHeaders.subList(10, 13)).containsOnly("crc32c:AAAAAA==");
    }
}
