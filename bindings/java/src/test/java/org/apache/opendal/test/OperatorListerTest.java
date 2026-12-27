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
import java.util.NoSuchElementException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.opendal.Entry;
import org.apache.opendal.ListOptions;
import org.apache.opendal.OpenDALException.Code;
import org.apache.opendal.Operator;
import org.apache.opendal.OperatorLister;
import org.apache.opendal.ServiceConfig;
import org.apache.opendal.test.condition.OpenDALExceptionCondition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class OperatorListerTest {
    @Test
    void nextWithoutHasNextAndExhaustion() {
        try (Operator op = Operator.of(ServiceConfig.Memory.builder().build())) {
            op.write("dir/a", "first");
            op.write("dir/b", "second");
            ListOptions options = ListOptions.builder().startAfter("dir/a").build();
            try (OperatorLister lister = op.createLister("dir/", options)) {
                assertThat(lister.next().getPath()).isEqualTo("dir/b");
                assertThat(lister.hasNext()).isFalse();
                assertThat(lister.hasNext()).isFalse();
                assertThatThrownBy(lister::next).isInstanceOf(NoSuchElementException.class);
            }
            try (OperatorLister lister = op.createLister("missing/")) {
                assertThatThrownBy(lister::next).isInstanceOf(NoSuchElementException.class);
            }
        }
    }

    @Test
    void closeDiscardsLookahead() {
        try (Operator op = Operator.of(ServiceConfig.Memory.builder().build())) {
            op.write("file", "data");
            try (OperatorLister lister = op.createLister("/")) {
                assertThat(lister.hasNext()).isTrue();
                lister.close();
                assertThatThrownBy(lister::next).isInstanceOf(IllegalStateException.class);
                assertThatThrownBy(lister::hasNext).isInstanceOf(IllegalStateException.class);
            }
            op.close();
            assertThatThrownBy(() -> op.createLister("/")).isInstanceOf(IllegalStateException.class);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void pullsPagesOnDemandAfterOperatorClose(boolean closeEarly) throws Exception {
        AtomicInteger requests = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            try {
                requests.incrementAndGet();
                String query = exchange.getRequestURI().getQuery();
                boolean second = query.contains("continuation-token=more");
                String body = second ? "<Error><Code>AccessDenied</Code></Error>" : FIRST_PAGE;
                byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
                if (!query.contains("max-keys=1")) {
                    exchange.sendResponseHeaders(400, -1);
                    return;
                }
                exchange.sendResponseHeaders(second ? 403 : 200, bytes.length);
                exchange.getResponseBody().write(bytes);
            } finally {
                exchange.close();
            }
        });
        server.start();
        try (Operator op = localOperator(server);
                OperatorLister lister =
                        op.createLister("/", ListOptions.builder().limit(1).build())) {
            op.close();
            assertThat(lister.hasNext()).isTrue();
            assertThat(lister.hasNext()).isTrue();
            assertThat(lister.next().getPath()).isEqualTo("first");
            assertThat(requests.get()).isOne();
            if (!closeEarly) {
                assertThatThrownBy(lister::hasNext).is(OpenDALExceptionCondition.ofSync(Code.PermissionDenied));
                assertThat(lister.hasNext()).isFalse();
                assertThatThrownBy(lister::next).isInstanceOf(NoSuchElementException.class);
            }
        } finally {
            server.stop(0);
        }
        assertThat(requests.get()).isEqualTo(closeEarly ? 1 : 2);
    }

    @Test
    void closeDuringPullKeepsTheBorrowedHandleAlive() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            try {
                started.countDown();
                if (resume.await(10, TimeUnit.SECONDS)) {
                    byte[] bytes = FIRST_PAGE.getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(200, bytes.length);
                    exchange.getResponseBody().write(bytes);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
            }
        });
        server.start();
        try (Operator op = localOperator(server);
                OperatorLister lister = op.createLister("/")) {
            CompletableFuture<Entry> pull = CompletableFuture.supplyAsync(lister::next);
            assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(lister::hasNext).isInstanceOf(IllegalStateException.class);
            lister.close();
            assertThatThrownBy(lister::next).isInstanceOf(IllegalStateException.class);
            resume.countDown();
            assertThat(pull.get(10, TimeUnit.SECONDS).getPath()).isEqualTo("first");
        } finally {
            resume.countDown();
            server.stop(0);
        }
    }

    private static final String FIRST_PAGE = "<ListBucketResult><IsTruncated>true</IsTruncated>"
            + "<NextContinuationToken>more</NextContinuationToken>"
            + "<Contents><Key>first</Key><Size>1</Size><LastModified>2024-01-01T00:00:00Z</LastModified>"
            + "</Contents></ListBucketResult>";

    private static Operator localOperator(HttpServer server) {
        return Operator.of(ServiceConfig.S3
                .builder()
                .endpoint("http://127.0.0.1:" + server.getAddress().getPort())
                .bucket("list-fixture")
                .region("us-east-1")
                .skipSignature(true)
                .disableConfigLoad(true)
                .disableEc2Metadata(true)
                .build());
    }
}
