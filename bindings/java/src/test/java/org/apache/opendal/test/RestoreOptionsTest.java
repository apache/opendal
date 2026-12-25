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
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.OpenDALException.Code;
import org.apache.opendal.Operator;
import org.apache.opendal.RestoreOptions;
import org.apache.opendal.ServiceConfig;
import org.apache.opendal.test.condition.OpenDALExceptionCondition;
import org.junit.jupiter.api.Test;

public class RestoreOptionsTest {
    @Test
    void testBuilderFieldsAndToBuilder() {
        RestoreOptions defaults = RestoreOptions.builder().build();
        assertThat(defaults.version).isNull();
        assertThat(defaults.ifNotExists).isFalse();
        RestoreOptions options =
                defaults.toBuilder().version("v1").ifNotExists(true).build();
        RestoreOptions copy = options.toBuilder().build();
        assertThat(copy.version).isEqualTo("v1");
        assertThat(copy.ifNotExists).isTrue();
    }

    @Test
    void testRestoreValidation() {
        try (AsyncOperator async =
                        AsyncOperator.of(ServiceConfig.Memory.builder().build());
                Operator op = async.blocking()) {
            assertThatThrownBy(() -> op.restore("file")).is(OpenDALExceptionCondition.ofSync(Code.Unsupported));
            assertThatThrownBy(async.restore("file")::join).is(OpenDALExceptionCondition.ofAsync(Code.Unsupported));
            RestoreOptions condition =
                    RestoreOptions.builder().ifNotExists(true).build();
            assertThatThrownBy(() -> op.restore("file", condition))
                    .is(OpenDALExceptionCondition.ofSync(Code.ConfigInvalid));
            assertThatThrownBy(async.restore("file", condition)::join)
                    .is(OpenDALExceptionCondition.ofAsync(Code.ConfigInvalid));
            RestoreOptions versioned = condition.toBuilder().version("v1").build();
            assertThatThrownBy(() -> op.restore("file", versioned))
                    .is(OpenDALExceptionCondition.ofSync(Code.Unsupported));
            assertThatThrownBy(async.restore("file", versioned)::join)
                    .is(OpenDALExceptionCondition.ofAsync(Code.Unsupported));
        }
    }

    @Test
    void testRestoreVersionAndConditionReachCopyRequest() throws Exception {
        List<String> sources = new CopyOnWriteArrayList<>();
        List<String> conditions = new CopyOnWriteArrayList<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/bucket/file", exchange -> {
            try {
                if ("HEAD".equals(exchange.getRequestMethod())) {
                    // JDK 8 and 11 can close the HEAD connection before the copy request arrives.
                    exchange.getResponseHeaders().set("Connection", "close");
                    exchange.getResponseHeaders().set("Content-Length", "7");
                    exchange.sendResponseHeaders(200, -1);
                    return;
                }
                sources.add(exchange.getRequestHeaders().getFirst("x-amz-copy-source"));
                String condition = exchange.getRequestHeaders().getFirst("If-None-Match");
                conditions.add(condition);
                if (condition != null) {
                    exchange.sendResponseHeaders(412, -1);
                    return;
                }
                byte[] body = "<CopyObjectResult><ETag>etag</ETag></CopyObjectResult>".getBytes(StandardCharsets.UTF_8);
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
            RestoreOptions selected = RestoreOptions.builder().version("v1").build();
            op.restore("file", selected);
            RestoreOptions guarded =
                    selected.toBuilder().version("v2").ifNotExists(true).build();
            assertThatThrownBy(async.restore("file", guarded)::join)
                    .is(OpenDALExceptionCondition.ofAsync(Code.ConditionNotMatch));
            assertThat(sources).containsExactly("bucket/file?versionId=v1", "bucket/file?versionId=v2");
            assertThat(conditions).containsExactly(null, "*");
        } finally {
            server.stop(0);
        }
    }
}
