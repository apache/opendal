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
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import org.apache.opendal.AsyncExecutor;
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.OpenDALException;
import org.apache.opendal.Operator;
import org.apache.opendal.test.condition.OpenDALExceptionCondition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class OperatorUriTest {
    @Test
    void testMemoryUri() {
        try (final Operator op = Operator.fromUri("memory://");
                final AsyncOperator async = AsyncOperator.fromUri("memory://")) {
            op.write("key", new byte[] {1});
            async.write("key", new byte[] {2}).join();
            assertThat(op.read("key")).containsExactly(1);
            assertThat(async.read("key").join()).containsExactly(2);
        }
    }

    @Test
    void testOptionsOverrideQuery(@TempDir Path root) throws IOException {
        try (final Operator op =
                Operator.fromUri("fs:///?root=ignored", Collections.singletonMap("ROOT", root.toString()))) {
            op.write("key", new byte[] {42});
            assertThat(Files.readAllBytes(root.resolve("key"))).containsExactly(42);
        }
        try (final AsyncOperator async = AsyncOperator.fromUri(
                "memory:///?root=query&layers=capability_override&layer.capability_override.overrides=write=false",
                Collections.singletonMap("ROOT", "/extra"))) {
            assertThat(async.info.root).isEqualTo("/extra/");
            assertThat(async.info.capability.write).isFalse();
        }
    }

    @Test
    void testUriWithExecutor() {
        try (final AsyncExecutor executor = AsyncExecutor.createTokioExecutor(1);
                final AsyncOperator op = AsyncOperator.fromUri("memory:///?root=first&ROOT=last", executor)) {
            assertThat(op.info.root).isEqualTo("/last/");
            executor.close();
            assertThatThrownBy(() -> op.read("key")).isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void testInvalidConfigurationFailsDuringConstruction() {
        assertThatThrownBy(() -> Operator.fromUri("memory://["))
                .is(OpenDALExceptionCondition.ofSync(OpenDALException.Code.ConfigInvalid));
        assertThatThrownBy(() -> AsyncOperator.fromUri("memory:///?context.http.timeout=0s"))
                .is(OpenDALExceptionCondition.ofSync(OpenDALException.Code.ConfigInvalid));
        assertThatThrownBy(() -> AsyncOperator.fromUri("memory:///?layers=unknown"))
                .is(OpenDALExceptionCondition.ofSync(OpenDALException.Code.Unsupported));
    }
}
