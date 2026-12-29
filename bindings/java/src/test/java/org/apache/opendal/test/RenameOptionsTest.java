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
import java.nio.file.Path;
import java.util.Collections;
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.OpenDALException.Code;
import org.apache.opendal.Operator;
import org.apache.opendal.RenameOptions;
import org.apache.opendal.test.condition.OpenDALExceptionCondition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RenameOptionsTest {
    @Test
    void ifNotExistsProtectsTheDestination(@TempDir Path root) {
        try (AsyncOperator async = AsyncOperator.of("fs", Collections.singletonMap("root", root.toString()));
                Operator op = async.blocking()) {
            op.write("source", new byte[] {1});
            op.write("target", new byte[] {2});
            RenameOptions options = RenameOptions.builder().ifNotExists(true).build();
            boolean supported = op.info.capability.renameWithIfNotExists;
            Code expected = supported ? Code.ConditionNotMatch : Code.Unsupported;

            assertThatThrownBy(() -> op.rename("source", "target", options))
                    .is(OpenDALExceptionCondition.ofSync(expected));
            assertThatThrownBy(async.rename("source", "target", options)::join)
                    .is(OpenDALExceptionCondition.ofAsync(expected));
            assertThat(op.read("source")).containsExactly(1);
            assertThat(op.read("target")).containsExactly(2);

            if (supported) {
                op.rename("source", "published", options);
                async.rename("published", "moved", options).join();
                assertThat(op.read("moved")).containsExactly(1);
                assertThatThrownBy(() -> op.stat("published")).is(OpenDALExceptionCondition.ofSync(Code.NotFound));
            }
        }
    }

    @Test
    void defaultOptionsAllowReplacement(@TempDir Path root) {
        try (AsyncOperator async = AsyncOperator.of("fs", Collections.singletonMap("root", root.toString()));
                Operator op = async.blocking()) {
            RenameOptions defaults = RenameOptions.builder().build();
            op.write("source", new byte[] {1});
            op.write("target", new byte[] {2});
            op.rename("source", "target", defaults);
            assertThat(op.read("target")).containsExactly(1);

            op.write("source", new byte[] {3});
            async.rename("source", "target", defaults).join();
            assertThat(op.read("target")).containsExactly(3);
        }
    }
}
