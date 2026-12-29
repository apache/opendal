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

package org.apache.opendal.test.behavior;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class BehaviorExtensionTest {
    @Test
    void resolveExactSharedCases() throws Exception {
        assertThat(BehaviorExtension.setupSkips("behavior::testReadFull,testReadNotExist"))
                .containsExactlyInAnyOrder(
                        AsyncWriteTest.class.getDeclaredMethod("testReadFull"),
                        AsyncWriteTest.class.getDeclaredMethod("testReadNotExist"));
        assertThat(BehaviorExtension.setupSkips("__OPENDAL_TEST_UNSET__")).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "",
                "testReadFull,",
                "testRead*",
                "testAzblobLargeFile",
                "testListWithDeleted",
                "testReadFull,behavior::testReadFull"
            })
    void rejectInvalidSetupSkips(String value) {
        assertThatThrownBy(() -> BehaviorExtension.setupSkips(value)).isInstanceOf(IllegalArgumentException.class);
    }
}
