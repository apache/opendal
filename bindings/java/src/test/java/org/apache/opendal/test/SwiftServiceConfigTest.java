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
import static org.junit.jupiter.api.Assertions.assertAll;
import org.apache.opendal.ServiceConfig;
import org.junit.jupiter.api.Test;

public class SwiftServiceConfigTest {
    @Test
    void hidesCredentialsFromConfigAndBuilderStrings() {
        final String password = "fixture-keystone-value";
        final String token = "fixture-token-value";
        final String tempUrlKey = "fixture-tempurl-value";
        final ServiceConfig.Swift.SwiftBuilder builder = ServiceConfig.Swift.builder()
                .container("fixture-container")
                .password(password)
                .token(token)
                .tempUrlKey(tempUrlKey);
        final ServiceConfig.Swift config = builder.build();

        assertAll(
                () -> assertThat(config.toString()).doesNotContain(password, token, tempUrlKey),
                () -> assertThat(builder.toString()).doesNotContain(password, token, tempUrlKey),
                () -> assertThat(config.configMap())
                        .containsEntry("password", password)
                        .containsEntry("token", token)
                        .containsEntry("temp_url_key", tempUrlKey));
    }
}
