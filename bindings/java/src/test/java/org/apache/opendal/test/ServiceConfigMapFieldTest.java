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
import static org.junit.jupiter.api.Assertions.assertAll;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.OpenDALException;
import org.apache.opendal.Operator;
import org.apache.opendal.ServiceConfig;
import org.apache.opendal.test.condition.OpenDALExceptionCondition;
import org.junit.jupiter.api.Test;

public class ServiceConfigMapFieldTest {
    private static ServiceConfig.S3 s3WithTags(Map<String, String> tags) {
        return ServiceConfig.S3
                .builder()
                .bucket("b")
                .region("us-east-1")
                .assumeRoleSessionTags(tags)
                .build();
    }

    private static Map<String, String> trickyTags() {
        final Map<String, String> tags = new LinkedHashMap<>();
        tags.put("q\"", "b\\");
        tags.put("nl", "a\nb");
        tags.put("ctl", "\u0001");
        tags.put("\u00fc", "\u00df");
        return tags;
    }

    @Test
    void s3SessionTagsBecomeOneJsonEntry() {
        final Map<String, String> map =
                s3WithTags(Collections.singletonMap("Team", "x")).configMap();
        assertThat(map).containsEntry("assume_role_session_tags", "{\"Team\":\"x\"}");
        assertThat(map).doesNotContainKey("Team");
    }

    @Test
    void mapEntriesDoNotBecomeServiceOptions() {
        final Map<String, String> map =
                s3WithTags(Collections.singletonMap("Region", "eu-west-1")).configMap();
        assertThat(map).containsEntry("region", "us-east-1");
        assertThat(map).containsEntry("assume_role_session_tags", "{\"Region\":\"eu-west-1\"}");
        assertThat(map).doesNotContainKey("Region");
    }

    @Test
    void keysAreSortedAndKeepTheirCase() {
        final Map<String, String> tags = new LinkedHashMap<>();
        tags.put("b", "2");
        tags.put("a", "1");
        tags.put("Fs.DefaultFS", "x");
        assertThat(s3WithTags(tags).configMap())
                .containsEntry("assume_role_session_tags", "{\"Fs.DefaultFS\":\"x\",\"a\":\"1\",\"b\":\"2\"}");
    }

    @Test
    void jsonEscapesQuotesBackslashesAndControlCharacters() {
        assertThat(s3WithTags(trickyTags()).configMap())
                .containsEntry(
                        "assume_role_session_tags",
                        "{\"ctl\":\"\\u0001\",\"nl\":\"a\\nb\",\"q\\\"\":\"b\\\\\",\"\u00fc\":\"\u00df\"}");
    }

    @Test
    void emptyMapIsExplicitAndNullIsOmitted() {
        assertThat(s3WithTags(Collections.emptyMap()).configMap()).containsEntry("assume_role_session_tags", "{}");
        assertThat(ServiceConfig.S3.builder().bucket("b").build().configMap())
                .doesNotContainKey("assume_role_session_tags");
    }

    @Test
    void hdfsNativeOptionsBecomeOneJsonEntry() {
        // The default native library does not enable services-hdfs-native, so check the map only.
        final Map<String, String> map = ServiceConfig.HdfsNative.builder()
                .nameNode("default")
                .options(Collections.singletonMap("fs.defaultFS", "hdfs://ns"))
                .build()
                .configMap();
        assertThat(map).containsEntry("options", "{\"fs.defaultFS\":\"hdfs://ns\"}");
        assertThat(map).doesNotContainKey("fs.defaultFS");
    }

    @Test
    void coreAcceptsEncodedTags() {
        final ServiceConfig.S3 config = s3WithTags(trickyTags());
        try (Operator op = Operator.of(config)) {
            assertThat(op.info.scheme).isEqualTo("s3");
        }
        try (AsyncOperator op = AsyncOperator.of(config)) {
            assertThat(op.info.scheme).isEqualTo("s3");
        }
    }

    @Test
    void coreRejectsNullTagValue() {
        final ServiceConfig.S3 config = s3WithTags(Collections.singletonMap("Team", null));
        assertThatThrownBy(() -> Operator.of(config))
                .is(OpenDALExceptionCondition.ofSync(OpenDALException.Code.ConfigInvalid))
                .hasMessageContaining("assume_role_session_tags");
    }

    @Test
    void nullTagKeyFailsWithConfigInvalid() {
        final Map<String, String> tags = new HashMap<>();
        tags.put(null, "x");
        final ServiceConfig.S3 config = s3WithTags(tags);
        assertThatThrownBy(() -> Operator.of(config))
                .is(OpenDALExceptionCondition.ofSync(OpenDALException.Code.ConfigInvalid))
                .hasMessageContaining("assume_role_session_tags");
        assertThatThrownBy(() -> AsyncOperator.of(config))
                .is(OpenDALExceptionCondition.ofSync(OpenDALException.Code.ConfigInvalid))
                .hasMessageContaining("assume_role_session_tags");
    }

    @Test
    void s3HidesCredentialsAndSessionTagsFromConfigAndBuilderStrings() {
        final String key = "fixture-key";
        final String tag = "fixture-tag";
        final ServiceConfig.S3.S3Builder builder = ServiceConfig.S3
                .builder()
                .bucket("fixture-bucket")
                .secretAccessKey(key)
                .assumeRoleSessionTags(Collections.singletonMap("Team", tag));
        final ServiceConfig.S3 config = builder.build();

        assertAll(
                () -> assertThat(config.toString()).doesNotContain(key, tag),
                () -> assertThat(builder.toString()).doesNotContain(key, tag),
                () -> assertThat(config.configMap())
                        .containsEntry("secret_access_key", key)
                        .containsEntry("assume_role_session_tags", "{\"Team\":\"fixture-tag\"}"));
    }

    @Test
    void gdriveHidesCredentialsFromConfigAndBuilderStrings() {
        final String credential = Base64.getEncoder()
                .encodeToString("{\"private_key\":\"fixture-key\"}".getBytes(StandardCharsets.UTF_8));
        final String accessToken = "fixture-access-value";
        final String refreshToken = "fixture-refresh-value";
        final String clientSecret = "fixture-client-secret";
        final String credentialPath = "fixture/credentials.json";
        final ServiceConfig.Gdrive.GdriveBuilder builder = ServiceConfig.Gdrive.builder()
                .credential(credential)
                .accessToken(accessToken)
                .refreshToken(refreshToken)
                .clientId("fixture-client-id")
                .clientSecret(clientSecret)
                .credentialPath(credentialPath);
        final ServiceConfig.Gdrive config = builder.build();

        assertAll(
                () -> assertThat(config.toString()).doesNotContain(credential, accessToken, refreshToken, clientSecret),
                () -> assertThat(builder.toString())
                        .doesNotContain(credential, accessToken, refreshToken, clientSecret),
                () -> assertThat(config.configMap())
                        .containsEntry("credential", credential)
                        .containsEntry("access_token", accessToken)
                        .containsEntry("refresh_token", refreshToken)
                        .containsEntry("client_id", "fixture-client-id")
                        .containsEntry("client_secret", clientSecret)
                        .containsEntry("credential_path", credentialPath));
    }

    @Test
    void remotestorageHidesTokenFromConfigAndBuilderStrings() {
        final String token = "remotestorage-fixture-token";
        final ServiceConfig.Remotestorage.RemotestorageBuilder builder = ServiceConfig.Remotestorage.builder()
                .endpoint("https://fixture.invalid/alice")
                .token(token);
        final ServiceConfig.Remotestorage config = builder.build();

        assertAll(
                () -> assertThat(config.toString()).doesNotContain(token),
                () -> assertThat(builder.toString()).doesNotContain(token),
                () -> assertThat(config.configMap()).containsEntry("token", token));
    }

    @Test
    void sftpHidesPasswordFromConfigAndBuilderStrings() {
        final String password = "sftp-fixture-password";
        final ServiceConfig.Sftp.SftpBuilder builder =
                ServiceConfig.Sftp.builder().endpoint("fixture.invalid").password(password);
        final ServiceConfig.Sftp config = builder.build();

        assertAll(
                () -> assertThat(config.toString()).doesNotContain(password),
                () -> assertThat(builder.toString()).doesNotContain(password),
                () -> assertThat(config.configMap()).containsEntry("password", password));
    }

    @Test
    void swiftHidesCredentialsFromConfigAndBuilderStrings() {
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
