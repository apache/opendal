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
import java.util.Collection;
import java.util.Collections;
import org.apache.opendal.OpenDAL;
import org.junit.jupiter.api.Test;

public class UtilityTest {
    private static final String ENABLED_SERVICES_LOADED = "ENABLED_SERVICES_LOADED";

    @Test
    public void testLoadEnabledServices() {
        final Collection<String> enabledServices = OpenDAL.enabledServices();
        assertThat(enabledServices)
                .contains("memory", "fs", "gcs-grpc", "goosefs", "s3", "r2")
                .doesNotContain("minio");
        if (!System.getProperty("os.name").startsWith("Windows")) {
            assertThat(enabledServices).contains("sftp");
        }
    }

    @Test
    public void testLoadEnabledServicesUnderCheckJni() throws Exception {
        ChildJvm.assertExits(
                EnabledServicesCheck.class,
                Collections.emptyList(),
                ENABLED_SERVICES_LOADED,
                "FATAL ERROR in native method",
                "org.apache.opendal.OpenDAL.loadEnabledServices");
    }

    public static class EnabledServicesCheck {
        public static void main(String[] args) {
            System.out.println("Calling OpenDAL.enabledServices()");
            final Collection<String> enabledServices = OpenDAL.enabledServices();
            assertThat(enabledServices)
                    .contains("memory", "gcs-grpc", "goosefs", "s3", "r2")
                    .doesNotContain("minio");
            System.out.println(ENABLED_SERVICES_LOADED);
        }
    }
}
