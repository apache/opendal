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

package org.apache.opendal.test.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import java.util.List;
import java.util.UUID;
import org.apache.opendal.Capability;
import org.apache.opendal.DeleteOptions;
import org.apache.opendal.Entry;
import org.apache.opendal.ListOptions;
import org.apache.opendal.test.behavior.BehaviorTestBase;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class GcsDeletedGenerationTest extends BehaviorTestBase {
    private static final DeleteOptions RECURSIVE =
            DeleteOptions.builder().recursive(true).build();

    @BeforeEach
    void requireSoftDelete() {
        assumeTrue("gcs".equals(op().info.scheme));
        Capability cap = op().info.capability;
        assumeTrue(cap.write
                && cap.createDir
                && cap.listWithDeleted
                && cap.listWithVersions
                && cap.stat
                && cap.deleteWithVersion);
    }

    @Test
    void testAsyncDeletedGeneration() {
        String dir = String.format("%s/", UUID.randomUUID());
        String path = dir + "file";
        asyncOp().createDir(dir).join();

        asyncOp().write(path, "data").join();
        ListOptions options = ListOptions.builder().deleted(true).build();
        assertThat(asyncOp().list(dir, options).join())
                .extracting(Entry::getPath)
                .contains(path);

        String generation = asyncOp().stat(path).join().getVersion();
        assertThat(generation).isNotEmpty();
        asyncOp().delete(path).join();
        ListOptions versions = ListOptions.builder().versions(true).build();
        if (asyncOp().list(path, versions).join().stream()
                .anyMatch(entry -> entry.getPath().equals(path)
                        && generation.equals(entry.getMetadata().getVersion()))) {
            asyncOp()
                    .delete(path, DeleteOptions.builder().version(generation).build())
                    .join();
        }

        List<Entry> entries = asyncOp().list(dir, options).join();
        assertThat(entries).extracting(Entry::getPath).contains(path);
        assertThat(asyncOp().list(path).join()).isEmpty();
        assertThat(entries)
                .anyMatch(entry -> entry.getPath().equals(path)
                        && generation.equals(entry.getMetadata().getVersion()));

        asyncOp().delete(dir, RECURSIVE).join();
    }

    @Test
    void testBlockingDeletedGeneration() {
        String dir = String.format("%s/", UUID.randomUUID());
        String path = dir + "file";

        op().createDir(dir);
        op().write(path, "data");
        ListOptions options = ListOptions.builder().deleted(true).build();
        assertThat(op().list(dir, options)).extracting(Entry::getPath).contains(path);

        String generation = op().stat(path).getVersion();
        assertThat(generation).isNotEmpty();
        op().delete(path);
        ListOptions versions = ListOptions.builder().versions(true).build();
        if (op().list(path, versions).stream()
                .anyMatch(entry -> entry.getPath().equals(path)
                        && generation.equals(entry.getMetadata().getVersion()))) {
            op().delete(path, DeleteOptions.builder().version(generation).build());
        }

        List<Entry> entries = op().list(dir, options);
        assertThat(entries).extracting(Entry::getPath).contains(path);
        assertThat(op().list(path)).isEmpty();
        assertThat(entries)
                .anyMatch(entry -> entry.getPath().equals(path)
                        && generation.equals(entry.getMetadata().getVersion()));

        op().delete(dir, RECURSIVE);
    }
}
