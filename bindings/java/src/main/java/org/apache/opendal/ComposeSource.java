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

package org.apache.opendal;

import java.util.List;
import java.util.Objects;

/**
 * One complete source object in a composition, paired with optional per-source options.
 *
 * @see Operator#composeSources(List, String, ComposeOptions)
 * @see AsyncOperator#composeSources(List, String, ComposeOptions)
 * @see ComposeSourceOptions
 */
public final class ComposeSource {
    /**
     * Source object path relative to the operator root.
     */
    public final String path;

    /**
     * Per-source selection and precondition options.
     */
    public final ComposeSourceOptions options;

    /**
     * Creates a compose source with default source options.
     *
     * @param path source object path
     * @throws NullPointerException if {@code path} is {@code null}
     */
    public ComposeSource(String path) {
        this(path, ComposeSourceOptions.builder().build());
    }

    /**
     * Creates a compose source with optional per-source options.
     *
     * @param path source object path
     * @param options per-source options, or {@code null} to use default options
     * @throws NullPointerException if {@code path} is {@code null}
     */
    public ComposeSource(String path, ComposeSourceOptions options) {
        this.path = Objects.requireNonNull(path, "path");
        this.options = options == null ? ComposeSourceOptions.builder().build() : options;
    }

    /**
     * Creates a compose source with default source options.
     *
     * @param path source object path
     * @return a compose source for {@code path}
     * @throws NullPointerException if {@code path} is {@code null}
     */
    public static ComposeSource of(String path) {
        return new ComposeSource(path);
    }

    /**
     * Creates a compose source with optional per-source options.
     *
     * @param path source object path
     * @param options per-source options, or {@code null} to use default options
     * @return a compose source for {@code path}
     * @throws NullPointerException if {@code path} is {@code null}
     */
    public static ComposeSource of(String path, ComposeSourceOptions options) {
        return new ComposeSource(path, options);
    }

    /**
     * Returns the source object path.
     *
     * @return the source object path
     */
    public String getPath() {
        return path;
    }

    /**
     * Returns the per-source selection and precondition options.
     *
     * @return the per-source options
     */
    public ComposeSourceOptions getOptions() {
        return options;
    }

    static String[] copySourcePaths(List<String> sources) {
        Objects.requireNonNull(sources, "sources");
        final Object[] raw = sources.toArray();
        final String[] result = new String[raw.length];
        for (int i = 0; i < raw.length; i++) {
            final Object item = Objects.requireNonNull(raw[i], "sources[" + i + "]");
            if (!(item instanceof String)) {
                throw new IllegalArgumentException("sources[" + i + "] must be a String");
            }
            result[i] = (String) item;
        }
        return result;
    }

    static ComposeSource[] copyComposeSources(List<ComposeSource> sources) {
        Objects.requireNonNull(sources, "sources");
        final Object[] raw = sources.toArray();
        final ComposeSource[] result = new ComposeSource[raw.length];
        for (int i = 0; i < raw.length; i++) {
            final Object item = Objects.requireNonNull(raw[i], "sources[" + i + "]");
            if (!(item instanceof ComposeSource)) {
                throw new IllegalArgumentException("sources[" + i + "] must be a ComposeSource");
            }
            result[i] = (ComposeSource) item;
        }
        return result;
    }
}
