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

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Operator represents an underneath OpenDAL operator that accesses data
 * synchronously.
 *
 * <p>A Rust panic caught at a native method boundary is thrown as an {@link OpenDALPanicException}.</p>
 */
public class Operator extends NativeObject {
    public final OperatorInfo info;

    /**
     * Construct an OpenDAL blocking operator.
     *
     * @param config the config of the underneath service to access data from.
     */
    public static Operator of(ServiceConfig config) {
        try (final AsyncOperator operator = AsyncOperator.of(config)) {
            return operator.blocking();
        }
    }

    /**
     * Construct an OpenDAL blocking operator:
     *
     * <p>
     * You can find all possible schemes
     * <a href="https://docs.rs/opendal/latest/opendal/enum.Scheme.html">here</a>
     * and see what config options each service supports.
     *
     * @param scheme the name of the underneath service to access data from.
     * @param map    a map of properties to construct the underneath operator.
     */
    public static Operator of(String scheme, Map<String, String> map) {
        try (final AsyncOperator operator = AsyncOperator.of(scheme, map)) {
            return operator.blocking();
        }
    }

    /**
     * Creates a blocking operator from a trusted URI such as {@code memory://}.
     *
     * @see #fromUri(String, Map)
     */
    public static Operator fromUri(String uri) {
        return of(uri, Collections.emptyMap());
    }

    /**
     * Creates a blocking operator from a trusted URI and extra options.
     *
     * <p>OpenDAL decodes query options and compares keys ignoring ASCII case. The last query value
     * wins, then the map overrides matching keys only. Services resolve conflicts with URI components.
     * Use {@code context.<name>.<field>} for runtime resources, {@code layers} for the comma-separated
     * list of layers (inner to outer), and {@code layer.<name>.<field>} for their options.</p>
     *
     * @param uri a trusted operator URI
     * @param options trusted extra options, with one spelling per key
     * @throws OpenDALException with code {@code ConfigInvalid} for URI parse errors or malformed
     *     scoped keys, or {@code Unsupported} for unregistered services, context providers or listed layers
     */
    public static Operator fromUri(String uri, Map<String, String> options) {
        return of(uri, options);
    }

    Operator(long nativeHandle, OperatorInfo info) {
        super(nativeHandle);
        this.info = info;
    }

    /**
     * @return the cloned blocking operator.
     * @see AsyncOperator#duplicate()
     */
    public Operator duplicate() {
        final long nativeHandle = withHandle(Operator::duplicate);
        return new Operator(nativeHandle, this.info);
    }

    public void write(String path, String content) {
        write(path, content.getBytes(StandardCharsets.UTF_8));
    }

    public void write(String path, byte[] content) {
        write(path, content, WriteOptions.builder().build());
    }

    public void write(String path, String content, WriteOptions options) {
        write(path, content.getBytes(StandardCharsets.UTF_8), options);
    }

    public void write(String path, byte[] content, WriteOptions options) {
        useHandle(handle -> write(handle, path, content, options));
    }

    public OperatorOutputStream createOutputStream(String path) {
        return new OperatorOutputStream(this, path, WriteOptions.builder().build());
    }

    public OperatorOutputStream createOutputStream(String path, int maxBytes) {
        return new OperatorOutputStream(
                this, path, maxBytes, WriteOptions.builder().build());
    }

    public OperatorOutputStream createOutputStream(String path, WriteOptions options) {
        return new OperatorOutputStream(this, path, options);
    }

    public byte[] read(String path) {
        return read(path, ReadOptions.builder().build());
    }

    public byte[] read(String path, long offset, long length) {
        return read(path, ReadOptions.builder().offset(offset).length(length).build());
    }

    public byte[] read(String path, ReadOptions options) {
        return withHandle(handle -> read(handle, path, options));
    }

    /**
     * Creates a reusable reader for a file with default execution options.
     *
     * @param path file path
     * @return a reader that the caller must close
     * @see #createReader(String, ReaderOptions)
     */
    public OperatorReader createReader(String path) {
        return createReader(path, ReaderOptions.builder().build());
    }

    /**
     * Creates a reusable reader for a file. Options apply to every read through the reader;
     * each read selects its own byte range. The reader can outlive this operator.
     * Creation does not read file contents or guarantee that the file exists.
     * Version selection and conditions apply to all requests through the reader, including
     * streams. All conditions must hold; a failed condition on an existing file
     * fails with ConditionNotMatch and a missing file fails with NotFound. Depending on the
     * service, errors may surface at creation or during reading.
     *
     * @param path file path
     * @param options reader execution options
     * @return a reader that the caller must close
     * @throws OpenDALException if options are invalid (ConfigInvalid), the path is a directory
     *     (IsADirectory), or the service does not support reads or a requested option (Unsupported)
     * @throws IllegalStateException if this operator is closed
     */
    public OperatorReader createReader(String path, ReaderOptions options) {
        final long reader = withHandle(handle -> {
            Objects.requireNonNull(path, "path");
            Objects.requireNonNull(options, "options");
            return createReader(handle, path, options);
        });
        return new OperatorReader(reader);
    }

    private static native long createReader(long operator, String path, ReaderOptions options);

    public OperatorInputStream createInputStream(String path) {
        return createInputStream(path, ReadOptions.builder().build());
    }

    /**
     * Opens a stream using the supplied read options.
     *
     * @param path the path to read
     * @param options the read options
     * @return the input stream
     * @throws OpenDALException if a read limit is set or the read options are invalid or unsupported
     */
    public OperatorInputStream createInputStream(String path, ReadOptions options) {
        return new OperatorInputStream(this, path, options);
    }

    public void delete(String path) {
        delete(path, DeleteOptions.builder().build());
    }

    /**
     * Deletes the given path with the supplied options. A missing file is a successful
     * no-op when all conditions hold. For recursive directory deletion, include the
     * trailing slash in the path.
     *
     * @param path the path to delete
     * @param options the delete options
     * @throws OpenDALException if an option is unsupported, a condition fails, or deletion fails
     */
    public void delete(String path, DeleteOptions options) {
        useHandle(handle -> delete(handle, path, options));
    }

    /**
     * Restores the latest recoverable deletion. An already live file needs no action.
     * Requires {@link Capability#restore}.
     *
     * @param path the file to restore
     * @see #restore(String, RestoreOptions)
     */
    public void restore(String path) {
        restore(path, RestoreOptions.builder().build());
    }

    /**
     * Restores the given path from its latest deleted state or from the selected version.
     *
     * @param path the path to restore
     * @param options the restore options
     * @throws OpenDALException if an option is unsupported, a condition fails, or restoration fails
     */
    public void restore(String path, RestoreOptions options) {
        useHandle(handle -> restore(handle, path, options));
    }

    public Metadata stat(String path) {
        return stat(path, StatOptions.builder().build());
    }

    public Metadata stat(String path, StatOptions options) {
        return withHandle(handle -> stat(handle, path, options));
    }

    public void createDir(String path) {
        useHandle(handle -> createDir(handle, path));
    }

    public void copy(String sourcePath, String targetPath) {
        useHandle(handle -> copy(handle, sourcePath, targetPath));
    }

    /**
     * Copies a file with the supplied options.
     *
     * @param sourcePath the path of the source file
     * @param targetPath the path of the destination file
     * @param options the copy options
     * @throws OpenDALException if options are invalid, an option is unsupported, a condition fails, or the copy fails
     * @see CopyOptions
     */
    public void copy(String sourcePath, String targetPath, CopyOptions options) {
        Objects.requireNonNull(options, "options");
        useHandle(handle -> copyWithOptions(handle, sourcePath, targetPath, options));
    }

    /**
     * Composes complete source objects into a single destination object with default options.
     *
     * @param sources ordered source object paths
     * @param target destination object path
     * @return metadata of the composed destination object
     * @throws OpenDALException if composition is unsupported, inputs are invalid, or composition fails
     * @see #compose(List, String, ComposeOptions)
     */
    public Metadata compose(List<String> sources, String target) {
        return compose(sources, target, ComposeOptions.builder().build());
    }

    /**
     * Composes complete source objects into a single destination object with the supplied options.
     *
     * @param sources ordered source object paths
     * @param target destination object path
     * @param options destination metadata, condition, and execution options
     * @return metadata of the composed destination object
     * @throws OpenDALException if options or inputs are invalid, an option is unsupported,
     *     a condition fails, or composition fails
     * @see ComposeOptions
     */
    public Metadata compose(List<String> sources, String target, ComposeOptions options) {
        final String[] sourcePaths = ComposeSource.copySourcePaths(sources);
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(options, "options");
        return withHandle(handle -> compose(handle, sourcePaths, target, options));
    }

    /**
     * Composes complete source objects with per-source options into a single destination object
     * using default destination options.
     *
     * @param sources ordered compose sources
     * @param target destination object path
     * @return metadata of the composed destination object
     * @throws OpenDALException if composition is unsupported, inputs are invalid,
     *     a condition fails, or composition fails
     * @see #composeSources(List, String, ComposeOptions)
     */
    public Metadata composeSources(List<ComposeSource> sources, String target) {
        return composeSources(sources, target, ComposeOptions.builder().build());
    }

    /**
     * Composes complete source objects with per-source options into a single destination object
     * with the supplied destination options.
     *
     * @param sources ordered compose sources
     * @param target destination object path
     * @param options destination metadata, condition, and execution options
     * @return metadata of the composed destination object
     * @throws OpenDALException if options or inputs are invalid, an option is unsupported,
     *     a condition fails, or composition fails
     * @see ComposeSource
     * @see ComposeOptions
     */
    public Metadata composeSources(List<ComposeSource> sources, String target, ComposeOptions options) {
        final ComposeSource[] composeSources = ComposeSource.copyComposeSources(sources);
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(options, "options");
        return withHandle(handle -> composeSources(handle, composeSources, target, options));
    }

    public void rename(String sourcePath, String targetPath) {
        useHandle(handle -> rename(handle, sourcePath, targetPath));
    }

    /**
     * Renames a file with the supplied destination condition.
     *
     * @see RenameOptions#ifNotExists
     */
    public void rename(String sourcePath, String targetPath, RenameOptions options) {
        Objects.requireNonNull(options, "options");
        useHandle(handle -> renameWithOptions(handle, sourcePath, targetPath, options));
    }

    /**
     * Opens a blocking iterator with default listing options.
     *
     * @param path directory or prefix to list
     * @return a lister that the caller must close
     * @see #createLister(String, ListOptions)
     */
    public OperatorLister createLister(String path) {
        return createLister(path, ListOptions.builder().build());
    }

    /**
     * Opens a blocking iterator without collecting the entire listing in Java.
     * Use try-with-resources to stop early. The lister can outlive this operator.
     * {@link ListOptions#limit} hints at page size and does not cap the total entry count.
     * Service errors may surface during iteration.
     *
     * @param path directory or prefix to list
     * @param options the same options as {@link #list(String, ListOptions)}
     * @return a lister that the caller must close
     * @throws OpenDALException if options are invalid, listing is unsupported, or opening fails
     * @throws OpenDALPanicException if native construction panics
     * @throws IllegalStateException if this operator is closed
     */
    public OperatorLister createLister(String path, ListOptions options) {
        final long lister = withHandle(handle -> {
            Objects.requireNonNull(path, "path");
            Objects.requireNonNull(options, "options");
            return createLister(handle, path, options);
        });
        return new OperatorLister(lister);
    }

    private static native long createLister(long operator, String path, ListOptions options);

    public List<Entry> list(String path) {
        return list(path, ListOptions.builder().build());
    }

    public List<Entry> list(String path, ListOptions options) {
        final Entry[] entries = withHandle(handle -> list(handle, path, options));
        return Arrays.asList(entries);
    }

    @Override
    protected native void disposeInternal(long handle);

    private static native long duplicate(long op);

    private static native void write(long op, String path, byte[] content, WriteOptions options);

    private static native byte[] read(long op, String path, ReadOptions options);

    private static native void delete(long op, String path, DeleteOptions options);

    private static native void restore(long op, String path, RestoreOptions options);

    private static native Metadata stat(long op, String path, StatOptions options);

    private static native void createDir(long op, String path);

    private static native void copy(long op, String sourcePath, String targetPath);

    private static native void copyWithOptions(long op, String sourcePath, String targetPath, CopyOptions options);

    private static native Metadata compose(long op, String[] sources, String target, ComposeOptions options);

    private static native Metadata composeSources(
            long op, ComposeSource[] sources, String target, ComposeOptions options);

    private static native void rename(long op, String sourcePath, String targetPath);

    private static native void renameWithOptions(long op, String sourcePath, String targetPath, RenameOptions options);

    private static native Entry[] list(long op, String path, ListOptions options);
}
