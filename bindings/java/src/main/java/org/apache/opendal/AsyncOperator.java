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
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongBinaryOperator;
import java.util.function.LongUnaryOperator;

/**
 * AsyncOperator represents an underneath OpenDAL operator that
 * accesses data asynchronously.
 *
 * <p>Operators without an explicit executor share a default executor. Operators,
 * derived streams, and outstanding operations keep it alive. Closing the last
 * operator and stream releases it after outstanding operations complete; a later
 * operator creates a new default executor.</p>
 *
 * <p>The default executor uses the same worker context class loader behavior as {@link AsyncExecutor}.</p>
 *
 * <p>If an asynchronous operation panics on the native executor, its future completes exceptionally
 * with an {@link OpenDALPanicException}. A panic during the native call itself is thrown directly.</p>
 */
public class AsyncOperator extends NativeObject {

    /**
     * Singleton to hold all outstanding futures.
     *
     * <p>
     * This is a trick to avoid using global references to pass {@link CompletableFuture}
     * among language boundary and between multiple native threads.
     *
     * @see <a href="https://docs.oracle.com/javase/8/docs/technotes/guides/jni/spec/functions.html#global_references">Global References</a>
     * @see <a href="https://docs.rs/jni/latest/jni/objects/struct.GlobalRef.html">jni::objects::GlobalRef</a>
     */
    private enum AsyncRegistry {
        INSTANCE;

        private final Map<Long, CompletableFuture<?>> registry = new ConcurrentHashMap<>();

        /**
         * Request a new {@link CompletableFuture} that is associated with a unique ID.
         *
         * <p>
         * This method is called from native code. The return ID is used by:
         *
         * <li>Rust side: {@link #get(long)} the future when the native async op completed</li>
         * <li>Java side: {@link #take(long)} the future to compose with more actions</li>
         *
         * @return the request ID associated to the obtained future
         */
        @SuppressWarnings("unused")
        private static long requestId() {
            final CompletableFuture<?> f = new CompletableFuture<>();
            while (true) {
                final long requestId = Math.abs(UUID.randomUUID().getLeastSignificantBits());
                final CompletableFuture<?> prev = INSTANCE.registry.putIfAbsent(requestId, f);
                if (prev == null) {
                    return requestId;
                }
            }
        }

        /**
         * Get the future associated with the request ID.
         *
         * <p>
         * This method is called from native code.
         *
         * @param requestId to identify the future
         * @return the future associated with the request ID
         */
        private static CompletableFuture<?> get(long requestId) {
            return INSTANCE.registry.get(requestId);
        }

        /**
         * Take the future associated with the request ID.
         *
         * @param requestId to identify the future
         * @return the future associated with the request ID
         */
        @SuppressWarnings("unchecked")
        private static <T> CompletableFuture<T> take(long requestId) {
            final CompletableFuture<?> f = get(requestId);
            if (f != null) {
                f.whenComplete((r, e) -> INSTANCE.registry.remove(requestId));
            }
            return (CompletableFuture<T>) f;
        }
    }

    public final OperatorInfo info;

    private final AsyncExecutor executor;

    /**
     * Construct an OpenDAL operator.
     *
     * @param config the config of the underneath service to access data from.
     */
    public static AsyncOperator of(ServiceConfig config) {
        return of(config, null);
    }

    /**
     * Construct an OpenDAL operator.
     *
     * @param executor the underneath executor to run async operations; {@code null} to use a default global executor.
     */
    public static AsyncOperator of(ServiceConfig config, AsyncExecutor executor) {
        final String scheme = config.scheme();
        final Map<String, String> map = config.configMap();
        return of(scheme, map, executor);
    }

    /**
     * Construct an OpenDAL operator:
     *
     * <p>
     * You can find all possible schemes <a href="https://docs.rs/opendal/latest/opendal/enum.Scheme.html">here</a>
     * and see what config options each service supports.
     *
     * @param scheme the name of the underneath service to access data from.
     * @param map    a map of properties to construct the underneath operator.
     */
    public static AsyncOperator of(String scheme, Map<String, String> map) {
        return of(scheme, map, null);
    }

    /**
     * Construct an OpenDAL operator:
     *
     * <p>
     * You can find all possible schemes <a href="https://docs.rs/opendal/latest/opendal/enum.Scheme.html">here</a>
     * and see what config options each service supports.
     *
     * @param scheme   the name of the underneath service to access data from.
     * @param map      a map of properties to construct the underneath operator.
     * @param executor the underneath executor to run async operations; {@code null} to use a default global executor.
     */
    public static AsyncOperator of(String scheme, Map<String, String> map, AsyncExecutor executor) {
        final long nativeHandle = withExecutor(executor, handle -> constructor(scheme, map, handle));
        final OperatorInfo info = makeOperatorInfo(nativeHandle);
        return new AsyncOperator(nativeHandle, executor, info);
    }

    /**
     * Creates an asynchronous operator from a trusted URI such as {@code memory://}.
     *
     * @see #fromUri(String, Map, AsyncExecutor)
     */
    public static AsyncOperator fromUri(String uri) {
        return of(uri, Collections.emptyMap());
    }

    /**
     * Creates an asynchronous operator from a trusted URI and extra options using the default executor.
     *
     * @see #fromUri(String, Map, AsyncExecutor)
     */
    public static AsyncOperator fromUri(String uri, Map<String, String> options) {
        return of(uri, options);
    }

    /**
     * Creates an asynchronous operator from a trusted URI using the supplied executor.
     * Use {@link #fromUri(String)} for the default executor.
     *
     * @see #fromUri(String, Map, AsyncExecutor)
     */
    public static AsyncOperator fromUri(String uri, AsyncExecutor executor) {
        return of(uri, Collections.emptyMap(), executor);
    }

    /**
     * Creates an asynchronous operator from a trusted URI and extra options.
     *
     * <p>OpenDAL decodes query options and compares keys ignoring ASCII case. The last query value
     * wins, then the map overrides matching keys only. Services resolve conflicts with URI components.
     * Use {@code context.<name>.<field>} for runtime resources, {@code layers} for the comma-separated
     * list of layers (inner to outer), and {@code layer.<name>.<field>} for their options.</p>
     *
     * @param uri a trusted operator URI
     * @param options trusted extra options, with one spelling per key
     * @param executor the executor to keep open while using the operator, or {@code null} for the default
     * @throws OpenDALException with code {@code ConfigInvalid} for URI parse errors or malformed
     *     scoped keys, or {@code Unsupported} for unregistered services, context providers or listed layers
     */
    public static AsyncOperator fromUri(String uri, Map<String, String> options, AsyncExecutor executor) {
        return of(uri, options, executor);
    }

    private AsyncOperator(long nativeHandle, AsyncExecutor executor, OperatorInfo info) {
        super(nativeHandle);
        this.info = info;
        this.executor = executor;
    }

    /**
     * Clone a new operator that is identical to this one. The new operator has its own lifecycle.
     *
     * <p>Since an operator will release all its resource and "flush" on lifecycle end, this method
     * is suitable to create a narrowed "scope" while avoiding creating a brand-new operator for each
     * scope.
     *
     * @return the cloned operator.
     */
    public AsyncOperator duplicate() {
        final long nativeHandle = withHandle(AsyncOperator::duplicate);
        return new AsyncOperator(nativeHandle, executor, info);
    }

    /**
     * Create a new operator that is layered with the given layer.
     *
     * <p>Note that the current operator is not modified. The returned operator is a new instance.
     * You must close the current operator on demand to avoid resource leak.
     *
     * @param layer the layer to be applied.
     *
     * @return the layered new operator.
     */
    public AsyncOperator layer(Layer layer) {
        final long nativeHandle = withHandle(handle -> layer.layer(handle));
        return new AsyncOperator(nativeHandle, executor, makeOperatorInfo(nativeHandle));
    }

    /**
     * Create a new operator that performs every operation blocking.
     *
     * <p>Note that the current operator is not modified. The returned operator is a new instance.
     * You must close the current operator on demand to avoid resource leak.
     *
     * @return the blocking new operator.
     */
    public Operator blocking() {
        final long nativeHandle = withOperatorAndExecutor(AsyncOperator::makeBlockingOp);
        return new Operator(nativeHandle, info);
    }

    public CompletableFuture<Void> write(String path, String content) {
        return write(
                path,
                content.getBytes(StandardCharsets.UTF_8),
                WriteOptions.builder().build());
    }

    public CompletableFuture<Void> write(String path, byte[] content) {
        return write(path, content, WriteOptions.builder().build());
    }

    public CompletableFuture<Void> write(String path, String content, WriteOptions options) {
        return write(path, content.getBytes(StandardCharsets.UTF_8), options);
    }

    public CompletableFuture<Void> write(String path, byte[] content, WriteOptions options) {
        final long requestId = withOperatorAndExecutor((op, exec) -> write(op, exec, path, content, options));
        return AsyncRegistry.take(requestId);
    }

    public CompletableFuture<Metadata> stat(String path) {
        return stat(path, StatOptions.builder().build());
    }

    public CompletableFuture<Metadata> stat(String path, StatOptions options) {
        final long requestId = withOperatorAndExecutor((op, exec) -> stat(op, exec, path, options));
        return AsyncRegistry.take(requestId);
    }

    public CompletableFuture<byte[]> read(String path) {
        return read(path, ReadOptions.builder().build());
    }

    public CompletableFuture<byte[]> read(String path, long offset, long length) {
        return read(path, ReadOptions.builder().offset(offset).length(length).build());
    }

    public CompletableFuture<byte[]> read(String path, ReadOptions options) {
        final long requestId = withOperatorAndExecutor((op, exec) -> read(op, exec, path, options));
        return AsyncRegistry.take(requestId);
    }

    public CompletableFuture<PresignedRequest> presignRead(String path, Duration duration) {
        return presignRead(path, duration, ReadOptions.builder().build());
    }

    /**
     * Creates a presigned read request with the given options.
     *
     * <p>The service must support presigning this operation. Support for individual options
     * depends on the service. Send the returned HTTP method and headers along with the URI.
     *
     * @param path the path of the object.
     * @param duration how long the presigned request remains valid.
     * @param options the read options to include in the presigned request.
     * @return the presigned request.
     * @throws IllegalArgumentException if the duration is negative.
     * @throws ArithmeticException if the duration exceeds {@link Long#MAX_VALUE} nanoseconds.
     */
    public CompletableFuture<PresignedRequest> presignRead(String path, Duration duration, ReadOptions options) {
        final long expire = toNanos(duration);
        final long requestId = withOperatorAndExecutor((op, exec) -> presignRead(op, exec, path, expire, options));
        return AsyncRegistry.take(requestId);
    }

    public CompletableFuture<PresignedRequest> presignWrite(String path, Duration duration) {
        return presignWrite(path, duration, WriteOptions.builder().build());
    }

    /**
     * Creates a presigned write request with the given options.
     *
     * <p>The service must support presigning this operation. Support for individual options
     * depends on the service. Send the returned HTTP method and headers along with the URI.
     *
     * @param path the path of the object.
     * @param duration how long the presigned request remains valid.
     * @param options the write options to include in the presigned request.
     * @return the presigned request.
     * @throws IllegalArgumentException if the duration is negative.
     * @throws ArithmeticException if the duration exceeds {@link Long#MAX_VALUE} nanoseconds.
     */
    public CompletableFuture<PresignedRequest> presignWrite(String path, Duration duration, WriteOptions options) {
        final long expire = toNanos(duration);
        final long requestId = withOperatorAndExecutor((op, exec) -> presignWrite(op, exec, path, expire, options));
        return AsyncRegistry.take(requestId);
    }

    public CompletableFuture<PresignedRequest> presignStat(String path, Duration duration) {
        return presignStat(path, duration, StatOptions.builder().build());
    }

    /**
     * Creates a presigned stat request with the given options.
     *
     * <p>The service must support presigning this operation. Support for individual options
     * depends on the service. Send the returned HTTP method and headers along with the URI.
     *
     * @param path the path of the object.
     * @param duration how long the presigned request remains valid.
     * @param options the stat options to include in the presigned request.
     * @return the presigned request.
     * @throws IllegalArgumentException if the duration is negative.
     * @throws ArithmeticException if the duration exceeds {@link Long#MAX_VALUE} nanoseconds.
     */
    public CompletableFuture<PresignedRequest> presignStat(String path, Duration duration, StatOptions options) {
        final long expire = toNanos(duration);
        final long requestId = withOperatorAndExecutor((op, exec) -> presignStat(op, exec, path, expire, options));
        return AsyncRegistry.take(requestId);
    }

    /**
     * Converts a presign duration to the nanosecond count the native layer expects.
     *
     * <p>The native layer interprets the value as an unsigned 64-bit count, so reject
     * negative durations before passing the value to JNI.
     */
    private static long toNanos(Duration duration) {
        if (duration.isNegative()) {
            throw new IllegalArgumentException("duration must be non-negative");
        }
        return duration.toNanos();
    }

    public CompletableFuture<Void> delete(String path) {
        return delete(path, DeleteOptions.builder().build());
    }

    /**
     * Deletes the given path with the supplied options. A missing file is a successful
     * no-op when all conditions hold. For recursive directory deletion, include the
     * trailing slash in the path.
     *
     * @param path the path to delete
     * @param options the delete options
     * @return a future that completes exceptionally with an {@link OpenDALException}
     *     if an option is unsupported, a condition fails, or deletion fails
     */
    public CompletableFuture<Void> delete(String path, DeleteOptions options) {
        final long requestId = withOperatorAndExecutor((op, exec) -> delete(op, exec, path, options));
        return AsyncRegistry.take(requestId);
    }

    /**
     * Restores the latest recoverable deletion. An already live file needs no action.
     * Requires {@link Capability#restore}.
     *
     * @param path the file to restore
     * @return a future that completes when the restore succeeds
     * @see #restore(String, RestoreOptions)
     */
    public CompletableFuture<Void> restore(String path) {
        return restore(path, RestoreOptions.builder().build());
    }

    /**
     * Restores the given path from its latest deleted state or from the selected version.
     *
     * @param path the path to restore
     * @param options the restore options
     * @return a future that completes exceptionally with an {@link OpenDALException}
     *     if an option is unsupported, a condition fails, or restoration fails
     */
    public CompletableFuture<Void> restore(String path, RestoreOptions options) {
        final long requestId = withOperatorAndExecutor((op, exec) -> restore(op, exec, path, options));
        return AsyncRegistry.take(requestId);
    }

    public CompletableFuture<Void> createDir(String path) {
        final long requestId = withOperatorAndExecutor((op, exec) -> createDir(op, exec, path));
        return AsyncRegistry.take(requestId);
    }

    public CompletableFuture<Void> copy(String sourcePath, String targetPath) {
        final long requestId = withOperatorAndExecutor((op, exec) -> copy(op, exec, sourcePath, targetPath));
        return AsyncRegistry.take(requestId);
    }

    /**
     * Copies a file with the supplied options.
     *
     * @param sourcePath the path of the source file
     * @param targetPath the path of the destination file
     * @param options the copy options
     * @return a future that completes exceptionally with an {@link OpenDALException}
     *     if core validation or the copy fails, including unsupported options and failed conditions
     * @throws OpenDALException synchronously if JNI cannot convert an invalid numeric option
     *     or a user metadata entry with a null or non-string key or value
     * @see CopyOptions
     */
    public CompletableFuture<Void> copy(String sourcePath, String targetPath, CopyOptions options) {
        Objects.requireNonNull(options, "options");
        final long requestId =
                withOperatorAndExecutor((op, exec) -> copyWithOptions(op, exec, sourcePath, targetPath, options));
        return AsyncRegistry.take(requestId);
    }

    /**
     * Composes complete source objects into a single destination object with default options.
     *
     * @param sources ordered source object paths
     * @param target destination object path
     * @return a future that completes with metadata of the composed destination object
     * @see #compose(List, String, ComposeOptions)
     */
    public CompletableFuture<Metadata> compose(List<String> sources, String target) {
        return compose(sources, target, ComposeOptions.builder().build());
    }

    /**
     * Composes complete source objects into a single destination object with the supplied options.
     *
     * @param sources ordered source object paths
     * @param target destination object path
     * @param options destination metadata, condition, and execution options
     * @return a future that completes with metadata of the composed destination object, or
     *     completes exceptionally with an {@link OpenDALException} if core validation or composition fails
     * @throws OpenDALException synchronously if JNI cannot convert an invalid numeric option
     *     or a user metadata entry with a null or non-string key or value
     * @see ComposeOptions
     */
    public CompletableFuture<Metadata> compose(List<String> sources, String target, ComposeOptions options) {
        final String[] sourcePaths = ComposeSource.copySourcePaths(sources);
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(options, "options");
        final long requestId = withOperatorAndExecutor((op, exec) -> compose(op, exec, sourcePaths, target, options));
        return AsyncRegistry.take(requestId);
    }

    /**
     * Composes complete source objects with per-source options into a single destination object
     * using default destination options.
     *
     * @param sources ordered compose sources
     * @param target destination object path
     * @return a future that completes with metadata of the composed destination object
     * @see #composeSources(List, String, ComposeOptions)
     */
    public CompletableFuture<Metadata> composeSources(List<ComposeSource> sources, String target) {
        return composeSources(sources, target, ComposeOptions.builder().build());
    }

    /**
     * Composes complete source objects with per-source options into a single destination object
     * with the supplied destination options.
     *
     * @param sources ordered compose sources
     * @param target destination object path
     * @param options destination metadata, condition, and execution options
     * @return a future that completes with metadata of the composed destination object, or
     *     completes exceptionally with an {@link OpenDALException} if core validation or composition fails
     * @throws OpenDALException synchronously if JNI cannot convert an invalid numeric option
     *     or a user metadata entry with a null or non-string key or value
     * @see ComposeSource
     * @see ComposeOptions
     */
    public CompletableFuture<Metadata> composeSources(
            List<ComposeSource> sources, String target, ComposeOptions options) {
        final ComposeSource[] composeSources = ComposeSource.copyComposeSources(sources);
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(options, "options");
        final long requestId =
                withOperatorAndExecutor((op, exec) -> composeSources(op, exec, composeSources, target, options));
        return AsyncRegistry.take(requestId);
    }

    public CompletableFuture<Void> rename(String sourcePath, String targetPath) {
        final long requestId = withOperatorAndExecutor((op, exec) -> rename(op, exec, sourcePath, targetPath));
        return AsyncRegistry.take(requestId);
    }

    /**
     * Renames a file with the supplied destination condition.
     *
     * @see RenameOptions#ifNotExists
     */
    public CompletableFuture<Void> rename(String sourcePath, String targetPath, RenameOptions options) {
        Objects.requireNonNull(options, "options");
        final long requestId =
                withOperatorAndExecutor((op, exec) -> renameWithOptions(op, exec, sourcePath, targetPath, options));
        return AsyncRegistry.take(requestId);
    }

    public CompletableFuture<List<Entry>> list(String path) {
        return list(path, ListOptions.builder().build());
    }

    public CompletableFuture<List<Entry>> list(String path, ListOptions options) {
        final long requestId = withOperatorAndExecutor((op, exec) -> list(op, exec, path, options));
        final CompletableFuture<Entry[]> result = AsyncRegistry.take(requestId);
        return Objects.requireNonNull(result).thenApplyAsync(Arrays::asList);
    }

    private long withOperatorAndExecutor(LongBinaryOperator action) {
        return withHandle(op -> withExecutor(executor, exec -> action.applyAsLong(op, exec)));
    }

    private static long withExecutor(AsyncExecutor executor, LongUnaryOperator action) {
        return executor == null ? action.applyAsLong(0) : executor.withHandle(action::applyAsLong);
    }

    @Override
    protected native void disposeInternal(long handle);

    private static native long duplicate(long nativeHandle);

    private static native long constructor(String scheme, Map<String, String> map, long executorHandle);

    private static native long read(long nativeHandle, long executorHandle, String path, ReadOptions options);

    private static native long write(
            long nativeHandle, long executorHandle, String path, byte[] content, WriteOptions options);

    private static native long delete(long nativeHandle, long executorHandle, String path, DeleteOptions options);

    private static native long restore(long nativeHandle, long executorHandle, String path, RestoreOptions options);

    private static native long stat(long nativeHandle, long executorHandle, String path, StatOptions options);

    private static native long presignRead(
            long nativeHandle, long executorHandle, String path, long duration, ReadOptions options);

    private static native long presignWrite(
            long nativeHandle, long executorHandle, String path, long duration, WriteOptions options);

    private static native long presignStat(
            long nativeHandle, long executorHandle, String path, long duration, StatOptions options);

    private static native OperatorInfo makeOperatorInfo(long nativeHandle);

    private static native long makeBlockingOp(long nativeHandle, long executorHandle);

    private static native long createDir(long nativeHandle, long executorHandle, String path);

    private static native long copy(long nativeHandle, long executorHandle, String sourcePath, String targetPath);

    private static native long copyWithOptions(
            long nativeHandle, long executorHandle, String sourcePath, String targetPath, CopyOptions options);

    private static native long compose(
            long nativeHandle, long executorHandle, String[] sources, String target, ComposeOptions options);

    private static native long composeSources(
            long nativeHandle, long executorHandle, ComposeSource[] sources, String target, ComposeOptions options);

    private static native long rename(long nativeHandle, long executorHandle, String sourcePath, String targetPath);

    private static native long renameWithOptions(
            long nativeHandle, long executorHandle, String sourcePath, String targetPath, RenameOptions options);

    private static native long list(long nativeHandle, long executorHandle, String path, ListOptions options);
}
