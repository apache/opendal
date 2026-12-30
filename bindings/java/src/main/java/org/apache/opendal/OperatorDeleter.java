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

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Deletes multiple paths synchronously through a reusable Rust core deleter.
 *
 * <p>OpenDAL leverages batch deletion and optional concurrency configured via
 * {@link DeleterOptions}. Submitting a path with {@link #delete(String)} or
 * {@link #delete(String, DeleteOptions)} means the deleter accepted it; backend work may
 * still be buffered or running in the background. Call {@link #flush()} or {@link #close()}
 * to wait for all accepted deletions to complete.
 *
 * <p>Use try-with-resources to guarantee native resources are released. Closing the creating
 * operator leaves this deleter usable. Call {@link #flush()} before {@link #close()} if you
 * need to retry a failed flush: {@link #flush()} retains failed and unknown entries while
 * keeping the deleter open, whereas {@link #close()} flushes pending deletions and always
 * releases the native handle.
 *
 * <p>Use one consumer. Overlapping calls fail with {@link IllegalStateException}. Repeated
 * closes have no effect.
 *
 * @see Operator#createDeleter()
 * @see Operator#createDeleter(DeleterOptions)
 * @see DeleterOptions
 */
public final class OperatorDeleter extends NativeObject {
    private final AtomicBoolean inUse = new AtomicBoolean();

    OperatorDeleter(long nativeHandle) {
        super(nativeHandle);
    }

    /**
     * Submits a path for deletion with default delete options.
     *
     * @param path the path to delete
     * @throws OpenDALException if options are invalid, unsupported, a condition fails,
     *     or an earlier background deletion task failed
     * @throws OpenDALPanicException if native deletion panics
     * @throws IllegalStateException if closed or another call is in progress
     */
    public void delete(String path) {
        delete(path, DeleteOptions.builder().build());
    }

    /**
     * Submits a path for deletion with per-entry delete options.
     *
     * <p>A successful return means the entry was accepted. Call {@link #flush()} or
     * {@link #close()} to wait for all accepted deletions to complete. When configured with
     * concurrency greater than one, an error (including one from an earlier background task)
     * leaves the current entry unaccepted.
     *
     * @param path the path to delete
     * @param options the per-entry delete options
     * @throws OpenDALException if options are invalid, unsupported, a condition fails,
     *     or an earlier background deletion task failed
     * @throws OpenDALPanicException if native deletion panics
     * @throws IllegalStateException if closed or another call is in progress
     */
    public void delete(String path, DeleteOptions options) {
        useHandle(handle -> {
            Objects.requireNonNull(path, "path");
            Objects.requireNonNull(options, "options");
            if (!inUse.compareAndSet(false, true)) {
                throw new IllegalStateException(
                        isDisposed() ? "OperatorDeleter is closed" : "OperatorDeleter is already in use");
            }
            try {
                deletePath(handle, path, options);
            } finally {
                inUse.set(false);
            }
        });
    }

    /**
     * Flushes accepted entries and waits for their deletions to complete, keeping this deleter
     * open and usable.
     *
     * <p>If flushing fails, failed entries and entries whose outcome is unknown remain retained
     * so the caller can retry {@link #flush()} or {@link #close()}.
     *
     * @throws OpenDALException if any pending deletion fails
     * @throws OpenDALPanicException if native flushing panics
     * @throws IllegalStateException if closed or another call is in progress
     */
    public void flush() {
        useHandle(handle -> {
            if (!inUse.compareAndSet(false, true)) {
                throw new IllegalStateException(
                        isDisposed() ? "OperatorDeleter is closed" : "OperatorDeleter is already in use");
            }
            try {
                flushDeleter(handle);
            } finally {
                inUse.set(false);
            }
        });
    }

    /**
     * Flushes any pending deletions, waits for them to complete, and releases native resources.
     *
     * <p>This method always releases the native deleter, even if flushing throws. Call
     * {@link #flush()} first if you want to retry a failed flush before closing. Repeated calls
     * have no effect.
     *
     * @throws OpenDALException if any pending deletion fails during the final flush
     * @throws OpenDALPanicException if native flushing panics
     * @throws IllegalStateException if another call is currently in progress
     */
    @Override
    public void close() {
        if (isDisposed()) {
            return;
        }
        try {
            useHandle(handle -> {
                if (!inUse.compareAndSet(false, true)) {
                    throw new IllegalStateException("OperatorDeleter is already in use");
                }
                try {
                    flushDeleter(handle);
                } finally {
                    // Leave inUse permanently true after marking disposed so any thread that
                    // already entered useHandle before super.close() cannot acquire the native
                    // handle after close() finishes. NativeObject defers disposeInternal until
                    // every active useHandle call exits.
                    super.close();
                }
            });
        } catch (IllegalStateException ex) {
            if (isDisposed()) {
                return;
            }
            throw ex;
        }
    }

    @Override
    protected void disposeInternal(long handle) {
        disposeDeleter(handle);
    }

    private static native void deletePath(long deleter, String path, DeleteOptions options);

    private static native void flushDeleter(long deleter);

    private static native void disposeDeleter(long deleter);
}
