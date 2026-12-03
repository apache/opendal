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

import java.io.IOException;
import java.io.OutputStream;
import java.util.Objects;

public class OperatorOutputStream extends OutputStream {
    private static class Writer extends NativeObject {
        /** Guarded by the owning {@link OperatorOutputStream}. */
        private boolean aborting;

        private Writer(long nativeHandle) {
            super(nativeHandle);
        }

        private void abort() {
            aborting = true;
            close();
        }

        @Override
        protected void disposeInternal(long handle) {
            if (aborting) {
                abortWriter(handle);
            } else {
                closeWriter(handle);
            }
        }
    }

    private static final int DEFAULT_MAX_BYTES = 16384;
    private static final int MAX_DIRECT_WRITE_BYTES = 1024 * 1024;

    private final Writer writer;
    private final byte[] bytes;
    private final int maxBatchBytes;

    private int offset = 0;

    /**
     * The first write or flush failure, including one thrown by an override of {@link #flush()}
     * called from {@link #write}. A failed write may leave a prefix in the native writer.
     * Recording the failure prevents {@link #close()} from committing that prefix.
     */
    private Throwable failure;

    public OperatorOutputStream(Operator operator, String path, WriteOptions options) {
        this(operator, path, DEFAULT_MAX_BYTES, MAX_DIRECT_WRITE_BYTES, options);
    }

    /**
     * Creates a stream with the given buffer size and maximum native write size.
     *
     * @throws IllegalArgumentException if maxBytes is not positive
     */
    public OperatorOutputStream(Operator operator, String path, int maxBytes, WriteOptions options) {
        this(operator, path, maxBytes, maxBytes, options);
    }

    private OperatorOutputStream(
            Operator operator, String path, int maxBytes, int maxBatchBytes, WriteOptions options) {
        if (maxBytes <= 0) {
            throw new IllegalArgumentException("maxBytes must be positive");
        }
        Objects.requireNonNull(operator, "operator");
        this.bytes = new byte[maxBytes];
        this.maxBatchBytes = maxBatchBytes;
        this.writer = new Writer(operator.withHandle(handle -> constructWriter(handle, path, options)));
    }

    @Override
    public synchronized void write(int b) throws IOException {
        ensureOpen();
        bytes[offset++] = (byte) b;
        if (offset == bytes.length) {
            try {
                flush();
            } catch (Throwable t) {
                recordFailure(t);
                OperatorOutputStream.<RuntimeException>sneakyThrow(t);
            }
        }
    }

    @Override
    public synchronized void write(byte[] b, int off, int len) throws IOException {
        Objects.requireNonNull(b);
        if (off < 0 || len < 0 || off > b.length - len) {
            throw new IndexOutOfBoundsException();
        }
        ensureOpen();
        while (len > 0) {
            final int count;
            if (offset == 0 && len >= bytes.length) {
                count = Math.min(len, maxBatchBytes);
                writeNative(b, off, count);
            } else {
                count = Math.min(len, bytes.length - offset);
                System.arraycopy(b, off, bytes, offset, count);
                offset += count;
                if (offset == bytes.length) {
                    try {
                        flush();
                    } catch (Throwable t) {
                        recordFailure(t);
                        OperatorOutputStream.<RuntimeException>sneakyThrow(t);
                    }
                    // A flush override may close or abort this stream before returning.
                    ensureOpen();
                }
            }
            off += count;
            len -= count;
        }
    }

    @Override
    public synchronized void flush() {
        ensureOpen();
        if (offset != 0) {
            flushBuffer();
        }
    }

    /**
     * Discards buffered bytes and asks the backend to clean up the unfinished write.
     *
     * <p>Call this before {@link #close()} to abandon an upload, for example when reading
     * the source fails. Cleanup depends on the backend. Data already visible may remain,
     * and a previous object may not be restored.
     *
     * <p>This releases the native writer even if cleanup fails. Subsequent writes and
     * flushes throw {@link IllegalStateException}. Subsequent calls to {@code abort()} or
     * {@code close()} do nothing.
     *
     * @throws OpenDALException if backend cleanup fails or is unsupported
     */
    public synchronized void abort() {
        writer.abort();
    }

    /**
     * Flushes the stream and commits the write.
     * <p>After a recorded write or flush failure, or if the final flush fails, this method
     * asks the backend to abort the unfinished write. It reports the write or flush failure
     * and attaches any cleanup failure as a suppressed exception. Cleanup depends on the backend.
     * If reading the source fails, call {@link #abort()} before closing the stream.
     */
    @Override
    public synchronized void close() {
        if (writer.isDisposed()) {
            return;
        }
        final Throwable priorFailure = failure;
        Throwable writeFailure = priorFailure;
        if (priorFailure == null) {
            try {
                flush();
                // A flush override can catch a failure that the stream has already recorded.
                writeFailure = failure;
            } catch (Throwable t) {
                writeFailure = t;
            }
        }
        if (writeFailure == null) {
            writer.close();
            return;
        }

        Throwable abortFailure = null;
        try {
            writer.abort();
        } catch (Throwable t) {
            abortFailure = t;
        }
        // The caller may already be propagating priorFailure. Throw a fresh exception
        // in that case so try-with-resources can suppress it without self-suppression.
        final Throwable primary = priorFailure == null ? writeFailure : unrecovered(priorFailure);
        if (abortFailure != null && abortFailure != primary) {
            primary.addSuppressed(abortFailure);
        }
        OperatorOutputStream.<RuntimeException>sneakyThrow(primary);
    }

    private void flushBuffer() {
        // Clear the buffered range only after the native write succeeded, so a failed
        // flush() keeps the bytes instead of dropping them silently.
        writeNative(bytes, 0, offset);
        offset = 0;
    }

    private void writeNative(byte[] source, int off, int len) {
        try {
            writeByteRange(writer.nativeHandle, source, off, len);
        } catch (Throwable t) {
            recordFailure(t);
            OperatorOutputStream.<RuntimeException>sneakyThrow(t);
        }
    }

    /** Keeps the first failure and never clears it, so later calls reject the stream. */
    private void recordFailure(Throwable t) {
        if (failure == null) {
            failure = t;
        }
    }

    /**
     * Throws an exception for a failure that did not commit the object.
     *
     * <p>The original throwable may already be the exception a try-with-resources statement is
     * propagating, and that statement suppresses whatever {@link #close()} throws into it.
     * Suppressing an exception into itself makes the JVM throw
     * {@link IllegalArgumentException}, which would replace the real failure, so raise a fresh
     * exception that keeps the original one as its cause.
     */
    private static void throwUnrecovered(Throwable failure) {
        OperatorOutputStream.<RuntimeException>sneakyThrow(unrecovered(failure));
    }

    private static Throwable unrecovered(Throwable failure) {
        if (failure instanceof Error) {
            return new Error("OperatorOutputStream failed, the object was not committed", failure);
        }
        if (failure instanceof OpenDALException) {
            final OpenDALException original = (OpenDALException) failure;
            final OpenDALException reopened = new OpenDALException(original.getCode(), original.getMessage());
            reopened.initCause(original);
            return reopened;
        }
        return new IllegalStateException("OperatorOutputStream failed, the object was not committed", failure);
    }

    @SuppressWarnings("unchecked")
    private static <T extends Throwable> void sneakyThrow(Throwable t) throws T {
        throw (T) t;
    }

    private void ensureOpen() {
        if (writer.isDisposed()) {
            throw new IllegalStateException("OperatorOutputStream is closed");
        }
        // The native writer can no longer receive the buffered bytes, so report the sticky
        // failure instead of buffering writes that will never be sent. Checking the failure
        // also keeps a full buffer from overrunning its array when a failed flush left
        // `offset` at the end of the buffer.
        if (failure != null) {
            throwUnrecovered(failure);
        }
    }

    private static native long constructWriter(long op, String path, WriteOptions options);

    private static native void closeWriter(long writer);

    private static native void abortWriter(long writer);

    private static native void writeByteRange(long writer, byte[] bytes, int off, int len);
}
