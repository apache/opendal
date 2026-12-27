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

import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Iterates over a listing synchronously, buffering at most one Java entry.
 * The service may fetch or buffer a page at a time. Both iteration methods can block.
 * After exhaustion or a listing failure, {@link #hasNext()} returns false and
 * {@link #next()} throws {@link NoSuchElementException}.
 *
 * <p>Use try-with-resources even if you read every entry. Closing the creating operator
 * leaves this lister usable. Returned entries remain valid after either object closes.
 *
 * <p>Use one consumer. Overlapping iteration calls fail with {@link IllegalStateException}.
 * Closing prevents new calls and releases resources after any active call finishes.
 * It does not cancel a request already in progress. Repeated closes have no effect.
 *
 * @see Operator#createLister(String, ListOptions)
 */
public final class OperatorLister extends NativeObject implements Iterator<Entry> {
    private final AtomicBoolean advancing = new AtomicBoolean();
    private Entry buffered;
    private boolean finished;

    OperatorLister(long nativeHandle) {
        super(nativeHandle);
    }

    /**
     * Checks for another entry without consuming it. Repeated checks reuse the buffered entry.
     *
     * @return whether another entry is available
     * @throws OpenDALException if listing fails
     * @throws OpenDALPanicException if native iteration panics
     * @throws IllegalStateException if closed or another iteration call is in progress
     */
    @Override
    public boolean hasNext() {
        return withHandle(handle -> advance(handle, false)) != null;
    }

    /**
     * Consumes the next entry, fetching it if necessary.
     *
     * @return the next entry
     * @throws NoSuchElementException if there are no more entries
     * @throws OpenDALException if listing fails
     * @throws OpenDALPanicException if native iteration panics
     * @throws IllegalStateException if closed or another iteration call is in progress
     */
    @Override
    public Entry next() {
        Entry entry = withHandle(handle -> advance(handle, true));
        if (entry == null) {
            throw new NoSuchElementException();
        }
        return entry;
    }

    private Entry advance(long handle, boolean consume) {
        // withHandle prevents disposal, but Rust also needs exclusive access to the cursor.
        if (!advancing.compareAndSet(false, true)) {
            throw new IllegalStateException("OperatorLister is already in use");
        }
        try {
            if (buffered == null && !finished) {
                // A failed native pull is terminal, including a panic or conversion failure.
                finished = true;
                buffered = nextEntry(handle);
                finished = buffered == null;
            }
            Entry entry = buffered;
            if (consume) {
                buffered = null;
            }
            return entry;
        } finally {
            advancing.set(false);
        }
    }

    @Override
    protected void disposeInternal(long handle) {
        buffered = null;
        disposeLister(handle);
    }

    private static native Entry nextEntry(long lister);

    private static native void disposeLister(long lister);
}
