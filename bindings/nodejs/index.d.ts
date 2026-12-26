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

import { Readable, ReadableOptions, Writable, WritableOptions } from 'node:stream'
import type {
  CapabilityOverrideLayer,
  ConcurrentLimitLayer,
  Entry,
  ErrorKind,
  LoggingLayer,
  RetryLayer,
  ThrottleLayer,
  TimeoutLayer,
} from './generated'

export type RetryStatus = 'Permanent' | 'Temporary' | 'Persistent'

/** A storage error thrown by OpenDAL or reported by a reader or writer stream. */
export interface OpenDALError extends Error {
  readonly code: 'GenericFailure'
  readonly kind: ErrorKind
  readonly retryStatus: RetryStatus
}

/** Check whether a caught value is an Error with OpenDAL metadata. */
export function isOpenDALError(value: unknown): value is OpenDALError

/** Built-in layer constructors grouped under a single namespace object. */
export const layers: {
  readonly CapabilityOverrideLayer: typeof CapabilityOverrideLayer
  readonly ConcurrentLimitLayer: typeof ConcurrentLimitLayer
  readonly LoggingLayer: typeof LoggingLayer
  readonly RetryLayer: typeof RetryLayer
  readonly ThrottleLayer: typeof ThrottleLayer
  readonly TimeoutLayer: typeof TimeoutLayer
}

declare module './generated' {
  interface BlockingLister extends Disposable {
    /** Iterate from the current position. Breaking leaves the remaining entries available to next(). */
    [Symbol.iterator](): IterableIterator<Entry>
  }

  interface Lister extends AsyncDisposable {
    /** Iterate from the current position. Breaking leaves the remaining entries available to next(). */
    [Symbol.asyncIterator](): AsyncIterableIterator<Entry>
  }

  interface BlockingReader extends Disposable {
    /** Create a readable stream from the underlying reader. */
    createReadStream(options?: ReadableOptions): Readable
  }
  interface Reader extends AsyncDisposable {
    /** Read on demand. End of input, cancellation and read errors close this reader. */
    createReadableStream(): ReadableStream<Uint8Array>

    /** Create a readable stream from the underlying reader. */
    createReadStream(options?: ReadableOptions): Readable
  }

  interface BlockingWriter extends Disposable {
    /**
     * Create a writable stream that commits the write on successful completion.
     *
     * If the commit fails, the stream reports the original commit error. By default,
     * it destroys itself and attempts to abort the writer. With `autoDestroy: false`,
     * call `destroy()` on the failed stream to trigger the abort attempt.
     */
    createWriteStream(options?: WritableOptions): Writable
  }

  interface Writer extends AsyncDisposable {
    /**
     * Commit on close and attempt to abort on failure or cancellation.
     * Keep each chunk unchanged until its write promise settles.
     */
    createWritableStream(): WritableStream<Uint8Array>

    /**
     * Create a writable stream that commits the write on successful completion.
     * Destroying an unfinished stream waits for pending I/O and attempts to abort the writer.
     * Cleanup depends on the service. If the stream already has an error, it reports that error.
     */
    createWriteStream(options?: WritableOptions): Writable
  }
}

export * from './generated'
