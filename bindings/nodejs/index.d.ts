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

// Use the consumer's stream types for fetch interoperability. Older Node types
// only declare the constructors in node:stream/web when the DOM lib is absent.
declare const webStreams: typeof globalThis extends { ReadableStream: unknown; WritableStream: unknown }
  ? typeof globalThis
  : typeof import('node:stream/web')
type ReadableStream<T> = InstanceType<typeof webStreams.ReadableStream<T>>
type WritableStream<T> = InstanceType<typeof webStreams.WritableStream<T>>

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
  interface BlockingLister {
    /** Iterate from the current position. Breaking leaves the remaining entries available to next(). */
    [Symbol.iterator](): IterableIterator<Entry>
    /** Release the cursor. Subsequent next() calls return null. */
    [Symbol.dispose](): void
  }

  interface Lister {
    /** Iterate from the current position. Breaking leaves the remaining entries available to next(). */
    [Symbol.asyncIterator](): AsyncIterableIterator<Entry>
    /** Release the cursor after active I/O. Subsequent next() calls resolve to null. */
    [Symbol.asyncDispose](): Promise<void>
  }

  interface BlockingReader {
    /** Create a readable stream from the underlying reader. */
    createReadStream(options?: ReadableOptions): Readable
    /** Release the reader. Subsequent reads throw with code `Cancelled`. */
    [Symbol.dispose](): void
  }
  interface Reader {
    /**
     * Create a readable stream from the underlying reader.
     * Destroying the stream does not close the reader; call `close()` to cancel
     * an in-flight read and release resources.
     */
    createReadStream(options?: ReadableOptions): Readable

    /**
     * Read bytes on demand from the current cursor as a Web Stream.
     * Cancelling stops further reads. A pending read can still advance the cursor.
     */
    createReadableStream(): ReadableStream<Uint8Array>

    /** Close the reader and cancel pending reads, just like `close()`. */
    [Symbol.asyncDispose](): Promise<void>
  }

  interface BlockingWriter {
    /**
     * Create a writable stream that commits the write on successful completion.
     * Destroying an unfinished stream attempts to abort the writer, including
     * when the supplied signal is already aborted at construction. With
     * `autoDestroy: false`, call `destroy()` on a failed stream to trigger the
     * abort attempt. Cleanup depends on the service. If the stream already has
     * an error, it reports that error.
     */
    createWriteStream(options?: WritableOptions): Writable

    /**
     * Discard local buffers without contacting the service.
     * Before leaving the scope, call `close()` to commit or `abort()` to request cleanup.
     */
    [Symbol.dispose](): void
  }

  interface Writer {
    /**
     * Create a writable stream that commits the write on successful completion.
     * Destroying an unfinished stream waits for pending I/O and attempts to abort the writer.
     * Cleanup depends on the service. If the stream already has an error, it reports that error.
     */
    createWriteStream(options?: WritableOptions): Writable

    /**
     * Create a Web Stream that commits on close. Keep each chunk unchanged until its write settles.
     * Aborting the stream or failing a write or close attempts to abort the underlying writer.
     * If cleanup also fails, the stream reports the original write or close error.
     */
    createWritableStream(): WritableStream<Uint8Array>

    /**
     * Wait for active I/O and discard local buffers without contacting the service.
     * Before leaving the scope, await `close()` to commit or `abort()` to request cleanup.
     */
    [Symbol.asyncDispose](): Promise<void>
  }
}

export * from './config'
export * from './generated'
