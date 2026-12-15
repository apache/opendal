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
import type { ErrorKind } from './generated'

export type ErrorStatus = 'Permanent' | 'Temporary' | 'Persistent'

/** A storage error thrown by OpenDAL or reported by a reader or writer stream. */
export interface OpenDALError extends Error {
  readonly code: 'GenericFailure'
  readonly kind: ErrorKind
  readonly status: ErrorStatus
  /** The operation may succeed on retry. */
  readonly isTemporary: boolean
  /** The operation needs an external change before it can succeed. */
  readonly isPermanent: boolean
  /** The failure persisted after retries. */
  readonly isPersistent: boolean
}

/** Check whether a caught value is an Error with OpenDAL metadata. */
export function isOpenDALError(value: unknown): value is OpenDALError

declare module './generated' {
  interface BlockingReader {
    /** Create a readable stream from the underlying reader. */
    createReadStream(options?: ReadableOptions): Readable
  }
  interface Reader {
    /** Create a readable stream from the underlying reader. */
    createReadStream(options?: ReadableOptions): Readable
  }

  interface BlockingWriter {
    /**
     * Create a writable stream that commits the write on successful completion.
     *
     * If the commit fails, the stream reports the original commit error. By default,
     * it destroys itself and attempts to abort the writer. With `autoDestroy: false`,
     * call `destroy()` on the failed stream to trigger the abort attempt.
     */
    createWriteStream(options?: WritableOptions): Writable
  }

  interface Writer {
    /**
     * Create a writable stream that commits the write on successful completion.
     * Destroying an unfinished stream waits for pending I/O and attempts to abort the writer.
     * Cleanup depends on the service. If the stream already has an error, it reports that error.
     */
    createWriteStream(options?: WritableOptions): Writable
  }
}

export * from './generated'
