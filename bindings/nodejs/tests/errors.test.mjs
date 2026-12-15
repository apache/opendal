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

import assert from 'node:assert/strict'
import { createRequire } from 'node:module'
import { finished } from 'node:stream/promises'
import { describe, test } from 'vitest'

import { CapabilityOverrideLayer, ErrorKind, isOpenDALError, Operator, RetryLayer } from '../index.mjs'

function storageError(kind, retryStatus = 'Permanent') {
  return (err) => {
    assert.ok(err instanceof Error)
    assert.equal(err.code, 'GenericFailure')
    assert.ok(err.message.startsWith(`${kind} (${retryStatus.toLowerCase()})`), err.message)
    assert.equal(err.kind, kind)
    assert.equal(err.retryStatus, retryStatus)
    assert.equal('status' in err, false)
    assert.equal('isPermanent' in err, false)
    assert.equal('isTemporary' in err, false)
    assert.equal('isPersistent' in err, false)
    for (const key of ['kind', 'retryStatus']) {
      const descriptor = Object.getOwnPropertyDescriptor(err, key)
      assert.equal(descriptor?.writable, true)
      assert.equal(descriptor?.enumerable, true)
      assert.equal(descriptor?.configurable, true)
    }
    assert.ok(isOpenDALError(err))
    return true
  }
}

describe('OpenDAL errors', () => {
  const op = new Operator('memory')

  test('preserves the full message and code for sync and async calls', async () => {
    const missing = (err) => {
      assert.match(err.message, /^NotFound \(permanent\) at stat, context: .*service: memory, path: missing.* => .+/)
      return storageError(ErrorKind.NotFound)(err)
    }
    assert.throws(() => op.statSync('missing'), missing)
    await assert.rejects(op.stat('missing'), missing)
    assert.throws(() => op.readSync('missing'), storageError('NotFound'))
    await assert.rejects(op.read('missing'), storageError('NotFound'))
  })

  test('reports unsupported operations and invalid configurations', async () => {
    assert.throws(() => op.restoreSync('file'), storageError('Unsupported'))
    await assert.rejects(op.restore('file'), storageError('Unsupported'))
    assert.throws(() => new Operator('fs'), storageError('ConfigInvalid'))
    assert.throws(() => Operator.fromUri('http://['), storageError('ConfigInvalid'))
    assert.throws(() => new CapabilityOverrideLayer('invalid').build(), storageError('ConfigInvalid'))
    assert.throws(() => op.listSync('/', { glob: '[' }), storageError('ConfigInvalid'))
    await assert.rejects(op.list('/', { glob: '[' }), storageError('ConfigInvalid'))
  })

  test('leaves argument validation and unrelated errors unclassified', async () => {
    const invalid = (err) => {
      assert.ok(err instanceof Error)
      assert.equal(err.code, 'InvalidArg')
      assert.equal(isOpenDALError(err), false)
      assert.equal('kind' in err, false)
      return true
    }
    assert.throws(() => op.readSync('missing', { offset: -1n }), invalid)
    await assert.rejects(op.read('missing', { offset: -1n }), invalid)
    assert.equal(isOpenDALError(new Error('NotFound (permanent)')), false)
    assert.equal(isOpenDALError(null), false)
    assert.equal(isOpenDALError(undefined), false)
    assert.equal(isOpenDALError('NotFound'), false)
    assert.equal(
      isOpenDALError({
        code: 'GenericFailure',
        kind: ErrorKind.NotFound,
        retryStatus: 'Permanent',
      }),
      false,
    )
  })

  test('recovers the original storage failure from reader I/O errors', async () => {
    const missing = storageError('NotFound')
    assert.throws(() => op.readerSync('missing').read(Buffer.alloc(1)), missing)
    await assert.rejects((await op.reader('missing')).read(Buffer.alloc(1)), missing)
    await assert.rejects((await op.reader('missing')).readChunk(1), missing)
    for (const reader of [op.readerSync('missing'), await op.reader('missing')]) {
      const stream = reader.createReadStream()
      const done = finished(stream)
      stream.resume()
      await assert.rejects(done, missing)
    }
  })

  test('preserves conditional write failures through close and stream cleanup', async () => {
    op.writeSync('existing', 'original')
    const options = { ifNotExists: true }
    const conflict = storageError('ConditionNotMatch')
    assert.throws(() => op.writeSync('existing', 'new', options), conflict)
    await assert.rejects(op.write('existing', 'new', options), conflict)

    const blocking = op.writerSync('existing', options)
    blocking.write('new')
    assert.throws(() => blocking.close(), conflict)
    blocking.abort()
    const writer = await op.writer('existing', options)
    await writer.write('new')
    await assert.rejects(writer.close(), conflict)
    await writer.abort()

    for (const w of [op.writerSync('existing', options), await op.writer('existing', options)]) {
      const stream = w.createWriteStream()
      const done = finished(stream)
      stream.end('new')
      await assert.rejects(done, conflict)
    }
    assert.equal(op.readSync('existing').toString(), 'original')
  })

  test('lister.next reports temporary failures and retries exhausted by RetryLayer', async () => {
    const fs = new Operator('fs', { root: process.cwd() })
    const retry = new RetryLayer()
    retry.maxTimes = 1
    retry.minDelay = 1
    retry.maxDelay = 1
    // The filesystem rejects a NUL in a directory name when the lister first reads it;
    // core maps io::ErrorKind::InvalidInput to Unexpected + temporary (raw/std_io_util.rs).
    for (const [operator, status] of [
      [fs, 'Temporary'],
      [fs.layer(retry.build()), 'Persistent'],
    ]) {
      const failure = storageError('Unexpected', status)
      const blocking = operator.listerSync('bad\0name/')
      assert.throws(() => blocking.next(), failure)
      const lister = await operator.lister('bad\0name/')
      await assert.rejects(lister.next(), failure)
    }
  })

  test('CommonJS exposes the same error metadata and guard', async () => {
    const cjs = createRequire(import.meta.url)('../index.cjs')
    const memory = new cjs.Operator('memory')
    const missing = storageError(cjs.ErrorKind.NotFound)
    assert.throws(() => memory.statSync('missing'), missing)
    await assert.rejects(memory.stat('missing'), missing)
    await assert.rejects(memory.read('missing'), cjs.isOpenDALError)
  })

  test('remains compatible with HTTP status assignment and avoids JS coercion hazards', async () => {
    // Frameworks such as Koa and http-errors assign `err.status = 500` in strict mode;
    // the guard, kind, and retryStatus must survive the assignment intact.
    try {
      await op.read('missing')
      assert.fail('expected read to reject')
    } catch (err) {
      assert.ok(isOpenDALError(err))
      err.status = 500
      assert.equal(err.status, 500)
      assert.ok(isOpenDALError(err))
      assert.equal(err.kind, ErrorKind.NotFound)
      assert.equal(err.retryStatus, 'Permanent')
    }

    // Defining own data properties must not trigger setters on Object.prototype.
    let setterCalled = false
    Object.defineProperty(Object.prototype, 'kind', {
      configurable: true,
      set() {
        setterCalled = true
      },
    })
    Object.defineProperty(Object.prototype, 'cause', {
      configurable: true,
      value: {},
    })
    const originalToString = Error.prototype.toString
    Error.prototype.toString = () => {
      throw new Error('toString must not run during error creation')
    }
    let syncErr
    let asyncErr
    try {
      try {
        op.statSync('missing')
      } catch (err) {
        syncErr = err
      }
      try {
        await op.stat('missing')
      } catch (err) {
        asyncErr = err
      }
    } finally {
      Error.prototype.toString = originalToString
      delete Object.prototype.kind
      delete Object.prototype.cause
    }
    assert.ok(storageError('NotFound')(syncErr))
    assert.ok(storageError('NotFound')(asyncErr))
    assert.equal(setterCalled, false)

    // Near the JS stack limit, throwing a storage error must unwind cleanly with RangeError.
    let caughtStorageErrors = 0
    const recurse = () => {
      try {
        op.statSync('missing')
      } catch (err) {
        if (isOpenDALError(err)) {
          caughtStorageErrors += 1
        }
      }
      recurse()
    }
    assert.throws(recurse, RangeError)
    assert.ok(caughtStorageErrors > 0)
  })
})
