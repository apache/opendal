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

import { randomUUID } from 'node:crypto'
import { test, describe, expect, assert } from 'vitest'
import { Writable } from 'node:stream'
import { pipeline } from 'node:stream/promises'
import { setTimeout } from 'node:timers/promises'

import { generateBytes, generateFixedBytes } from '../utils.mjs'

async function readStream(reader) {
  const chunks = []
  await pipeline(
    reader.createReadStream(),
    new Writable({
      write(chunk, encoding, callback) {
        chunks.push(chunk)
        callback()
      },
    }),
  )
  return Buffer.concat(chunks)
}

export function run(capability, { mode, bind, expectError }) {
  const del = bind('delete')
  const read = bind('read')
  const openReader = bind('reader')
  const stat = bind('stat')
  const write = bind('write')
  const readerWithIfMatch = capability.readWithIfMatch && capability.statWithIfMatch
  const readerWithIfNoneMatch = capability.readWithIfNoneMatch && capability.statWithIfNoneMatch
  const readerWithIfModifiedSince = capability.readWithIfModifiedSince && capability.statWithIfModifiedSince
  const readerWithIfUnmodifiedSince = capability.readWithIfUnmodifiedSince && capability.statWithIfUnmodifiedSince
  const readerWithVersionConditions =
    capability.readWithIfVersionMatch &&
    capability.readWithIfVersionNotMatch &&
    capability.statWithIfVersionMatch &&
    capability.statWithIfVersionNotMatch

  describe.runIf(capability.read && capability.write)(`${mode} read options`, () => {
    test('read with range', async () => {
      const size = 3 * 1024 * 1024
      const filename = `random_file_${randomUUID()}`
      const content = generateFixedBytes(size)
      const offset = Math.floor(Math.random() * (size - 1))
      const maxLen = size - offset
      const length = Math.floor(Math.random() * (maxLen - 1)) + 1

      await write(filename, content)

      const bs = await read(filename, {
        offset: BigInt(offset),
        size: BigInt(length),
      })
      expect(bs.length).toBe(length)
      assert.equal(Buffer.compare(bs, content.subarray(offset, offset + length)), 0)

      await del(filename)
    })

    test.runIf(capability.readWithIfMatch)('read with if match', async () => {
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes()

      await write(filename, content)
      const meta = await stat(filename)

      const invalidOptions = {
        ifMatch: '"invalid_etag"',
      }

      await expectError(() => read(filename, invalidOptions)).toThrowError('ConditionNotMatch')

      const bs = await read(filename, {
        ifMatch: meta.etag,
      })

      assert.equal(Buffer.compare(bs, content), 0)

      await del(filename)
    })

    test.runIf(capability.readWithIfNoneMatch)('read with if none match', async () => {
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes()

      await write(filename, content)
      const meta = await stat(filename)

      const invalidOptions = {
        ifNoneMatch: meta.etag,
      }

      await expectError(() => read(filename, invalidOptions)).toThrowError('ConditionNotMatch')

      const bs = await read(filename, {
        ifNoneMatch: '"invalid_etag"',
      })

      assert.equal(Buffer.compare(bs, content), 0)

      await del(filename)
    })

    test.runIf(capability.readWithIfModifiedSince)('read with if modified since', async () => {
      const size = 3 * 1024 * 1024
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes(size)

      await write(filename, content)
      const meta = await stat(filename)

      const sinceMinus = new Date(meta.lastModified)
      sinceMinus.setSeconds(sinceMinus.getSeconds() - 1)
      const bs = await read(filename, { ifModifiedSince: sinceMinus.toISOString() })
      assert.equal(Buffer.compare(bs, content), 0)

      await setTimeout(1000)

      const sinceAdd = new Date(meta.lastModified)
      sinceAdd.setSeconds(sinceAdd.getSeconds() + 1)

      await expectError(() => read(filename, { ifModifiedSince: sinceAdd.toISOString() })).toThrowError(
        'ConditionNotMatch',
      )
      await del(filename)
    })

    test.runIf(capability.readWithIfUnmodifiedSince)('read with if unmodified since', async () => {
      const size = 3 * 1024 * 1024
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes(size)

      await write(filename, content)
      const meta = await stat(filename)

      const sinceMinus = new Date(meta.lastModified)
      sinceMinus.setSeconds(sinceMinus.getSeconds() - 3600)
      await expectError(() => read(filename, { ifUnmodifiedSince: sinceMinus.toISOString() })).toThrowError(
        'ConditionNotMatch',
      )

      await setTimeout(1000)

      const sinceAdd = new Date(meta.lastModified)
      sinceAdd.setSeconds(sinceAdd.getSeconds() + 1)

      const bs = await read(filename, { ifUnmodifiedSince: sinceAdd.toISOString() })
      assert.equal(Buffer.compare(bs, content), 0)

      await del(filename)
    })

    test.runIf(capability.readWithVersion)('read with version', async () => {
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes()

      await write(filename, content)
      const meta = await stat(filename)
      const data = await read(filename, { version: meta.version })
      assert.equal(Buffer.compare(data, content), 0)

      await write(filename, Buffer.from('1'))
      // After writing new data, we can still read the first version data
      const secondData = await read(filename, { version: meta.version })
      assert.equal(Buffer.compare(secondData, content), 0)

      await del(filename)
    })

    test.runIf(capability.readWithVersion)('read with not existing version', async () => {
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes()

      await write(filename, content)
      const meta = await stat(filename)

      const filename2 = `random_file_${randomUUID()}`
      const content2 = generateBytes()
      await write(filename2, content2)

      await expectError(() => read(filename2, { version: meta.version })).toThrowError('NotFound')

      await del(filename)
      await del(filename2)
    })

    test.runIf(capability.readWithIfVersionMatch && capability.readWithIfVersionNotMatch)(
      'read with version conditions',
      async () => {
        const filename = `random_file_${randomUUID()}`
        const content = generateBytes()
        await write(filename, generateBytes())
        const stale = (await stat(filename)).version
        expect(stale).toBeTypeOf('string')
        await write(filename, content)
        const current = (await stat(filename)).version
        expect(current).toBeTypeOf('string')

        assert.equal(Buffer.compare(await read(filename, { ifVersionMatch: current }), content), 0)
        await expectError(() => read(filename, { ifVersionMatch: stale })).toThrowError('ConditionNotMatch')
        assert.equal(Buffer.compare(await read(filename, { ifVersionNotMatch: stale }), content), 0)
        await expectError(() => read(filename, { ifVersionNotMatch: current })).toThrowError('ConditionNotMatch')

        await del(filename)
      },
    )
  })

  describe.runIf(capability.read && capability.write)(`${mode} reader options`, () => {
    test.runIf(readerWithIfMatch)('reader with if match', async () => {
      const size = 3 * 1024 * 1024
      const filename = `random_file_${randomUUID()}`
      const content = generateFixedBytes(size)

      await write(filename, content)
      const meta = await stat(filename)

      const invalidOptions = {
        ifMatch: '"invalid_etag"',
      }

      const invalidReader = await openReader(filename, invalidOptions)
      await expectError(() => invalidReader.read(Buffer.alloc(1))).toThrowError('ConditionNotMatch')

      const r = await openReader(filename, { ifMatch: meta.etag })
      const bs = await readStream(r)

      assert.equal(Buffer.compare(bs, content), 0)
      await del(filename)
    })

    test.runIf(readerWithIfNoneMatch)('reader with if none match', async () => {
      const size = 3 * 1024 * 1024
      const filename = `random_file_${randomUUID()}`
      const content = generateFixedBytes(size)

      await write(filename, content)
      const meta = await stat(filename)

      const invalidReader = await openReader(filename, { ifNoneMatch: meta.etag })
      await expectError(() => invalidReader.read(Buffer.alloc(1))).toThrowError('ConditionNotMatch')

      const r = await openReader(filename, { ifNoneMatch: '"invalid_etag"' })
      const bs = await readStream(r)

      assert.equal(Buffer.compare(bs, content), 0)
      await del(filename)
    })

    test.runIf(readerWithIfModifiedSince)('reader with if modified since', async () => {
      const size = 3 * 1024 * 1024
      const filename = `random_file_${randomUUID()}`
      const content = generateFixedBytes(size)

      await write(filename, content)
      const meta = await stat(filename)

      const sinceMinus = new Date(meta.lastModified)
      sinceMinus.setSeconds(sinceMinus.getSeconds() - 1)
      const reader = await openReader(filename, { ifModifiedSince: sinceMinus.toISOString() })
      const buf = await readStream(reader)
      assert.equal(Buffer.compare(buf, content), 0)

      await setTimeout(1000)

      const sinceAdd = new Date(meta.lastModified)
      sinceAdd.setSeconds(sinceAdd.getSeconds() + 1)
      const invalidReader = await openReader(filename, { ifModifiedSince: sinceAdd.toISOString() })
      await expectError(() => invalidReader.read(Buffer.alloc(1))).toThrowError('ConditionNotMatch')

      await del(filename)
    })

    test.runIf(readerWithIfUnmodifiedSince)('reader with if unmodified since', async () => {
      const size = 3 * 1024 * 1024
      const filename = `random_file_${randomUUID()}`
      const content = generateFixedBytes(size)

      await write(filename, content)
      const meta = await stat(filename)

      const sinceMinus = new Date(meta.lastModified)
      sinceMinus.setSeconds(sinceMinus.getSeconds() - 1)

      const invalidReader = await openReader(filename, { ifUnmodifiedSince: sinceMinus.toISOString() })
      await expectError(() => invalidReader.read(Buffer.alloc(1))).toThrowError('ConditionNotMatch')

      await setTimeout(1000)

      const sinceAdd = new Date(meta.lastModified)
      sinceAdd.setSeconds(sinceAdd.getSeconds() + 1)

      const reader = await openReader(filename, { ifUnmodifiedSince: sinceAdd.toISOString() })
      const bs2 = await readStream(reader)
      assert.equal(Buffer.compare(bs2, content), 0)

      await del(filename)
    })

    test.runIf(readerWithVersionConditions)('reader with version conditions', async () => {
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes()
      await write(filename, generateBytes())
      const stale = (await stat(filename)).version
      expect(stale).toBeTypeOf('string')
      await write(filename, content)
      const current = (await stat(filename)).version
      expect(current).toBeTypeOf('string')

      for (const options of [{ ifVersionMatch: stale }, { ifVersionNotMatch: current }]) {
        const reader = await openReader(filename, options)
        await expectError(() => reader.read(Buffer.alloc(1))).toThrowError('ConditionNotMatch')
      }
      const readBytes =
        mode === 'sync'
          ? (reader, buffer) => Number(reader.read(buffer))
          : async (reader, buffer) => Number(await reader.read(buffer))
      for (const options of [{ ifVersionMatch: current }, { ifVersionNotMatch: stale }]) {
        const reader = await openReader(filename, options)
        const buf = Buffer.alloc(content.length)
        let n = 0
        for (let read; (read = await readBytes(reader, buf.subarray(n))) > 0; ) {
          n += read
        }
        assert.equal(Buffer.compare(buf.subarray(0, n), content), 0)
      }

      await del(filename)
    })
  })
}
