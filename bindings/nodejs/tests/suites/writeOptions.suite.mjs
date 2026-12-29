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
import { setTimeout } from 'node:timers/promises'
import { test, describe, expect, assert, onTestFinished } from 'vitest'

import { EntryMode, Metadata } from '../../index.mjs'
import { CHECK_INPUT, generateBytes, generateFixedBytes } from '../utils.mjs'

export function run(capability, { mode, bind, expectError }) {
  const del = bind('delete')
  const exists = bind('exists')
  const read = bind('read')
  const stat = bind('stat')
  const write = bind('write')

  describe.runIf(capability.read && capability.write && capability.stat)(`${mode} writeOptions test`, () => {
    test.runIf(capability.writeCanMulti)('write with concurrent', async () => {
      const size = 3 * 1024 * 1024
      const filename = `random_file_${randomUUID()}`
      const content = generateFixedBytes(size)

      await write(filename, content, {
        concurrent: 2,
        chunk: BigInt(1024 * 1024),
      })

      const bs = await read(filename)
      assert.equal(Buffer.compare(bs, content), 0)

      await del(filename)
    })

    test.runIf(capability.writeWithIfNotExists)('write with if not exists', async () => {
      const size = 3 * 1024 * 1024
      const filename = `random_file_${randomUUID()}`
      const content = generateFixedBytes(size)

      const meta = await write(filename, content, {
        ifNotExists: true,
      })
      assert.instanceOf(meta, Metadata)

      await expectError(() => write(filename, content, { ifNotExists: true })).toThrowError('ConditionNotMatch')

      await del(filename)
    })

    test('write with cache control', async () => {
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes()

      const target_cache_control = 'no-cache, no-store, max-age=300'
      await write(filename, content, {
        cacheControl: target_cache_control,
      })

      const meta = await stat(filename)
      expect(meta.mode).toBe(EntryMode.FILE)
      assert.equal(Buffer.compare(await read(filename), content), 0)
      expect(meta.contentLength).toBe(BigInt(content.length))

      await del(filename)
    })

    test('write with content type', async () => {
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes()

      const target_content_type = 'application/json'
      await write(filename, content, {
        contentType: target_content_type,
      })

      const meta = await stat(filename)
      expect(meta.mode).toBe(EntryMode.FILE)
      assert.equal(Buffer.compare(await read(filename), content), 0)
      expect(meta.contentLength).toBe(BigInt(content.length))

      await del(filename)
    })

    test('write with content disposition', async () => {
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes()

      const target_content_disposition = 'attachment; filename="filename.jpg"'
      await write(filename, content, {
        contentDisposition: target_content_disposition,
      })

      const meta = await stat(filename)
      expect(meta.mode).toBe(EntryMode.FILE)
      assert.equal(Buffer.compare(await read(filename), content), 0)
      expect(meta.contentLength).toBe(BigInt(content.length))

      await del(filename)
    })

    test('write with content encoding', async () => {
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes()

      const target_content_encoding = 'identity'
      await write(filename, content, {
        contentEncoding: target_content_encoding,
      })

      const meta = await stat(filename)
      expect(meta.mode).toBe(EntryMode.FILE)
      assert.equal(Buffer.compare(await read(filename), content), 0)
      expect(meta.contentLength).toBe(BigInt(content.length))

      await del(filename)
    })

    test.runIf(capability.writeWithUserMetadata)('write with user metadata', async () => {
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes()

      const target_user_metadata = {
        location: 'everywhere',
      }
      await write(filename, content, {
        userMetadata: target_user_metadata,
      })

      const meta = await stat(filename)
      expect(meta.mode).toBe(EntryMode.FILE)
      expect(meta.userMetadata).toStrictEqual(target_user_metadata)

      await del(filename)
    })

    test.runIf(capability.writeWithExpires)('write with expires', async () => {
      const filename = `random_file_${randomUUID()}`

      // `expires` is in seconds, so the file outlives 500 ms and expires
      // within a few seconds.
      await write(filename, generateBytes(), { expires: 3 })
      await setTimeout(500)
      expect(await exists(filename)).toBe(true)
      await expect.poll(() => exists(filename), { timeout: 5000, interval: 100 }).toBe(false)
    })

    test.runIf(capability.writeWithIfMatch)('write with if match', async () => {
      const filenameA = `random_file_${randomUUID()}`
      const filenameB = `random_file_${randomUUID()}`
      const contentA = generateBytes()
      const contentB = generateBytes()

      await write(filenameA, contentA)
      await write(filenameB, contentB)

      const metaA = await stat(filenameA)
      const etagA = metaA.etag
      const metaB = await stat(filenameB)
      const etagB = metaB.etag

      const meta = await write(filenameA, contentA, { ifMatch: etagA })
      assert.instanceOf(meta, Metadata)

      await expectError(() => write(filenameA, contentA, { ifMatch: etagB })).toThrowError('ConditionNotMatch')

      await del(filenameA)
      await del(filenameB)
    })

    test.runIf(capability.writeWithIfNoneMatch)('write with if none match', async () => {
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes()

      await write(filename, content)
      const meta = await stat(filename)

      await expectError(() => write(filename, content, { ifNoneMatch: meta.etag })).toThrowError('ConditionNotMatch')

      await del(filename)
    })

    test.runIf(capability.writeCanAppend)('write with append', async () => {
      const filename = `random_file_${randomUUID()}`
      const contentOne = generateBytes()
      const contentTwo = generateBytes()

      if (capability.delete) {
        onTestFinished(() => del(filename))
      }

      await write(filename, contentOne, { append: true })
      const meta = await stat(filename)

      expect(meta.contentLength).toBe(BigInt(contentOne.length))

      await write(filename, contentTwo, { append: true })

      const ds = await read(filename)
      expect(contentOne.length + contentTwo.length).toBe(ds.length)
      assert.equal(Buffer.compare(ds.subarray(0, contentOne.length), contentOne), 0)
      assert.equal(Buffer.compare(ds.subarray(contentOne.length), contentTwo), 0)
    })

    test.runIf(capability.writeCanAppend)('write with append returns metadata', async () => {
      const filename = `random_file_${randomUUID()}`
      const contentOne = generateBytes()
      const contentTwo = generateBytes()

      await write(filename, contentOne, { append: true })
      const meta = await write(filename, contentTwo, { append: true })
      const statMeta = await stat(filename)
      expect(meta).toStrictEqual(statMeta)

      await del(filename)
    })

    test.runIf(capability.writeWithIfVersionMatch && capability.writeWithIfVersionNotMatch)(
      'write with version conditions',
      async () => {
        const filename = `random_file_${randomUUID()}`
        await write(filename, generateBytes())
        const stale = (await stat(filename)).version
        expect(stale).toBeTypeOf('string')
        await write(filename, generateBytes())
        const current = (await stat(filename)).version
        expect(current).toBeTypeOf('string')

        await expectError(() => write(filename, generateBytes(), { ifVersionMatch: stale })).toThrowError(
          'ConditionNotMatch',
        )
        await expectError(() => write(filename, generateBytes(), { ifVersionNotMatch: current })).toThrowError(
          'ConditionNotMatch',
        )
        await write(filename, generateBytes(), { ifVersionNotMatch: stale })
        const latest = (await stat(filename)).version
        const content = generateBytes()
        await write(filename, content, { ifVersionMatch: latest })
        assert.equal(Buffer.compare(await read(filename), content), 0)

        await del(filename)
      },
    )

    test.runIf(capability.writeWithIfMatch || capability.writeWithIfVersionMatch)(
      'write with if not changed',
      async () => {
        const filename = `random_file_${randomUUID()}`
        await write(filename, generateBytes())
        const stale = await stat(filename)
        await write(filename, generateBytes())
        const current = await stat(filename)

        await expectError(() => write(filename, generateBytes(), { ifNotChanged: stale })).toThrowError(
          'ConditionNotMatch',
        )
        const content = generateBytes()
        await write(filename, content, { ifNotChanged: current })
        assert.equal(Buffer.compare(await read(filename), content), 0)

        await del(filename)
      },
    )
  })
}

export function runChecksum(capability, { mode, bind }) {
  const del = bind('delete')
  const read = bind('read')
  const write = bind('write')
  const openWriter = bind('writer')
  describe.runIf(capability.read && capability.write && capability.writeWithChecksum)(
    `${mode} write checksum test`,
    () => {
      test('write with any checksum', async () => {
        const path = `random_file_${randomUUID()}`
        await write(path, CHECK_INPUT, { checksum: 'any' })
        expect((await read(path)).toString()).toBe(CHECK_INPUT)
        if (mode === 'sync') {
          const writer = openWriter(path, { checksum: 'any' })
          writer.write('OpenDAL')
          writer.close()
        } else {
          const writer = await openWriter(path, { checksum: 'any' })
          await writer.write('OpenDAL')
          await writer.close()
        }
        expect((await read(path)).toString()).toBe('OpenDAL')

        await del(path)
      })
    },
  )
}
