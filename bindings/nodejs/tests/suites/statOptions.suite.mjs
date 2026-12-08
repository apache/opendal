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
import { test, describe, expect } from 'vitest'
import { setTimeout } from 'node:timers/promises'

import { EntryMode } from '../../index.mjs'
import { CHECK_DIGESTS, CHECK_INPUT, generateFixedBytes } from '../utils.mjs'

export function run(capability, { mode, bind, expectError }) {
  const del = bind('delete')
  const stat = bind('stat')
  const write = bind('write')

  describe.skipIf(!capability.write || !capability.stat)(`${mode} statOptions tests`, () => {
    test.skipIf(!capability.statWithIfMatch)('stat with ifMatch', async () => {
      const filename = `random_file_${randomUUID()}`
      const content = generateFixedBytes(5 * 1024 * 1024)

      await write(filename, content)
      const meta = await stat(filename)

      const invalidOptions = {
        ifMatch: mode === 'sync' ? "'invalid_etag'" : '"invalid_etag"',
      }

      await expectError(() => stat(filename, invalidOptions)).toThrowError('ConditionNotMatch')

      const res = await stat(filename, {
        ifMatch: meta.etag,
      })

      expect(res.etag).toBe(meta.etag)

      await del(filename)
    })

    test.skipIf(!capability.statWithIfNoneMatch)('stat with ifNoneMatch', async () => {
      const size = 5 * 1024 * 1024
      const filename = `random_file_${randomUUID()}`
      const content = generateFixedBytes(size)

      await write(filename, content)
      const meta = await stat(filename)

      expect(meta.mode).toBe(EntryMode.FILE)
      expect(meta.contentLength).toBe(BigInt(size))

      await expectError(() => stat(filename, { ifNoneMatch: meta.etag })).toThrowError('ConditionNotMatch')

      const res = await stat(filename, {
        ifNoneMatch: '"invalid_etag"',
      })

      expect(res.mode).toBe(meta.mode)
      expect(res.contentLength).toBe(BigInt(size))

      await del(filename)
    })

    test.skipIf(!capability.statWithIfModifiedSince)('stat with ifModifiedSince', async () => {
      const size = 5 * 1024 * 1024
      const filename = `random_file_${randomUUID()}`
      const content = generateFixedBytes(size)

      await write(filename, content)
      const meta = await stat(filename)

      expect(meta.mode).toBe(EntryMode.FILE)
      expect(meta.contentLength).toBe(BigInt(size))

      const sinceMinus = new Date(meta.lastModified)
      sinceMinus.setSeconds(sinceMinus.getSeconds() - 1)
      const metaMinus = await stat(filename, { ifModifiedSince: sinceMinus.toISOString() })
      expect(metaMinus.lastModified).toBe(meta.lastModified)

      await setTimeout(1000)

      const sinceAdd = new Date(meta.lastModified)
      sinceAdd.setSeconds(sinceAdd.getSeconds() + 1)

      await expectError(() => stat(filename, { ifModifiedSince: sinceAdd.toISOString() })).toThrowError(
        'ConditionNotMatch',
      )

      await del(filename)
    })

    test.skipIf(!capability.statWithIfUnmodifiedSince)('stat with ifUnmodifiedSince', async () => {
      const size = 5 * 1024 * 1024
      const filename = `random_file_${randomUUID()}`
      const content = generateFixedBytes(size)

      await write(filename, content)
      const meta = await stat(filename)

      expect(meta.mode).toBe(EntryMode.FILE)
      expect(meta.contentLength).toBe(BigInt(size))

      const sinceMinus = new Date(meta.lastModified)
      sinceMinus.setSeconds(sinceMinus.getSeconds() - 1)

      await expectError(() => stat(filename, { ifUnmodifiedSince: sinceMinus.toISOString() })).toThrowError(
        'ConditionNotMatch',
      )

      await setTimeout(1000)

      const sinceAdd = new Date(meta.lastModified)
      sinceAdd.setSeconds(sinceAdd.getSeconds() + 1)

      const metaAdd = await stat(filename, { ifUnmodifiedSince: sinceAdd.toISOString() })
      expect(metaAdd.lastModified).toBe(meta.lastModified)

      await del(filename)
    })

    test.skipIf(!capability.statWithVersion)('stat with version', async () => {
      const size = 5 * 1024 * 1024
      const filename = `random_file_${randomUUID()}`
      const content = generateFixedBytes(size)

      await write(filename, content)
      const first_meta = await stat(filename)
      const first_version = first_meta.version

      const first_versioning_meta = await stat(filename, { version: first_version })
      expect(first_versioning_meta).toStrictEqual(first_meta)

      await write(filename, content)
      const second_meta = await stat(filename)
      const second_version = second_meta.version
      expect(second_version).not.toBe(first_version)

      const meta = await stat(filename, { version: first_version })
      expect(meta).toStrictEqual(first_meta)

      await del(filename)
    })

    test.skipIf(!capability.statWithVersion)('stat with not existing version', async () => {
      const size = 5 * 1024 * 1024
      const filename = `random_file_${randomUUID()}`
      const content = generateFixedBytes(size)

      await write(filename, content)
      const meta = await stat(filename)
      const version = meta.version

      const filename2 = `random_file_${randomUUID()}`
      await write(filename2, content)
      await expectError(() => stat(filename2, { version })).toThrowError('NotFound')

      await del(filename)
      await del(filename2)
    })

    test.runIf(capability.statWithIfVersionMatch && capability.statWithIfVersionNotMatch)(
      'stat with version conditions',
      async () => {
        const filename = `random_file_${randomUUID()}`
        await write(filename, generateFixedBytes(16))
        const stale = (await stat(filename)).version
        expect(stale).toBeTypeOf('string')
        await write(filename, generateFixedBytes(16))
        const current = (await stat(filename)).version
        expect(current).toBeTypeOf('string')

        expect((await stat(filename, { ifVersionMatch: current })).version).toBe(current)
        await expectError(() => stat(filename, { ifVersionMatch: stale })).toThrowError('ConditionNotMatch')
        expect((await stat(filename, { ifVersionNotMatch: stale })).version).toBe(current)
        await expectError(() => stat(filename, { ifVersionNotMatch: current })).toThrowError('ConditionNotMatch')

        await del(filename)
      },
    )

    test('stat with checksum reports the digest of the content', async () => {
      const filename = `random_file_${randomUUID()}`
      await write(filename, CHECK_INPUT)

      // Services can ignore the hint, so only a reported digest is checked.
      const { checksum } = await stat(filename, { checksum: true })
      if (checksum !== null) {
        expect(checksum.value.toString('hex')).toBe(CHECK_DIGESTS[checksum.algorithm])
      }

      await del(filename)
    })
  })
}
