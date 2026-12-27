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

import { generateBytes } from '../utils.mjs'

export function run(capability, { mode, bind, expectError }) {
  const createDir = bind('createDir')
  const del = bind('delete')
  const openDeleter = bind('deleter')
  const exists = bind('exists')
  const stat = bind('stat')
  const write = bind('write')

  describe.runIf(capability.write && capability.delete)(`${mode} delete options`, () => {
    test('test delete file', async () => {
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes()

      await write(filename, content)
      await del(filename)

      assert.isFalse(await exists(filename))
    })

    test.runIf(capability.stat)('close completes all incremental deletions', async () => {
      const paths = [randomUUID(), randomUUID(), randomUUID()]
      const deleter = await openDeleter({ concurrent: 2 })
      for (const path of paths) {
        await write(path, 'content')
        await deleter.delete(path)
      }
      await deleter.close()
      for (const path of paths) {
        assert.isFalse(await exists(path))
      }
    })

    test.runIf(capability.createDir)('test delete empty dir', async () => {
      const dirname = `random_dir_${randomUUID()}/`
      await createDir(dirname)
      await del(dirname)

      assert.isFalse(await exists(dirname))
    })

    test.runIf(capability.createDir)('test delete not existing', async () => {
      const filename = `random_file_${randomUUID()}`

      await del(filename)
      assert.isFalse(await exists(filename))
    })

    test.runIf(capability.deleteWithVersion)('test delete with version', async () => {
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes()

      await write(filename, content)
      const meta = await stat(filename)
      const version = meta.version

      await del(filename)
      assert.isFalse(await exists(filename))

      const metadata = await stat(filename, { version })
      expect(metadata.version).toBe(version)

      await del(filename, { version })

      await expectError(() => stat(filename, { version })).toThrowError('NotFound')
    })

    test.runIf(capability.deleteWithVersion)('test delete with not existing version', async () => {
      const filename1 = `random_file_${randomUUID()}`
      const content1 = generateBytes()

      await write(filename1, content1)
      const meta = await stat(filename1)
      const version = meta.version

      const filename2 = `random_file_${randomUUID()}`
      const content2 = generateBytes()
      await write(filename2, content2)

      await del(filename2, { version })
      await del(filename1)
    })

    test.runIf(capability.deleteWithIfNoneMatch)('test delete with if none match', async () => {
      const filename = `random_file_${randomUUID()}`
      await write(filename, generateBytes())
      const meta = await stat(filename)

      await expectError(() => del(filename, { ifNoneMatch: meta.etag })).toThrowError('ConditionNotMatch')
      assert.isTrue(await exists(filename))
      await del(filename, { ifNoneMatch: '"invalid_etag"' })
      assert.isFalse(await exists(filename))
    })

    test.runIf(capability.deleteWithIfVersionMatch && capability.deleteWithIfVersionNotMatch)(
      'test delete with version conditions',
      async () => {
        const filename = `random_file_${randomUUID()}`
        await write(filename, generateBytes())
        const stale = (await stat(filename)).version
        expect(stale).toBeTypeOf('string')
        await write(filename, generateBytes())
        const current = (await stat(filename)).version
        expect(current).toBeTypeOf('string')

        await expectError(() => del(filename, { ifVersionMatch: stale })).toThrowError('ConditionNotMatch')
        await expectError(() => del(filename, { ifVersionNotMatch: current })).toThrowError('ConditionNotMatch')
        assert.isTrue(await exists(filename))
        await del(filename, { ifVersionMatch: current })
        assert.isFalse(await exists(filename))
      },
    )

    test.runIf(capability.deleteWithIfMatch || capability.deleteWithIfVersionMatch)(
      'test delete with if not changed',
      async () => {
        const filename = `random_file_${randomUUID()}`
        await write(filename, generateBytes())
        const stale = await stat(filename)
        await write(filename, generateBytes())
        const current = await stat(filename)

        await expectError(() => del(filename, { ifNotChanged: stale })).toThrowError('ConditionNotMatch')
        assert.isTrue(await exists(filename))
        await del(filename, { ifNotChanged: current })
        assert.isFalse(await exists(filename))
      },
    )
  })
}
