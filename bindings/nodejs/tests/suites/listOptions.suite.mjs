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
import path from 'node:path/posix'
import { test, describe, expect, assert } from 'vitest'
import { EntryMode } from '../../index.mjs'

export function run(capability, { mode, bind }, scheme) {
  const createDir = bind('createDir')
  const del = bind('delete')
  const exists = bind('exists')
  const list = bind('list')
  const stat = bind('stat')
  const write = bind('write')

  describe.runIf(capability.write && capability.read && capability.list && capability.createDir)(
    `${mode} listOptions tests`,
    () => {
      test('recursive delete', async () => {
        const parent = `random_remove_${randomUUID()}/`
        await createDir(parent)

        const expected = ['x/', 'x/y', 'x/x/', 'x/x/y', 'x/x/x/', 'x/x/x/y', 'x/x/x/x/']

        for (const entry of expected) {
          if (entry.endsWith('/')) {
            await createDir(path.join(parent, entry))
          } else {
            await write(path.join(parent, entry), 'test_scan')
          }
        }

        await write(path.join(parent, 'xy'), 'keep')
        await del(path.join(parent, 'x/'), { recursive: true })
        assert.isTrue(await exists(path.join(parent, 'xy')))

        for (const entry of expected) {
          if (entry.endsWith('/')) {
            continue
          }

          assert.isNotTrue(await exists(path.join(parent, entry)))
        }

        await del(parent, { recursive: true })
      })

      test.runIf(capability.listWithRecursive)('list with recursive', async () => {
        const dirname = `random_dir_${randomUUID()}/`
        await createDir(dirname)

        const expected = ['x/', 'x/y', 'x/x/', 'x/x/y', 'x/x/x/', 'x/x/x/y', 'x/x/x/x/']
        for (const entry of expected) {
          if (entry.endsWith('/')) {
            await createDir(path.join(dirname, entry))
          } else {
            await write(path.join(dirname, entry), 'test_scan')
          }
        }

        const lists = await list(dirname, { recursive: true })
        const actual = lists.filter((item) => item.metadata().isFile()).map((item) => item.path().slice(dirname.length))
        expect(actual.length).toEqual(3)

        expect(actual.sort()).toEqual(['x/x/x/y', 'x/x/y', 'x/y'])

        await del(dirname, { recursive: true })
      })

      test.runIf(capability.listWithStartAfter)('list with start after', async () => {
        const dirname = `random_dir_${randomUUID()}/`

        await createDir(dirname)

        const given = Array.from({ length: 6 }, (_, i) => path.join(dirname, `file_${i}_${randomUUID()}`))
        for (const entry of given) {
          await write(entry, 'content')
        }

        const lists = await list(dirname, { startAfter: given[2] })
        const actual = lists.filter((item) => item.path() !== dirname).map((item) => item.path())
        const expected = given.slice(3)
        expect(actual).toEqual(expected)

        await del(dirname, { recursive: true })
      })

      test.runIf(capability.listWithGlob)('list with glob', async () => {
        const dirname = `random_dir_${randomUUID()}/`
        await createDir(dirname)

        const given = ['a.txt', 'b.log', 'sub/c.txt']
        for (const entry of given) {
          await write(path.join(dirname, entry), 'content')
        }

        const lists = await list(dirname, { glob: '*.txt' })
        expect(lists.map((item) => item.path())).toEqual([path.join(dirname, 'a.txt')])

        await del(dirname, { recursive: true })
      })

      test.runIf(capability.listWithVersions)('list with versions', async () => {
        const dirname = `random_dir_${randomUUID()}/`

        await createDir(dirname)

        const filePath = path.join(dirname, `random_file_${randomUUID()}`)
        await write(filePath, '1')
        await write(filePath, '2')
        const lists = await list(dirname, { versions: true })
        const actual = lists.filter((item) => item.path() !== dirname)
        expect(actual.length).toBe(2)
        expect(actual[0].metadata().version).not.toBe(actual[1].metadata().version)

        for (const entry of actual) {
          expect(entry.path()).toBe(filePath)
          const meta = entry.metadata()
          expect(meta.mode).toBe(EntryMode.FILE)
        }

        await del(dirname, { recursive: true })
      })

      test('page size hint returns all listed files', async () => {
        const dirname = `random_dir_${randomUUID()}/`
        await createDir(dirname)

        const given = Array.from({ length: 5 }, (_, i) => path.join(dirname, `file_${i}_${randomUUID()}`))
        for (const entry of given) {
          await write(entry, 'data')
        }

        const entries = await list(dirname, { limit: 3 })
        const files = entries.map((entry) => entry.path()).filter((entry) => entry !== dirname)
        expect(files.sort()).toEqual(given.sort())

        await del(dirname, { recursive: true })
      })

      test.runIf(capability.listWithVersions && capability.listWithStartAfter)(
        'list with versions and start after',
        async () => {
          const dirname = `random_dir_${randomUUID()}/`
          await createDir(dirname)
          const given = Array.from({ length: 6 }, (_, i) => path.join(dirname, `file_${i}_${randomUUID()}`))
          for (const entry of given) {
            await write(entry, '1')
            await write(entry, '2')
          }
          const lists = await list(dirname, { versions: true, startAfter: given[2] })
          const actual = lists
            .filter((item) => item.path() !== dirname)
            .map((item) => item.path())
            .sort()
          const expected = given
            .slice(3)
            .flatMap((item) => [item, item])
            .sort()
          expect(actual).toEqual(expected)

          await del(dirname, { recursive: true })
        },
      )

      test.runIf(capability.listWithDeleted)('list with deleted', async () => {
        const dirname = `random_dir_${randomUUID()}/`
        await createDir(dirname)
        const filePath = path.join(dirname, `random_file_${randomUUID()}`)
        await write(filePath, '1')

        const lists = await list(filePath, { deleted: true })
        expect(lists.length).toBe(1)

        await write(filePath, '2')
        const generation = scheme === 'gcs' ? (await stat(filePath)).version : null
        if (scheme === 'gcs') expect(generation).toBeTruthy()
        await del(filePath)

        const archived = generation
          ? (await list(filePath, { versions: true })).filter((entry) => entry.path() === filePath)
          : []
        if (archived.some((entry) => entry.metadata().version === generation)) {
          await del(filePath, { version: generation })
        }

        const ds = await list(filePath, { deleted: true })
        const actual = ds.filter((entry) => {
          const metadata = entry.metadata()
          return entry.path() === filePath && metadata.isDeleted() && (!generation || metadata.version === generation)
        })
        expect(actual.length).toBe(1)

        for (const entry of archived) {
          const version = entry.metadata().version
          expect(version).toBeTruthy()
          if (version !== generation) await del(filePath, { version })
        }
        await del(dirname, { recursive: true })
      })
    },
  )
}
