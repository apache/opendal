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
import { test, describe, expect } from 'vitest'

export function run(capability, { mode, bind }) {
  const createDir = bind('createDir')
  const write = bind('write')
  const list = bind('list')
  const openLister = bind('lister')
  const del = bind('delete')

  function next(lister) {
    const entry = lister.next()
    if (mode === 'sync') expect(entry).not.toBeInstanceOf(Promise)
    return entry
  }

  describe.runIf(capability.write && capability.read && capability.list && capability.createDir)(
    `${mode} lister tests`,
    () => {
      test('test basic lister', async () => {
        const dirname = `random_dir_${randomUUID()}/`
        await createDir(dirname)

        const expected = ['file1', 'file2', 'file3']
        for (const entry of expected) {
          await write(path.join(dirname, entry), 'test_content')
        }

        const lister = await openLister(dirname)
        const actual = []
        let entry
        while ((entry = await next(lister)) !== null) {
          if (entry.path() !== dirname) {
            actual.push(entry.path().slice(dirname.length))
          }
        }

        expect(actual.sort()).toEqual(expected.sort())

        await del(dirname, { recursive: true })
      })

      test('test lister returns same results as list', async () => {
        const dirname = `random_dir_${randomUUID()}/`
        await createDir(dirname)

        const expected = Array.from({ length: 5 }, (_, i) => `file_${i}_${randomUUID()}`)
        for (const entry of expected) {
          await write(path.join(dirname, entry), 'content')
        }

        // Get results using list()
        const listResults = await list(dirname)
        const listPaths = listResults
          .filter((item) => item.path() !== dirname)
          .map((item) => item.path())
          .sort()

        // Get results using lister()
        const lister = await openLister(dirname)
        const listerPaths = []
        // A break must leave the same cursor available to next() and a new iterator.
        if (mode === 'sync') {
          for (const entry of lister) {
            listerPaths.push(entry.path())
            break
          }
        } else {
          for await (const entry of lister) {
            listerPaths.push(entry.path())
            break
          }
        }
        expect(listerPaths).toHaveLength(1)
        listerPaths.push((await next(lister)).path())
        for await (const entry of lister) {
          listerPaths.push(entry.path())
        }
        expect(await next(lister)).toBeNull()
        listerPaths.sort()

        expect(listerPaths.filter((item) => item !== dirname)).toEqual(listPaths)

        await del(dirname, { recursive: true })
      })

      test.runIf(capability.listWithRecursive)('lister with recursive', async () => {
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

        const lister = await openLister(dirname, { recursive: true })
        const actual = []
        let entry
        while ((entry = await next(lister)) !== null) {
          if (entry.metadata().isFile()) {
            actual.push(entry.path().slice(dirname.length))
          }
        }

        expect(actual.length).toEqual(3)
        expect(actual.sort()).toEqual(['x/x/x/y', 'x/x/y', 'x/y'])

        await del(dirname, { recursive: true })
      })

      test.runIf(capability.listWithStartAfter)('lister with start after', async () => {
        const dirname = `random_dir_${randomUUID()}/`
        await createDir(dirname)

        const given = Array.from({ length: 6 }, (_, i) => path.join(dirname, `file_${i}_${randomUUID()}`))
        for (const entry of given) {
          await write(entry, 'content')
        }

        const lister = await openLister(dirname, { startAfter: given[2] })
        const actual = []
        let entry
        while ((entry = await next(lister)) !== null) {
          if (entry.path() !== dirname) {
            actual.push(entry.path())
          }
        }

        const expected = given.slice(3)
        expect(actual).toEqual(expected)

        await del(dirname, { recursive: true })
      })

      test('page size hint returns all lister files', async () => {
        const dirname = `random_dir_${randomUUID()}/`
        await createDir(dirname)

        const given = Array.from({ length: 10 }, (_, i) => path.join(dirname, `file_${i}_${randomUUID()}`))
        for (const entry of given) {
          await write(entry, 'data')
        }

        const lister = await openLister(dirname, { limit: 5 })
        const actual = []
        let entry
        while ((entry = await next(lister)) !== null) {
          actual.push(entry.path())
        }

        expect(actual.filter((entry) => entry !== dirname).sort()).toEqual(given.sort())

        await del(dirname, { recursive: true })
      })

      test('test empty directory lister', async () => {
        const dirname = `empty_dir_${randomUUID()}/`
        await createDir(dirname)

        const lister = await openLister(dirname)
        let entry
        let count = 0
        while ((entry = await next(lister)) !== null) {
          if (entry.path() !== dirname) {
            count++
          }
        }

        expect(count).toEqual(0)

        await del(dirname, { recursive: true })
      })

      test('test lister metadata', async () => {
        const dirname = `random_dir_${randomUUID()}/`
        await createDir(dirname)

        const filename = `file_${randomUUID()}`
        const content = 'test content for metadata'
        await write(path.join(dirname, filename), content)

        const lister = await openLister(dirname)
        let entry
        let found = false
        while ((entry = await next(lister)) !== null) {
          if (entry.path() === path.join(dirname, filename)) {
            const meta = entry.metadata()
            expect(meta.isFile()).toBe(true)
            expect(meta.isDirectory()).toBe(false)
            found = true
          }
        }

        expect(found).toBe(true)

        await del(dirname, { recursive: true })
      })
    },
  )
}
