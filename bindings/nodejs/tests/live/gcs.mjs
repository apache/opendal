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
import { assert, describe, expect, test } from 'vitest'
import { generateBytes } from '../utils.mjs'

export function run(capability, { mode, bind }) {
  const compose = bind('compose')
  const createDir = bind('createDir')
  const del = bind('delete')
  const list = bind('list')
  const stat = bind('stat')
  const write = bind('write')
  const fresh = () => 'random_file_' + randomUUID()

  describe.runIf(capability.read && capability.write)(`${mode} GCS`, () => {
    test.runIf(
      capability.compose && capability.stat && capability.composeWithUserMetadata && capability.writeWithUserMetadata,
    )('compose persists the destination content type', async () => {
      const [source, target] = [fresh(), fresh()]
      const content = generateBytes()
      await write(source, content, { contentType: 'application/json', userMetadata: { source: 'yes' } })

      await compose([source], target, { contentType: 'text/plain', userMetadata: { target: 'yes' } })
      const meta = await stat(target)
      assert.equal(meta.contentType, 'text/plain')
      await del(source)
      await del(target)
    })

    test.runIf(capability.list && capability.createDir && capability.listWithDeleted)(
      'list the deleted generation',
      async () => {
        const dirname = `random_dir_${randomUUID()}/`
        await createDir(dirname)
        const filePath = path.join(dirname, `random_file_${randomUUID()}`)
        await write(filePath, '1')

        const lists = await list(filePath, { deleted: true })
        expect(lists.length).toBe(1)

        await write(filePath, '2')
        const generation = (await stat(filePath)).version
        expect(generation).toBeTruthy()
        await del(filePath)

        // A name delete can archive the generation in a versioned bucket.
        const archived = (await list(filePath, { versions: true })).filter((entry) => entry.path() === filePath)
        if (archived.some((entry) => entry.metadata().version === generation)) {
          await del(filePath, { version: generation })
        }

        const ds = await list(filePath, { deleted: true })
        const actual = ds.filter((entry) => {
          const metadata = entry.metadata()
          return entry.path() === filePath && metadata.isDeleted() && metadata.version === generation
        })
        expect(actual.length).toBe(1)

        for (const entry of archived) {
          const version = entry.metadata().version
          expect(version).toBeTruthy()
          if (version !== generation) await del(filePath, { version })
        }
        await del(dirname, { recursive: true })
      },
    )
  })
}
