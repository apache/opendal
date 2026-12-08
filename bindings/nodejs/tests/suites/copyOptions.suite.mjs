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
  const copy = bind('copy')
  const read = bind('read')
  const stat = bind('stat')
  const write = bind('write')
  const fresh = () => `random_file_${randomUUID()}`

  describe.runIf(capability.read && capability.write && capability.stat && capability.copy)(
    `${mode} copy options`,
    () => {
      test.runIf(capability.copyWithIfNotExists)('copy with if not exists', async () => {
        const [source, target] = [fresh(), fresh()]
        const content = generateBytes()
        await write(source, content)

        await copy(source, target, { ifNotExists: true })
        assert.equal(Buffer.compare(await read(target), content), 0)

        const existing = generateBytes()
        await write(target, existing)
        await expectError(() => copy(source, target, { ifNotExists: true })).toThrowError('ConditionNotMatch')
        assert.equal(Buffer.compare(await read(target), existing), 0)
      })

      test.runIf(capability.copyWithIfMatch)('copy with if match', async () => {
        const [source, target] = [fresh(), fresh()]
        const content = generateBytes()
        await write(source, content)
        await write(target, generateBytes())
        const meta = await stat(target)

        await expectError(() => copy(source, target, { ifMatch: '"invalid_etag"' })).toThrowError('ConditionNotMatch')
        await copy(source, target, { ifMatch: meta.etag })
        assert.equal(Buffer.compare(await read(target), content), 0)
      })

      test.runIf(capability.copyWithIfNoneMatch)('copy with if none match', async () => {
        const [source, target] = [fresh(), fresh()]
        const content = generateBytes()
        await write(source, content)
        await write(target, generateBytes())
        const meta = await stat(target)

        await expectError(() => copy(source, target, { ifNoneMatch: meta.etag })).toThrowError('ConditionNotMatch')
        await copy(source, target, { ifNoneMatch: '"invalid_etag"' })
        assert.equal(Buffer.compare(await read(target), content), 0)
      })

      test.runIf(capability.copyWithIfVersionMatch && capability.copyWithIfVersionNotMatch)(
        'copy with version conditions',
        async () => {
          const [source, target] = [fresh(), fresh()]
          const content = generateBytes()
          await write(source, content)
          await write(target, generateBytes())
          const stale = (await stat(target)).version
          expect(stale).toBeTypeOf('string')
          await write(target, generateBytes())
          const current = (await stat(target)).version
          expect(current).toBeTypeOf('string')

          await expectError(() => copy(source, target, { ifVersionMatch: stale })).toThrowError('ConditionNotMatch')
          await expectError(() => copy(source, target, { ifVersionNotMatch: current })).toThrowError(
            'ConditionNotMatch',
          )
          await copy(source, target, { ifVersionMatch: current })
          assert.equal(Buffer.compare(await read(target), content), 0)
          await copy(source, target, { ifVersionNotMatch: stale })
        },
      )

      test.runIf(capability.copyWithIfMatch || capability.copyWithIfVersionMatch)(
        'copy with if not changed',
        async () => {
          const [source, target] = [fresh(), fresh()]
          const content = generateBytes()
          await write(source, content)
          await write(target, generateBytes())
          const stale = await stat(target)
          await write(target, generateBytes())
          const current = await stat(target)

          await expectError(() => copy(source, target, { ifNotChanged: stale })).toThrowError('ConditionNotMatch')
          await copy(source, target, { ifNotChanged: current })
          assert.equal(Buffer.compare(await read(target), content), 0)
        },
      )

      test.runIf(capability.copyWithSourceVersion)('copy with source version', async () => {
        const [source, target] = [fresh(), fresh()]
        const content = generateBytes()
        await write(source, content)
        const version = (await stat(source)).version
        expect(version).toBeTypeOf('string')
        await write(source, generateBytes())

        await copy(source, target, { sourceVersion: version })
        assert.equal(Buffer.compare(await read(target), content), 0)
      })

      test.runIf(capability.copyWithReplaceMetadata && capability.copyWithUserMetadata)(
        'copy replaces or clears the destination metadata',
        async () => {
          const [source, target] = [fresh(), fresh()]
          const content = generateBytes()
          await write(source, content)

          await copy(source, target, {
            replaceMetadata: true,
            contentType: 'application/json',
            contentLanguage: 'fr-CA',
            userMetadata: { target: 'yes' },
          })
          const meta = await stat(target)
          assert.deepEqual(meta.userMetadata, { target: 'yes' })
          assert.deepEqual(await read(target), content)

          await copy(target, target, { replaceMetadata: true })
          const cleared = await stat(target)
          assert.isEmpty(cleared.userMetadata ?? {})
          assert.include([null, undefined, 'application/json', cleared.contentType], meta.contentType)
          assert.include([null, undefined, 'fr-CA', cleared.contentLanguage], meta.contentLanguage)
          assert.deepEqual(await read(target), content)
        },
      )
    },
  )
}
