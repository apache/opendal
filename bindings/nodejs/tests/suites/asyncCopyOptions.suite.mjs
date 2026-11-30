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

/**
 * @param {import("../../index").Operator} op
 */
export function run(op) {
  const capability = op.capability()
  const fresh = () => `random_file_${randomUUID()}`

  describe.runIf(capability.read && capability.write && capability.stat && capability.copy)(
    'async copy options',
    () => {
      test.runIf(capability.copyWithIfNotExists)('copy with if not exists', async () => {
        const [source, target] = [fresh(), fresh()]
        const content = generateBytes()
        await op.write(source, content)

        await op.copy(source, target, { ifNotExists: true })
        assert.equal(Buffer.compare(await op.read(target), content), 0)

        const existing = generateBytes()
        await op.write(target, existing)
        await expect(op.copy(source, target, { ifNotExists: true })).rejects.toThrowError('ConditionNotMatch')
        assert.equal(Buffer.compare(await op.read(target), existing), 0)
      })

      test.runIf(capability.copyWithIfMatch)('copy with if match', async () => {
        const [source, target] = [fresh(), fresh()]
        const content = generateBytes()
        await op.write(source, content)
        await op.write(target, generateBytes())
        const meta = await op.stat(target)

        await expect(op.copy(source, target, { ifMatch: '"invalid_etag"' })).rejects.toThrowError('ConditionNotMatch')
        await op.copy(source, target, { ifMatch: meta.etag })
        assert.equal(Buffer.compare(await op.read(target), content), 0)
      })

      test.runIf(capability.copyWithIfNoneMatch)('copy with if none match', async () => {
        const [source, target] = [fresh(), fresh()]
        const content = generateBytes()
        await op.write(source, content)
        await op.write(target, generateBytes())
        const meta = await op.stat(target)

        await expect(op.copy(source, target, { ifNoneMatch: meta.etag })).rejects.toThrowError('ConditionNotMatch')
        await op.copy(source, target, { ifNoneMatch: '"invalid_etag"' })
        assert.equal(Buffer.compare(await op.read(target), content), 0)
      })

      test.runIf(capability.copyWithIfVersionMatch && capability.copyWithIfVersionNotMatch)(
        'copy with version conditions',
        async () => {
          const [source, target] = [fresh(), fresh()]
          const content = generateBytes()
          await op.write(source, content)
          await op.write(target, generateBytes())
          const stale = (await op.stat(target)).version
          expect(stale).toBeTypeOf('string')
          await op.write(target, generateBytes())
          const current = (await op.stat(target)).version
          expect(current).toBeTypeOf('string')

          await expect(op.copy(source, target, { ifVersionMatch: stale })).rejects.toThrowError('ConditionNotMatch')
          await expect(op.copy(source, target, { ifVersionNotMatch: current })).rejects.toThrowError(
            'ConditionNotMatch',
          )
          await op.copy(source, target, { ifVersionMatch: current })
          assert.equal(Buffer.compare(await op.read(target), content), 0)
          await op.copy(source, target, { ifVersionNotMatch: stale })
        },
      )

      test.runIf(capability.copyWithIfMatch || capability.copyWithIfVersionMatch)(
        'copy with if not changed',
        async () => {
          const [source, target] = [fresh(), fresh()]
          const content = generateBytes()
          await op.write(source, content)
          await op.write(target, generateBytes())
          const stale = await op.stat(target)
          await op.write(target, generateBytes())
          const current = await op.stat(target)

          await expect(op.copy(source, target, { ifNotChanged: stale })).rejects.toThrowError('ConditionNotMatch')
          await op.copy(source, target, { ifNotChanged: current })
          assert.equal(Buffer.compare(await op.read(target), content), 0)
        },
      )

      test.runIf(capability.copyWithSourceVersion)('copy with source version', async () => {
        const [source, target] = [fresh(), fresh()]
        const content = generateBytes()
        await op.write(source, content)
        const version = (await op.stat(source)).version
        expect(version).toBeTypeOf('string')
        await op.write(source, generateBytes())

        await op.copy(source, target, { sourceVersion: version })
        assert.equal(Buffer.compare(await op.read(target), content), 0)
      })

      test.runIf(
        capability.copyWithUserMetadata && capability.copyWithContentType && capability.copyWithContentLanguage,
      )('copy with metadata replaces the destination metadata', async () => {
        const [source, target] = [fresh(), fresh()]
        await op.write(source, generateBytes(), { contentType: 'text/plain', userMetadata: { source: 'yes' } })

        await op.copy(source, target, {
          contentType: 'application/json',
          contentLanguage: 'fr-CA',
          userMetadata: { target: 'yes' },
        })
        const meta = await op.stat(target)
        assert.equal(meta.contentType, 'application/json')
        assert.equal(meta.contentLanguage, 'fr-CA')
        assert.deepEqual(meta.userMetadata, { target: 'yes' })
      })
    },
  )
}
